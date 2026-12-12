"""
Base ETL Module

Abstract base class for all ETL modules in the equity data pipeline.
Provides common functionality, column mappings, and template methods
to reduce code duplication and ensure consistency across modules.
"""

from abc import ABC, abstractmethod
try:
    from .constants import KPI_COLUMNS
except ImportError:  # pragma: no cover - allow running as script
    from constants import KPI_COLUMNS
from pathlib import Path
import pandas as pd
from pydantic import BaseModel
from typing import Dict, Any, Optional, Union, List, Tuple
import logging
from datetime import datetime
import fnmatch

import sys
from pathlib import Path
import csv

# Add etl directory to path for imports
etl_dir = Path(__file__).parent
sys.path.insert(0, str(etl_dir))

from demographic_mapper import DemographicMapper
from identifiers import normalize_kpi_frame, normalize_kpi_mapping
from kyrc import release_year_from_filename

logger = logging.getLogger(__name__)


class KpiIntegrityError(Exception):
    """A source file cannot be stored without breaking a decided KPI rule.

    ``BaseETL.process`` and ``etl_runner.run_etl_module`` re-raise this.
    A per-file ``except Exception`` must not drop the file and continue.

    The runner loads ETL files as top-level modules, so this class can exist
    twice, once as ``etl.base_etl.KpiIntegrityError`` and once as
    ``base_etl.KpiIntegrityError``. Catch it by name, not by identity.
    """


def is_kpi_integrity_error(exc: BaseException) -> bool:
    """True when ``exc`` is a ``KpiIntegrityError`` from either import path."""
    return any(cls.__name__ == "KpiIntegrityError" for cls in type(exc).__mro__)


class Config(BaseModel):
    """Standard configuration model for all ETL modules."""
    rename: Dict[str, str] = {}
    dtype: Dict[str, str] = {}
    derive: Dict[str, Union[str, int, float]] = {}


class BaseETL(ABC):
    """
    Abstract base class for ETL modules.
    
    Provides common functionality for:
    - Column name normalization
    - Missing value standardization
    - KPI format conversion utilities
    - File processing workflow
    - Demographic mapping integration
    """
    
    # Common column mappings used across all modules
    COMMON_COLUMN_MAPPINGS = {
        # School year variations
        'School Year': 'school_year',
        'SCHOOL YEAR': 'school_year',
        
        # County identification
        'County Number': 'county_number',
        'COUNTY NUMBER': 'county_number',
        'County Name': 'county_name',
        'COUNTY NAME': 'county_name',
        
        # District identification
        'District Number': 'district_number',
        'DISTRICT NUMBER': 'district_number',
        'District Name': 'district_name',
        'DISTRICT NAME': 'district_name',
        
        # School identification
        'School Number': 'school_number',
        'SCHOOL NUMBER': 'school_number',
        'School Name': 'school_name',
        'SCHOOL NAME': 'school_name',
        'School Code': 'school_code',
        'SCHOOL CODE': 'school_code',
        'State School Id': 'state_school_id',
        'STATE SCHOOL ID': 'state_school_id',
        'NCES ID': 'nces_id',
        
        # Co-op identification.
        # KYRC26 spells these "CO-OP". KYRC25 spells them "Co-Op".
        'CO-OP': 'co_op',
        'CO-OP Code': 'co_op_code',
        'CO-OP CODE': 'co_op_code',
        'Co-Op': 'co_op',
        'Co-Op Code': 'co_op_code',
        
        # School type
        'School Type': 'school_type',
        'SCHOOL TYPE': 'school_type',
        
        # Demographics
        'Demographic': 'demographic',
        'DEMOGRAPHIC': 'demographic',
        
        # Grade field
        'Grade': 'grade',
        'GRADE': 'grade',
        
        # Suppression indicators
        'Suppressed': 'suppressed',
        'SUPPRESSED': 'suppressed',
    }
    
    # Common missing value indicators
    MISSING_VALUE_INDICATORS = ['*', '**', '', 'N/A', 'n/a', '---', '--', '<10', '""']
    
    # District aggregate row patterns to potentially filter
    DISTRICT_AGGREGATE_PATTERNS = ['Total Events', '---District Total---', 'District Total', 'All Schools']
    
    def __init__(self, source_name: Optional[str] = None):
        """
        Initialize the ETL module.
        
        Args:
            source_name: Name of the data source (defaults to module filename)
        """
        self.source_name = source_name or self.__class__.__module__.split('.')[-1]
        self.demographic_mapper = DemographicMapper()

    # KYRC26 files are registered in kde_sources.yaml so they can be downloaded
    # before each parser is ready. Subclasses set this to True in the PR that
    # teaches the parser the KYRC26 headers. Until then process() leaves the
    # files on disk.
    include_kyrc26: bool = False

    def accepts_data_file(self, file_path: Path) -> bool:
        """Return False for a KYRC26 file this module has not opted into."""
        if file_path.name.upper().startswith("KYRC26_") and not self.include_kyrc26:
            logger.info(
                "Skipping %s; %s has not set include_kyrc26",
                file_path.name,
                self.source_name,
            )
            return False
        return True
    
    @property
    @abstractmethod
    def module_column_mappings(self) -> Dict[str, str]:
        """
        Module-specific column mappings.
        Should return a dictionary of column name mappings specific to this data source.
        """
        pass
    
    @abstractmethod
    def extract_metrics(self, row: pd.Series) -> Dict[str, Any]:
        """
        Extract metric values from a data row.
        
        Args:
            row: A pandas Series representing one row of data
            
        Returns:
            Dictionary mapping metric names to values
        """
        pass
    
    @abstractmethod
    def get_suppressed_metric_defaults(self, row: pd.Series) -> Dict[str, Any]:
        """
        Get detaults for suppressed metrics for a row.

        This method allows each ETL module to define its own default metrics
        when actual values cannot be extracted, particularly for suppressed
        records that need to be preserved in the output with NA values.

        Args:
            row: A pandas Series representing one row of data

        Returns:
            Dictionary mapping metric names to pd.NA or other default values
        """
        pass

    @property
    def xlsx_sheet_map(self) -> Dict[str, str]:
        """
        Map xlsx filename patterns to sheet names containing data.

        Override in subclass to specify which sheet to read for each xlsx file.
        Default: 'DATA' sheet for all xlsx files.

        Returns:
            Dict mapping filename patterns (glob-style) to sheet names.
            Use '*' as a catch-all default.

        Example:
            return {
                'ASSESSMENT_PROFICIENCY_*.xlsx': 'DATA',
                'GAP_*.xlsx': 'DATA',
                '*': 'Sheet1'  # fallback
            }
        """
        return {'*': 'DATA'}

    def _find_data_files(self, source_dir: Path) -> List[Tuple[Path, Optional[str]]]:
        """
        Find all data files (CSV and XLSX) with optional sheet info.

        Args:
            source_dir: Directory to search for data files

        Returns:
            List of tuples: (file_path, sheet_name or None for CSV)
        """
        files: List[Tuple[Path, Optional[str]]] = []

        # CSV files (no sheet needed) - case insensitive
        for pattern in ["*.csv", "*.CSV"]:
            for f in source_dir.glob(pattern):
                if self.accepts_data_file(f):
                    files.append((f, None))

        # XLSX files (with sheet from config) - case insensitive
        for pattern in ["*.xlsx", "*.XLSX"]:
            for xlsx_file in source_dir.glob(pattern):
                if not self.accepts_data_file(xlsx_file):
                    continue
                sheet = self._get_xlsx_sheet(xlsx_file)
                files.append((xlsx_file, sheet))

        return files

    def _get_xlsx_sheet(self, xlsx_file: Path) -> str:
        """
        Determine which sheet to read from xlsx file.

        Uses fnmatch to match filename against patterns in xlsx_sheet_map.

        Args:
            xlsx_file: Path to xlsx file

        Returns:
            Sheet name to read
        """
        sheet_map = self.xlsx_sheet_map
        for pattern, sheet in sheet_map.items():
            if pattern == '*' or fnmatch.fnmatch(xlsx_file.name, pattern):
                return sheet
        return 'DATA'  # Default fallback

    def _read_data_file(self, file_path: Path, sheet: Optional[str] = None) -> pd.DataFrame:
        """
        Read CSV or XLSX file into DataFrame.

        Args:
            file_path: Path to data file
            sheet: Sheet name for xlsx files (ignored for csv)

        Returns:
            DataFrame with file contents (all columns as strings)
        """
        suffix = file_path.suffix.lower()

        if suffix == '.xlsx':
            logger.info(f"Reading xlsx file: {file_path.name}, sheet: {sheet or 'DATA'}")
            return pd.read_excel(
                file_path,
                sheet_name=sheet or 'DATA',
                dtype=str
            )
        else:
            # CSV file
            return pd.read_csv(
                file_path,
                encoding='utf-8-sig',
                dtype=str,
                low_memory=False
            )

    def get_column_mappings(self) -> Dict[str, str]:
        """
        Get combined column mappings (common + module-specific).
        
        Returns:
            Combined dictionary of column mappings
        """
        mappings = self.COMMON_COLUMN_MAPPINGS.copy()
        mappings.update(self.module_column_mappings)
        return mappings
    
    def normalize_column_names(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Normalize column names using combined mappings.
        
        Args:
            df: Input DataFrame
            
        Returns:
            DataFrame with normalized column names
        """
        # Handle BOM encoding issues
        if df.columns[0].startswith('﻿'):
            df.columns.values[0] = df.columns[0].replace('﻿', '')
        
        # Apply column mappings
        column_mappings = self.get_column_mappings()
        rename_dict = {col: column_mappings[col] for col in df.columns if col in column_mappings}
        return df.rename(columns=rename_dict)
    
    def standardize_missing_values(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Convert various missing value representations to pandas NA.

        ``read_csv(..., dtype=str)`` is StringDtype on pandas 3 and object
        on pandas 2.3.3. A check for ``dtype == "object"`` skips the
        StringDtype columns, so ``*``, a blank, and ``N/A`` stay in the
        cell there. Both dtypes are rewritten. A column whose name starts
        with ``_`` is left alone: modules copy the source text there
        before this method runs. pandas is unpinned.

        Args:
            df: Input DataFrame

        Returns:
            DataFrame with standardized missing values
        """
        # Replace missing indicators with pandas NA.
        # Columns that start with "_" are copies a module took before this
        # call (`_raw_` / `__raw_`). Those copies are StringDtype so a
        # published `*`, `N/A`, or `<10` stays available to that module.
        pd.set_option("future.no_silent_downcasting", True)
        for col in df.columns:
            if str(col).startswith("_"):
                continue
            if df[col].dtype == "object" or bool(pd.api.types.is_string_dtype(df[col])):
                result = df[col].replace(self.MISSING_VALUE_INDICATORS, pd.NA)
                df[col] = result.infer_objects(copy=False)

        return df
    
    def add_derived_fields(self, df: pd.DataFrame, derive_config: Dict[str, Any], source_file: str) -> pd.DataFrame:
        """
        Add derived fields based on configuration and source tracking.
        
        Args:
            df: Input DataFrame
            derive_config: Configuration for derived fields
            source_file: Source filename for tracking
            
        Returns:
            DataFrame with added derived fields
        """
        # Add configuration-based derived fields
        for field, value in derive_config.items():
            df[field] = value
        
        # Add source file tracking
        df['source_file'] = source_file
        
        # Add data source identification
        df['data_source'] = self.source_name
        
        return df
    
    def extract_school_id(self, row: pd.Series) -> str:
        """
        Extract and clean school ID from row data.
        
        Uses a standardized identifier for maximum longitudinal consistency:
        School Code is required across all years.
        
        Args:
            row: Data row
            
        Returns:
            Cleaned school ID string
        """
        # Primary: School Code (universally available, hierarchical structure)
        school_id = row.get('school_code', '')
        if pd.notna(school_id) and school_id != '':
            return self._clean_school_id(school_id)

        # We should use a consistent identifier across years. Throwing an error
        # to monitor our use of other columns as we migrate ETLs to this
        # standard.
        logger.error("CRITICAL: No valid school ID found in row")
        raise ValueError("No valid school ID found in row")
    
    def _clean_school_id(self, school_id: Any) -> str:
        """
        Clean and standardize school ID format.
        
        Args:
            school_id: Raw school ID value
            
        Returns:
            Cleaned school ID string
        """
        if pd.isna(school_id) or school_id == '':
            return 'unknown'
        
        # Convert to string and clean up formatting
        cleaned_id = str(school_id).strip()
        
        # Remove .0 suffix if present (from float conversion) but preserve leading zeros
        if cleaned_id.endswith('.0'):
            cleaned_id = cleaned_id[:-2]
        
        return cleaned_id
    
    def extract_year(self, row: pd.Series, source_file: str = '') -> str:
        """
        Extract year from school_year field or filename.

        Args:
            row: Data row
            source_file: Source filename (for fallback extraction)

        Returns:
            4-digit year string
        """
        year = row.get('school_year', '')

        if len(str(year)) == 8:  # Format: YYYYYYYY (e.g., "20232024")
            year = str(year)[-4:]  # Take last 4 digits (ending year)
        elif len(str(year)) == 4:  # Already 4 digits
            year = str(year)
        else:
            # "file_2025.CSV" and "KYRC26_*.csv" both encode the ending year.
            year = release_year_from_filename(source_file) or "2024"

        return year
    
    def standardize_school_name(self, school_name: str) -> str:
        """
        Standardize school names to ensure consistent district naming across years.

        KDE has changed their district naming convention over time:
        - 2023 and earlier: "---District Total---"
        - 2024 and later: "All Schools"
        - 2025: Blank/empty for district totals

        This method normalizes all to "---District Total---" for consistency.

        Args:
            school_name: Original school name from source data

        Returns:
            Standardized school name
        """
        if pd.isna(school_name):
            # 2025 files use blank School Name for district totals
            return '---District Total---'

        school_name = str(school_name).strip()

        # Empty string also indicates district total (2025 format)
        if school_name == '':
            return '---District Total---'

        # Standardize district total naming variations
        if school_name == 'All Schools':
            return '---District Total---'

        return school_name
    
    def normalize_grade_field(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Normalize grade field values for consistent reporting.
        
        Args:
            df: Input DataFrame
            
        Returns:
            DataFrame with normalized grade field
        """
        if 'grade' not in df.columns:
            return df
        
        grade_mapping = {
            'All Grades': 'all_grades',
            'ALL GRADES': 'all_grades',
            'Grade 1': 'grade_1',
            'Grade 2': 'grade_2',
            'Grade 3': 'grade_3',
            'Grade 4': 'grade_4',
            'Grade 5': 'grade_5',
            'Grade 6': 'grade_6',
            'Grade 7': 'grade_7',
            'Grade 8': 'grade_8',
            'Grade 9': 'grade_9',
            'Grade 10': 'grade_10',
            'Grade 11': 'grade_11',
            'Grade 12': 'grade_12',
            'Kindergarten': 'kindergarten',
            'Pre-K': 'pre_k',
            'Preschool': 'preschool'
        }
        
        df['grade'] = df['grade'].astype(str)
        df['grade'] = df['grade'].map(grade_mapping).fillna(
            df['grade'].str.lower().str.replace(' ', '_')
        )
        
        return df
    
    def should_skip_row(self, row: pd.Series) -> bool:
        """
        Determine if a row should be skipped (e.g., district aggregates).
        
        Args:
            row: Data row
            
        Returns:
            True if row should be skipped
        """
        demographic = row.get('demographic')
        
        # Skip rows with missing demographics
        if pd.isna(demographic):
            return True
        
        # Skip district aggregate rows (can be overridden by subclasses)
        if str(demographic) in self.DISTRICT_AGGREGATE_PATTERNS:
            return True
        
        return False
    
    def create_kpi_template(self, row: pd.Series, source_file: str) -> Optional[Dict[str, Any]]:
        """
        Create a base KPI record template from a data row.

        Args:
            row: Data row
            source_file: Source filename

        Returns:
            Base KPI record dictionary, or None if demographic should be filtered out
        """
        # Extract school identification
        school_id = self.extract_school_id(row)
        year = self.extract_year(row, source_file)
        
        # Map demographic using DemographicMapper
        original_demographic = row.get('demographic', 'All Students')
        student_group = self.demographic_mapper.map_demographic(
            original_demographic, year, source_file
        )

        # If demographic should be filtered out (e.g., accountability codes), return None
        if student_group is None:
            return None

        # Check if record is suppressed
        is_suppressed = row.get('suppressed', 'N') == 'Y'
        
        return {
            'district': row.get('district_name', 'Unknown District'),
            'school_id': school_id,
            'school_name': self.standardize_school_name(row.get('school_name', 'Unknown School')),
            'year': year,
            'student_group': student_group,
            'county_number': row.get('county_number', pd.NA),
            'county_name': row.get('county_name', pd.NA),
            'district_number': row.get('district_number', pd.NA),
            'school_code': row.get('school_code', pd.NA),
            'state_school_id': row.get('state_school_id', pd.NA),
            'nces_id': row.get('nces_id', pd.NA),
            'co_op': row.get('co_op', pd.NA),
            'co_op_code': row.get('co_op_code', pd.NA),
            'school_type': row.get('school_type', pd.NA),
            'suppressed': 'Y' if is_suppressed else 'N',
            'source_file': source_file,
            'last_updated': datetime.now().isoformat()
        }
    
    def convert_to_kpi_format(self, df: pd.DataFrame, source_file: str) -> pd.DataFrame:
        """
        Convert data to standardized KPI format.
        
        Args:
            df: Input DataFrame
            source_file: Source filename
            
        Returns:
            DataFrame in KPI format
        """
        kpi_rows = []
        
        for _, row in df.iterrows():
            # Skip rows that shouldn't be processed
            if self.should_skip_row(row):
                continue
            
            # Create base KPI template
            kpi_template = self.create_kpi_template(row, source_file)

            # Skip rows with filtered demographics (e.g., accountability codes)
            if kpi_template is None:
                continue

            # Extract metrics using module-specific logic
            metrics = self.extract_metrics(row)
            
            # Special handling for suppressed records: if no metrics extracted but record is suppressed,
            # create default metrics to ensure suppressed records are never lost
            if not metrics and kpi_template['suppressed'] == 'Y':
                metrics = self.get_suppressed_metric_defaults(row)
            
            # Create KPI rows for each metric
            for metric_name, value in metrics.items():
                kpi_record = kpi_template.copy()
                
                # Handle suppression and value assignment
                if kpi_template['suppressed'] == 'Y':
                    # For suppressed records, always include with NA value
                    kpi_record['value'] = pd.NA
                    kpi_record['metric'] = metric_name
                    kpi_rows.append(kpi_record)
                else:
                    # For non-suppressed records, validate and clean the value
                    try:
                        if pd.notna(value) and value != '':
                            kpi_record['value'] = float(value)
                            kpi_record['metric'] = metric_name
                            kpi_rows.append(kpi_record)
                        else:
                            continue  # Skip metrics with no value
                    except (ValueError, TypeError):
                        continue  # Skip invalid values
        
        if not kpi_rows:
            logger.warning("No valid KPI rows created")
            return pd.DataFrame()
        
        # Create KPI DataFrame with consistent column order
        kpi_df = pd.DataFrame(kpi_rows)

        # Only include columns that exist
        available_columns = [col for col in KPI_COLUMNS if col in kpi_df.columns]
        kpi_df = kpi_df[available_columns]
        
        return kpi_df
    
    def process_streaming_rows(self, raw_dir: Path, proc_dir: Path, cfg: dict) -> None:
        """
        True streaming processing: read → process → write row by row.
        Memory-efficient alternative to process() method.
        
        Args:
            raw_dir: Path to raw data directory
            proc_dir: Path to processed data directory  
            cfg: Configuration dictionary
        """
        source_dir = raw_dir / self.source_name
        
        if not source_dir.exists():
            logger.info(f"No raw data directory for {self.source_name}; skipping.")
            return
        
        # Find all CSV files (case-insensitive for .csv and .CSV extensions)
        csv_files = list(source_dir.glob("*.csv")) + list(source_dir.glob("*.CSV"))
        if not csv_files:
            logger.info(f"No CSV files found in {source_dir}; skipping.")
            return

        logger.info(f"Found {len(csv_files)} files to process for {self.source_name} (streaming mode)")
        
        # Set up streaming output
        output_path = proc_dir / f"{self.source_name}.csv"
        conf = Config(**cfg)
        total_kpi_rows = 0
        files_processed = 0
        
        # Initialize demographic tracking for validation
        demographic_tracker = {}
        
        with open(output_path, 'w', newline='', encoding='utf-8') as csvfile:
            writer = None
            header_written = False
            
            for csv_file in csv_files:
                if not self.accepts_data_file(csv_file):
                    continue
                files_processed += 1
                logger.info(f"Streaming {csv_file.name} ({files_processed}/{len(csv_files)})")
                
                try:
                    # Check if file is empty before attempting to read
                    if csv_file.stat().st_size == 0:
                        logger.warning(f"Empty file (0 bytes): {csv_file.name}")
                        continue
                    
                    file_kpi_rows = 0
                    
                    # Stream read CSV file row by row
                    with open(csv_file, 'r', encoding='utf-8-sig') as input_csv:
                        reader = csv.DictReader(input_csv)
                        
                        # Process header normalization (first row only)
                        if reader.fieldnames:
                            # Create a mock DataFrame with just the header for normalization
                            header_df = pd.DataFrame(columns=reader.fieldnames)
                            header_df = self.normalize_column_names(header_df)
                            normalized_fieldnames = list(header_df.columns)
                        else:
                            logger.warning(f"No header found in {csv_file.name}")
                            continue
                        
                        for row_num, raw_row in enumerate(reader, 1):
                            try:
                                # Progress logging for large files (every 10K rows)
                                if row_num % 10000 == 0:
                                    logger.info(f"  → Processing row {row_num:,} from {csv_file.name}")
                                
                                # Normalize column names and create pandas Series
                                normalized_row = {}
                                for old_col, new_col in zip(reader.fieldnames, normalized_fieldnames):
                                    normalized_row[new_col] = raw_row.get(old_col, '')
                                
                                # Convert to pandas Series for processing
                                row_series = pd.Series(normalized_row)
                                
                                # Apply standard transformations (row-level)
                                row_series = self._standardize_row_missing_values(row_series)
                                row_series = self._normalize_row_grade_field(row_series)
                                row_series = self._add_row_derived_fields(row_series, conf.derive, csv_file.name)
                                
                                # Apply configuration-based transformations
                                if conf.rename:
                                    row_series = row_series.rename(index=conf.rename)
                                
                                # Enforce data types from configuration
                                if conf.dtype:
                                    for col, dtype in conf.dtype.items():
                                        if col in row_series.index:
                                            try:
                                                if (dtype.lower().startswith('float') or 
                                                    dtype.lower().startswith('int') or 
                                                    dtype in ['Int64', 'Int32', 'Float64']):
                                                    row_series[col] = pd.to_numeric(row_series[col], errors='coerce')
                                                row_series[col] = pd.Series([row_series[col]]).astype(dtype).iloc[0]
                                            except Exception as e:
                                                logger.warning(f"Failed to convert {col} to {dtype} for row {row_num}: {e}")
                                
                                # Skip rows that shouldn't be processed
                                if self.should_skip_row(row_series):
                                    continue
                                
                                # Create base KPI template
                                kpi_template = self.create_kpi_template(row_series, csv_file.name)
                                
                                # Extract metrics using module-specific logic
                                metrics = self.extract_metrics(row_series)
                                
                                # Special handling for suppressed records
                                if not metrics and kpi_template['suppressed'] == 'Y':
                                    metrics = self.get_suppressed_metric_defaults(row_series)
                                
                                # Process each metric for this row
                                for metric_name, value in metrics.items():
                                    kpi_record = kpi_template.copy()
                                    
                                    # Handle suppression and value assignment
                                    if kpi_template['suppressed'] == 'Y':
                                        kpi_record['value'] = ''
                                        kpi_record['metric'] = metric_name
                                    else:
                                        try:
                                            if pd.notna(value) and value != '':
                                                kpi_record['value'] = float(value)
                                                kpi_record['metric'] = metric_name
                                            else:
                                                continue  # Skip metrics with no value
                                        except (ValueError, TypeError):
                                            continue  # Skip invalid values
                                    
                                    # Ensure school_id is string type, then the shared id step.
                                    if 'school_id' in kpi_record:
                                        kpi_record['school_id'] = str(kpi_record['school_id'])
                                    kpi_record = normalize_kpi_mapping(kpi_record)
                                    
                                    # Initialize CSV writer on first valid KPI record
                                    if not header_written:
                                        available_columns = [col for col in KPI_COLUMNS if col in kpi_record.keys()]
                                        writer = csv.DictWriter(csvfile, fieldnames=available_columns)
                                        writer.writeheader()
                                        header_written = True
                                    
                                    # Track demographics for validation
                                    year = str(kpi_record.get('year', ''))
                                    student_group = str(kpi_record.get('student_group', ''))
                                    if year and student_group:
                                        if year not in demographic_tracker:
                                            demographic_tracker[year] = set()
                                        demographic_tracker[year].add(student_group)
                                    
                                    # Write KPI record immediately
                                    row_dict = {col: kpi_record.get(col, '') for col in available_columns}
                                    writer.writerow(row_dict)
                                    file_kpi_rows += 1
                                    total_kpi_rows += 1
                                    
                                    # Progress logging for KPI output (every 50K KPI rows)
                                    if total_kpi_rows % 50000 == 0:
                                        logger.info(f"  → Written {total_kpi_rows:,} total KPI rows")
                                
                            except Exception as e:
                                logger.warning(f"Error processing row {row_num} in {csv_file.name}: {e}")
                                continue
                    
                    logger.info(f"✓ Completed {csv_file.name}: {row_num:,} input rows → {file_kpi_rows:,} KPI rows (Total: {total_kpi_rows:,})")
                    
                except Exception as e:
                    logger.error(f"Error processing {csv_file.name}: {e}")
                    continue
        
        if total_kpi_rows == 0:
            logger.warning("No valid KPI data files processed")
            return
        
        # Validate demographic coverage using tracked data
        validation_results = self._validate_demographics_from_tracker(demographic_tracker)

        # Save demographic report
        self._save_demographic_report(proc_dir, validation_results)
        
        logger.info(f"Completed streaming processing for {self.source_name}")
        logger.info(f"KPI data written to {output_path}")
        logger.info(f"Total KPI rows: {total_kpi_rows:,}")
        
        print(f"Wrote {output_path}")
        print(f"Demographic report: {proc_dir / f'{self.source_name}_demographic_report.md'}")
    
    def _standardize_row_missing_values(self, row: pd.Series) -> pd.Series:
        """Standardize missing values for a single row."""
        for col in row.index:
            if row[col] in self.MISSING_VALUE_INDICATORS:
                row[col] = pd.NA
        return row
    
    def _normalize_row_grade_field(self, row: pd.Series) -> pd.Series:
        """Normalize grade field for a single row."""
        if 'grade' not in row.index:
            return row
        
        grade_mapping = {
            'All Grades': 'all_grades',
            'ALL GRADES': 'all_grades',
            'Grade 1': 'grade_1',
            'Grade 2': 'grade_2',
            'Grade 3': 'grade_3',
            'Grade 4': 'grade_4',
            'Grade 5': 'grade_5',
            'Grade 6': 'grade_6',
            'Grade 7': 'grade_7',
            'Grade 8': 'grade_8',
            'Grade 9': 'grade_9',
            'Grade 10': 'grade_10',
            'Grade 11': 'grade_11',
            'Grade 12': 'grade_12',
            'Kindergarten': 'kindergarten',
            'Pre-K': 'pre_k',
            'Preschool': 'preschool'
        }
        
        grade_value = str(row['grade'])
        row['grade'] = grade_mapping.get(grade_value, grade_value.lower().replace(' ', '_'))
        return row
    
    def _add_row_derived_fields(self, row: pd.Series, derive_config: Dict[str, Any], source_file: str) -> pd.Series:
        """Add derived fields for a single row."""
        for field, value in derive_config.items():
            row[field] = value
        
        row['source_file'] = source_file
        row['data_source'] = self.source_name
        return row
    
    def process(self, raw_dir: Path, proc_dir: Path, cfg: dict) -> None:
        """
        Main transformation method with streaming output - template method pattern.

        Args:
            raw_dir: Path to raw data directory
            proc_dir: Path to processed data directory
            cfg: Configuration dictionary
        """
        source_dir = raw_dir / self.source_name

        if not source_dir.exists():
            logger.info(f"No raw data directory for {self.source_name}; skipping.")
            return

        # Find all data files (CSV and XLSX)
        data_files = self._find_data_files(source_dir)
        if not data_files:
            logger.info(f"No data files found in {source_dir}; skipping.")
            return

        logger.info(f"Found {len(data_files)} files to process for {self.source_name}")
        
        # Set up streaming output
        output_path = proc_dir / f"{self.source_name}.csv"
        conf = Config(**cfg)
        total_kpi_rows = 0
        files_processed = 0
        
        # Initialize demographic tracking for validation
        demographic_tracker = {}
        
        with open(output_path, 'w', newline='', encoding='utf-8') as csvfile:
            writer = None
            header_written = False

            for data_file, sheet in data_files:
                files_processed += 1
                logger.info(f"Processing {data_file.name} ({files_processed}/{len(data_files)})")

                try:
                    # Check if file is empty before attempting to read
                    if data_file.stat().st_size == 0:
                        logger.warning(f"Empty file (0 bytes): {data_file.name}")
                        continue

                    # Read data file (CSV or XLSX)
                    df = self._read_data_file(data_file, sheet)
                    
                    # Skip if empty DataFrame
                    if df.empty:
                        logger.warning(f"Empty DataFrame: {data_file.name}")
                        continue

                    # Apply standard transformations
                    df = self.normalize_column_names(df)
                    df = self.standardize_missing_values(df)
                    df = self.normalize_grade_field(df)
                    df = self.add_derived_fields(df, conf.derive, data_file.name)

                    # Apply configuration-based transformations
                    if conf.rename:
                        df = df.rename(columns=conf.rename)

                    # Enforce data types from configuration
                    if conf.dtype:
                        for col, dtype in conf.dtype.items():
                            if col in df.columns:
                                try:
                                    # Handle numeric types (float, int, and nullable Int64)
                                    if (dtype.lower().startswith('float') or 
                                        dtype.lower().startswith('int') or 
                                        dtype in ['Int64', 'Int32', 'Float64']):
                                        df[col] = pd.to_numeric(df[col], errors='coerce')
                                    df[col] = df[col].astype(dtype)
                                except Exception as e:
                                    logger.warning(f"Failed to convert column {col} to {dtype}: {e}")
                    
                    # Convert to KPI format
                    kpi_df = self.convert_to_kpi_format(df, data_file.name)
                    
                    if not kpi_df.empty:
                        # One district/state id convention, then a string school id
                        # so a later read does not infer an integer.
                        kpi_df = normalize_kpi_frame(kpi_df)
                        if 'school_id' in kpi_df.columns:
                            kpi_df['school_id'] = kpi_df['school_id'].astype(str)
                        
                        # Initialize CSV writer on first valid data
                        if not header_written:
                            # Only include columns that exist in KPI_COLUMNS
                            available_columns = [col for col in KPI_COLUMNS if col in kpi_df.columns]
                            kpi_df = kpi_df[available_columns]
                            
                            writer = csv.DictWriter(csvfile, fieldnames=available_columns)
                            writer.writeheader()
                            header_written = True
                        else:
                            # Ensure consistent column order for subsequent files
                            available_columns = [col for col in KPI_COLUMNS if col in kpi_df.columns]
                            kpi_df = kpi_df[available_columns]
                        
                        # Stream write KPI rows with progress logging for large datasets
                        kpi_rows_written = 0
                        for _, row in kpi_df.iterrows():
                            # Track demographics for validation
                            year = str(row.get('year', ''))
                            student_group = str(row.get('student_group', ''))
                            if year and student_group:
                                if year not in demographic_tracker:
                                    demographic_tracker[year] = set()
                                demographic_tracker[year].add(student_group)
                            
                            # Write row to CSV
                            row_dict = {col: row[col] if pd.notna(row[col]) else '' for col in available_columns}
                            writer.writerow(row_dict)
                            kpi_rows_written += 1
                            
                            # Progress logging for large files (every 50K rows)
                            if kpi_rows_written % 50000 == 0:
                                logger.info(f"  → Written {kpi_rows_written:,} KPI rows from {data_file.name} ({kpi_rows_written/len(kpi_df)*100:.1f}%)")

                        total_kpi_rows += len(kpi_df)
                        logger.info(f"✓ Completed {data_file.name}: {len(df)} → {len(kpi_df)} KPI rows (Running total: {total_kpi_rows:,})")
                    else:
                        logger.warning(f"No KPI data created from {data_file.name}")

                except Exception as e:
                    if is_kpi_integrity_error(e):
                        # The file was opened above, so a partial CSV already
                        # exists. Remove it. Leaving the earlier years would
                        # publish a master that silently omitted this file.
                        output_path.unlink(missing_ok=True)
                        raise
                    logger.error(f"Error processing {data_file.name}: {e}")
                    continue
        
        if total_kpi_rows == 0:
            logger.warning("No valid KPI data files processed")
            return
        
        # Validate demographic coverage using tracked data
        validation_results = self._validate_demographics_from_tracker(demographic_tracker)

        # Save demographic report
        self._save_demographic_report(proc_dir, validation_results)
        
        logger.info(f"Completed processing for {self.source_name}")
        logger.info(f"KPI data written to {output_path}")
        logger.info(f"Total KPI rows: {total_kpi_rows}")
        
        print(f"Wrote {output_path}")
        print(f"Demographic report: {proc_dir / f'{self.source_name}_demographic_report.md'}")
    
    def _validate_demographics(self, kpi_df: pd.DataFrame) -> List[Dict[str, List[str]]]:
        """Validate demographic coverage for processed data.

        Returns a list of validation results for each year.
        """
        years_processed = kpi_df['year'].unique().tolist()
        results: List[Dict[str, List[str]]] = []
        
        # Validate demographics for each year
        for year in years_processed:
            year_demographics = kpi_df[kpi_df['year'] == year]['student_group'].unique().tolist()
            validation_result = self.demographic_mapper.validate_demographics(year_demographics, year)
            results.append(validation_result)
            
            if validation_result['missing_required']:
                logger.warning(f"Missing required demographics for {year}: {validation_result['missing_required']}")
            if validation_result['unexpected']:
                logger.warning(f"Unexpected demographics for {year}: {validation_result['unexpected']}")
            
            logger.info(
                f"Year {year}: {len(validation_result['valid'])} valid demographics, "
                f"{len(validation_result['missing_optional'])} optional missing"
            )
        return results
    
    def _validate_demographics_from_tracker(self, demographic_tracker: Dict[str, set]) -> List[Dict[str, List[str]]]:
        """Validate demographic coverage using tracked demographics from streaming processing.
        
        Args:
            demographic_tracker: Dictionary mapping years to sets of student groups
            
        Returns:
            List of validation results for each year
        """
        results: List[Dict[str, List[str]]] = []
        
        # Validate demographics for each year
        for year, demographics_set in demographic_tracker.items():
            year_demographics = list(demographics_set)
            validation_result = self.demographic_mapper.validate_demographics(year_demographics, year)
            results.append(validation_result)
            
            if validation_result['missing_required']:
                logger.warning(f"Missing required demographics for {year}: {validation_result['missing_required']}")
            if validation_result['unexpected']:
                logger.warning(f"Unexpected demographics for {year}: {validation_result['unexpected']}")
            
            logger.info(
                f"Year {year}: {len(validation_result['valid'])} valid demographics, "
                f"{len(validation_result['missing_optional'])} optional missing"
            )
        return results
    
    def _save_demographic_report(self, proc_dir: Path, validation_results: List[Dict[str, List[str]]]) -> None:
        """Save demographic audit report for streaming processing."""
        audit_path = proc_dir / f"{self.source_name}_demographic_report.md"
        self.demographic_mapper.save_audit_report(audit_path, validation_results)
        logger.info(f"Demographic report written to {audit_path}")

    def _save_outputs(self, kpi_df: pd.DataFrame, proc_dir: Path, validation_results: List[Dict[str, List[str]]]) -> None:
        """Save KPI data and demographic audit log. 
        
        NOTE: This method is deprecated in favor of streaming output in process().
        Kept for backward compatibility with modules that may still use it.
        """
        # Save demographic mapping report
        audit_path = proc_dir / f"{self.source_name}_demographic_report.md"
        self.demographic_mapper.save_audit_report(audit_path, validation_results)
        
        # Write processed KPI data
        output_path = proc_dir / f"{self.source_name}.csv"
        kpi_df = normalize_kpi_frame(kpi_df)
        # Ensure school_id is string type before writing to prevent integer inference on read
        if 'school_id' in kpi_df.columns:
            kpi_df['school_id'] = kpi_df['school_id'].astype(str)
        kpi_df.to_csv(output_path, index=False)
        
        logger.info(f"KPI data written to {output_path}")
        logger.info(f"Demographic report written to {audit_path}")
        logger.info(f"Total KPI rows: {len(kpi_df)}, Total columns: {len(kpi_df.columns)}")
        
        # Log summary statistics
        if 'value' in kpi_df.columns:
            valid_values = kpi_df['value'].dropna()
            if len(valid_values) > 0:
                logger.info(f"KPI value range: {valid_values.min():.1f} - {valid_values.max():.1f}")
        
        # Log metric and demographic distribution
        if 'metric' in kpi_df.columns:
            metric_counts = kpi_df['metric'].value_counts()
            logger.info(f"Metrics created: {dict(metric_counts)}")
        
        if 'student_group' in kpi_df.columns:
            demo_counts = kpi_df['student_group'].value_counts()
            logger.info(f"Top 10 demographics: {dict(demo_counts.head(10))}")
        
        print(f"Wrote {output_path}")
        print(f"Demographic report: {audit_path}")