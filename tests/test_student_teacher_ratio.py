"""
Tests for Student-Teacher Ratio ETL module
"""
import pytest
from pathlib import Path
import pandas as pd
import tempfile
import yaml
from etl.constants import KPI_COLUMNS
import shutil
from etl.base_etl import KpiIntegrityError
from etl.student_teacher_ratio import transform, parse_ratio, StudentTeacherRatioETL
from etl_runner import run_etl_module

ROOT = Path(__file__).resolve().parents[1]


class TestParseRatio:
    """Test the parse_ratio function."""
    
    def test_standard_ratio_format(self):
        """Test parsing standard ratio format like '15:01'."""
        assert parse_ratio("15:01") == 15.0
        assert parse_ratio("20:01") == 20.0
        assert parse_ratio("12:01") == 12.0
    
    def test_decimal_ratio_format(self):
        """Test parsing ratios with decimals like '15.5:01'."""
        assert parse_ratio("15.5:01") == 15.5
        assert parse_ratio("12.3:01") == 12.3
    
    def test_plain_number(self):
        """Test parsing plain numbers (in case format changes)."""
        assert parse_ratio("15") == 15.0
        assert parse_ratio("20.5") == 20.5

    def test_one_teacher_denominator(self):
        """The figure before the colon is students per one teacher.

        2018-19 uses ``15:1``. The 2019-20 file stores seven ratios as
        ``48:01:00``. The numerator is the published ratio.
        """
        assert parse_ratio("15:1") == 15.0
        assert parse_ratio("48:01:00") == 48.0
        assert parse_ratio("28:01:00") == 28.0
        assert parse_ratio("0:01") == 0.0
        assert parse_ratio("00:01") == 0.0
        assert parse_ratio("0:00") == 0.0
        assert parse_ratio("0:00:00") == 0.0

    def test_rejects_a_denominator_other_than_one_teacher(self):
        """A ``:00`` denominator is a zero ratio only.

        ``15:00`` must not be stored as 15. ``15:2`` and ``15:01:30`` are
        not students per one teacher. Each returns ``pd.NA``, the same
        result as any other unparseable cell, and ``extract_metrics``
        skips it.
        """
        assert pd.isna(parse_ratio("15:00"))
        assert pd.isna(parse_ratio("15:00:00"))
        assert pd.isna(parse_ratio("15:2"))
        assert pd.isna(parse_ratio("15:01:30"))
        assert pd.isna(parse_ratio("0:00:30"))

    def test_comma_numerator(self):
        """A thousands separator in the numerator is not part of the ratio.

        No registered file contains one. The strip still has to work when
        ``dtype=str`` is StringDtype.
        """
        assert parse_ratio("1,015:01") == 1015.0
        assert parse_ratio(pd.Series(["1,015:01"], dtype="string").iloc[0]) == 1015.0
    
    def test_missing_value(self):
        """Test handling of missing values."""
        assert pd.isna(parse_ratio(pd.NA))
        assert pd.isna(parse_ratio(None))
    
    def test_invalid_format(self):
        """Test handling of invalid formats."""
        assert pd.isna(parse_ratio("invalid"))
        assert pd.isna(parse_ratio(""))
        assert pd.isna(parse_ratio("abc:def"))


class TestStudentTeacherRatioETL:
    
    def setup_method(self):
        """Setup test directories and sample data."""
        self.test_dir = Path(tempfile.mkdtemp())
        self.raw_dir = self.test_dir / "raw"
        self.proc_dir = self.test_dir / "processed"
        self.proc_dir.mkdir(parents=True)
        
        # Create sample raw data directory
        self.sample_dir = self.raw_dir / "student_teacher_ratio"
        self.sample_dir.mkdir(parents=True)
        
        # Create ETL instance for testing
        self.etl = StudentTeacherRatioETL('student_teacher_ratio')
    
    def teardown_method(self):
        """Clean up test directories."""
        shutil.rmtree(self.test_dir)
    
    def create_sample_2024_data(self):
        """Create sample KYRC24 format data."""
        data = pd.DataFrame({
            'School Year': ['20232024', '20232024', '20232024'],
            'County Number': ['001', '001', '001'],
            'County Name': ['Adair', 'Adair', 'Adair'],
            'District Number': ['001', '001', '001'],
            'District Name': ['Adair County', 'Adair County', 'Adair County'],
            'School Number': ['010', '011', '999'],
            'School Name': ['Adair County High School', 'Adair County Elementary', 'All Schools'],
            'School Code': ['001010', '001011', '001000'],
            'State School Id': ['001001010', '001001011', ''],
            'NCES ID': ['210003000001', '210003000002', ''],
            'CO-OP': ['GRREC', 'GRREC', 'GRREC'],
            'CO-OP Code': ['902', '902', '902'],
            'School Type': ['A1', 'A1', ''],
            'Student Teacher Ratio': ['15:01', '18:01', '16:01']
        })
        return data
    
    def create_sample_2025_data(self):
        """Create sample KYRC25 format data."""
        data = pd.DataFrame({
            'School Year': ['20242025', '20242025'],
            'County Number': ['001', '001'],
            'District Number': ['001', '001'],
            'School Number': ['010', '999'],
            'School Code': ['001010', '001000'],
            'District Name': ['Adair County', 'Adair County'],
            'School Name': ['Adair County High School', 'All Schools'],
            'Student Teacher Ratio': ['14.5:01', '15.8:01']
        })
        return data

    def test_column_mappings(self):
        """Test that column mappings include required fields."""
        mappings = self.etl.module_column_mappings
        
        assert 'Student Teacher Ratio' in mappings
        assert mappings['Student Teacher Ratio'] == 'ratio'

    def test_extract_metrics(self):
        """Test metric extraction from sample data."""
        sample_data = self.create_sample_2024_data()
        sample_data = self.etl.normalize_column_names(sample_data)
        
        # Test first row (15:01)
        row = sample_data.iloc[0]
        metrics = self.etl.extract_metrics(row)
        
        assert 'student_teacher_ratio' in metrics
        assert metrics['student_teacher_ratio'] == 15.0
        
        # Test second row (18:01)
        row = sample_data.iloc[1]
        metrics = self.etl.extract_metrics(row)
        assert metrics['student_teacher_ratio'] == 18.0

    def test_extract_metrics_with_decimal(self):
        """Test extraction of ratios with decimals."""
        sample_data = self.create_sample_2025_data()
        sample_data = self.etl.normalize_column_names(sample_data)
        
        row = sample_data.iloc[0]
        metrics = self.etl.extract_metrics(row)
        assert metrics['student_teacher_ratio'] == 14.5

    def test_extract_metrics_with_missing_data(self):
        """Test that rows with missing data are handled correctly."""
        data = pd.DataFrame({
            'School Year': ['20232024'],
            'County Number': ['001'],
            'District Number': ['001'],
            'School Number': ['010'],
            'School Code': ['001010'],
            'District Name': ['Test'],
            'School Name': ['Test'],
            'Student Teacher Ratio': [pd.NA]  # Missing
        })
        
        data = self.etl.normalize_column_names(data)
        row = data.iloc[0]
        
        # Should skip row with missing ratio
        assert self.etl.should_skip_row(row)

    def test_convert_to_kpi_format(self):
        """Test conversion to KPI format."""
        sample_data = self.create_sample_2024_data()
        sample_data = self.etl.normalize_column_names(sample_data)
        
        kpi_df = self.etl.convert_to_kpi_format(sample_data, "test_file.csv")
        
        # Check that DataFrame has correct columns
        assert set(kpi_df.columns).issubset(set(KPI_COLUMNS))
        
        # Check that we have the right number of KPI rows
        assert len(kpi_df) == 3  # 3 schools
        
        # Check specific metric exists
        metrics = kpi_df['metric'].unique()
        assert 'student_teacher_ratio' in metrics
        
        # Check values are correct
        high_school_row = kpi_df[kpi_df['school_id'] == '001010'].iloc[0]
        assert high_school_row['value'] == 15.0
        assert high_school_row['year'] == '2024'

    def test_suppressed_metric_defaults(self):
        """Test suppressed metric defaults."""
        sample_row = pd.Series({'ratio': '15:01'})
        defaults = self.etl.get_suppressed_metric_defaults(sample_row)
        
        assert 'student_teacher_ratio' in defaults
        assert pd.isna(defaults['student_teacher_ratio'])

    def test_should_skip_row(self):
        """Test row skipping logic."""
        # Row with no ratio should be skipped
        row_no_ratio = pd.Series({
            'ratio': pd.NA,
            'demographic': 'All Students'
        })
        assert self.etl.should_skip_row(row_no_ratio)
        
        # Valid row should not be skipped
        row_valid = pd.Series({
            'ratio': '15:01',
            'demographic': 'All Students'
        })
        assert not self.etl.should_skip_row(row_valid)

    def test_transform_integration(self):
        """Test complete transform function integration."""
        # Create sample files
        sample_2024 = self.create_sample_2024_data()
        sample_2025 = self.create_sample_2025_data()
        
        # Save to test directory
        sample_2024.to_csv(self.sample_dir / "KYRC24_OVW_Student_to_Teacher_Ratio.csv", index=False)
        sample_2025.to_csv(self.sample_dir / "KYRC25_OVW_Student_to_Teacher_Ratio.csv", index=False)
        
        # Run transform
        config = {}
        transform(self.raw_dir, self.proc_dir, config)
        
        # Check output file was created
        output_file = self.proc_dir / "student_teacher_ratio.csv"
        assert output_file.exists()
        
        # Load and validate output
        result_df = pd.read_csv(output_file)
        assert not result_df.empty
        assert set(result_df.columns).issubset(set(KPI_COLUMNS))
        
        # Check that we have data from both source files
        source_files = result_df['source_file'].unique()
        assert any('KYRC24' in f for f in source_files)
        assert any('KYRC25' in f for f in source_files)
        
        # Check years (years are integers in the DataFrame)
        years = result_df['year'].unique()
        assert 2024 in years
        assert 2025 in years

    def test_various_ratio_formats(self):
        """Test that various ratio formats are handled correctly."""
        data = pd.DataFrame({
            'School Year': ['20232024'] * 5,
            'County Number': ['001'] * 5,
            'District Number': ['001'] * 5,
            'School Number': ['010', '011', '012', '013', '014'],
            'School Code': ['001010', '001011', '001012', '001013', '001014'],
            'District Name': ['Test'] * 5,
            'School Name': ['A', 'B', 'C', 'D', 'E'],
            'Student Teacher Ratio': ['15:01', '20.5:01', '12:01', 'invalid', pd.NA]
        })
        
        data = self.etl.normalize_column_names(data)
        kpi_df = self.etl.convert_to_kpi_format(data, "test.csv")
        
        # Should have 3 valid rows (two invalid excluded)
        assert len(kpi_df) == 3
        assert 15.0 in kpi_df['value'].values
        assert 20.5 in kpi_df['value'].values
        assert 12.0 in kpi_df['value'].values


class TestKyrc26OptIn:
    """KYRC26 acceptance, the KYRC23 republish, and blank rows."""

    def setup_method(self):
        self.test_dir = Path(tempfile.mkdtemp())
        self.raw_dir = self.test_dir / "raw"
        self.proc_dir = self.test_dir / "processed"
        self.proc_dir.mkdir(parents=True)
        self.sample_dir = self.raw_dir / "student_teacher_ratio"
        self.sample_dir.mkdir(parents=True)
        self.etl = StudentTeacherRatioETL("student_teacher_ratio")

    def teardown_method(self):
        shutil.rmtree(self.test_dir)

    def test_kyrc26_file_is_accepted(self):
        """The permanent KYRC files and the historical names stay in scope."""
        assert self.etl.include_kyrc26 is True
        assert self.etl.module_column_mappings["Student Teacher Ratio"] == "ratio"
        assert self.etl.module_column_mappings["STDNT_TCH_RATIO"] == "ratio"
        assert (
            self.etl.module_column_mappings["STUDENT TO TEACHER RATIOSTUDENT TO TEACHER RATIO"]
            == "ratio"
        )

        accepted = [
            "KYRC26_OVW_Student_to_Teacher_Ratio.csv",
            "KYRC25_OVW_Student_to_Teacher_Ratio.csv",
            "KYRC24_OVW_Student_to_Teacher_Ratio.csv",
            "student_teacher_ratio_2023.csv",
            "student_teacher_ratio_2022.csv",
            "student_teacher_ratio_2021.csv",
            "student_teacher_ratio_2020.csv",
        ]
        for name in accepted:
            (self.sample_dir / name).write_text(
                "School Year,School Code,Student Teacher Ratio\n20252026,165170,15:01\n"
            )
        (self.sample_dir / "KYRC23_OVW_Student_to_Teacher_Ratio.csv").write_text(
            "School Year,School Code,Student Teacher Ratio\n20222023,001010,15:01\n"
        )

        found = sorted(path.name for path, _sheet in self.etl._find_data_files(self.sample_dir))
        assert found == sorted(accepted)

    def test_kyrc23_republish_is_skipped(self):
        """A leftover KYRC23 file must not write a second copy of 2023.

        The datasets file matches the registered 2022-23 extract on school
        code and ratio numerator. Accepting it would duplicate those KPI rows.
        """
        republish = (
            "School Year,District Name,School Name,School Code,Student Teacher Ratio\n"
            "20222023,Adair County,Adair County High School,001010,15:01\n"
        )
        (self.sample_dir / "KYRC23_OVW_Student_to_Teacher_Ratio.csv").write_text(republish)
        (self.sample_dir / "KYRC26_OVW_Student_to_Teacher_Ratio.csv").write_text(
            "School Year,District Name,School Name,School Code,Student Teacher Ratio\n"
            "20252026,Fayette County,Bryan Station High School,165170,15:01\n"
        )
        config = yaml.safe_load((ROOT / "config" / "mappings.yaml").read_text())
        transform(self.raw_dir, self.proc_dir, config["sources"]["student_teacher_ratio"])
        result = pd.read_csv(self.proc_dir / "student_teacher_ratio.csv", dtype=str)
        assert set(result["year"]) == {"2026"}
        assert set(result["source_file"]) == {"KYRC26_OVW_Student_to_Teacher_Ratio.csv"}
        assert float(result["value"].iloc[0]) == 15.0
        assert result["school_id"].iloc[0] == "165170"

    def test_blank_row_emits_nothing(self):
        """An empty ratio is not offered and emits no KPI row.

        notes/8: a row that is not suppressed and has every value empty is
        the absence of a row. These files have no Suppressed column and no
        all-blank ratio. The production config casts ``ratio`` to str.
        ``pd.NA`` is not evaluated as a boolean.
        """
        text = (
            "School Year,District Name,School Name,School Code,Student Teacher Ratio\n"
            "20252026,Fayette County,Bryan Station High School,165170,\n"
            "20252026,Fayette County,,165000,\n"
            "20252026,Adair County,Adair County High School,001010,15:01\n"
        )
        (self.sample_dir / "KYRC26_OVW_Student_to_Teacher_Ratio.csv").write_text(text)
        config = yaml.safe_load((ROOT / "config" / "mappings.yaml").read_text())
        transform(self.raw_dir, self.proc_dir, config["sources"]["student_teacher_ratio"])
        result = pd.read_csv(self.proc_dir / "student_teacher_ratio.csv", dtype=str)
        assert list(result["school_id"]) == ["001010"]
        assert float(result["value"].iloc[0]) == 15.0
        assert result["suppressed"].iloc[0] == "N"
        assert result["year"].iloc[0] == "2026"
        assert result["student_group"].iloc[0] == "All Students"

    def test_string_dtype_ratio_cells(self):
        """pandas 3 StringDtype still parses a ratio, including a comma.

        ``read_csv(..., dtype=str)`` returns StringDtype on pandas 3 and
        object on pandas 2.3.3. ``bool(pd.NA)`` is not used to detect that
        dtype or to test a missing cell. No registered file contains a comma.
        """
        frame = pd.DataFrame({
            "ratio": pd.Series(
                ["15:01", "48:01:00", "1,015:01", "", pd.NA],
                dtype="string",
            ),
        })
        assert not self.etl.should_skip_row(frame.iloc[0])
        assert not self.etl.should_skip_row(frame.iloc[1])
        assert not self.etl.should_skip_row(frame.iloc[2])
        assert self.etl.should_skip_row(frame.iloc[3])
        assert self.etl.should_skip_row(frame.iloc[4])
        assert self.etl.extract_metrics(frame.iloc[0])["student_teacher_ratio"] == 15.0
        assert self.etl.extract_metrics(frame.iloc[1])["student_teacher_ratio"] == 48.0
        assert self.etl.extract_metrics(frame.iloc[2])["student_teacher_ratio"] == 1015.0
        assert self.etl.extract_metrics(frame.iloc[3]) == {}
        assert self.etl.extract_metrics(frame.iloc[4]) == {}


def test_2023_filter_raises_when_the_kept_value_is_absent():
    """Corbin or Floyd with no adjacent-year row is an error, not a silent drop.

    The kept numbers are hard-coded. A 2023 frame that has school code 133
    and only the KYRC23 district total ``412:01`` does not match 15.
    """
    etl = StudentTeacherRatioETL("student_teacher_ratio")
    missing = pd.DataFrame(
        {
            "school_code": ["133", "133"],
            "district_name": ["Corbin Independent", "Corbin Independent"],
            "ratio": ["3:01", "412:01"],
        }
    )
    with pytest.raises(KpiIntegrityError, match="school_code=133"):
        etl._keep_2023_adjacent_year_totals(missing, "student_teacher_ratio_2023.csv")

    present = pd.DataFrame(
        {
            "school_code": ["133", "133", "175"],
            "district_name": [
                "Corbin Independent",
                "Corbin Independent",
                "Floyd County",
            ],
            "ratio": ["15:01", "412:01", "14:01"],
        }
    )
    kept = etl._keep_2023_adjacent_year_totals(
        present, "student_teacher_ratio_2023.csv"
    )
    assert list(kept["ratio"]) == ["15:01", "14:01"]
    untouched = etl._keep_2023_adjacent_year_totals(missing, "student_teacher_ratio_2022.csv")
    assert len(untouched) == 2


def test_missing_kept_2023_value_fails_the_module(tmp_path, capsys):
    """Editing the real Corbin 15:01 row fails the module and writes no CSV.

    The 2023 fixture lines are the historical file's Corbin and Floyd district
    totals. Only Corbin's kept ``15:01`` cell is changed to ``16:01``. A 2022
    excerpt is included so a swallowed error would still write
    ``student_teacher_ratio.csv`` without the 2023 rows. ``run_etl_module``
    calls ``transform``, so both catch sites have to re-raise.
    https://www.education.ky.gov/Open-House/data/HistoricalDatasets/student_teacher_ratio_2023.csv
    """
    raw_root = tmp_path / "raw"
    source_dir = raw_root / "student_teacher_ratio"
    source_dir.mkdir(parents=True)
    proc_dir = tmp_path / "processed"
    proc_dir.mkdir()
    fixture_dir = ROOT / "tests" / "fixtures" / "student_teacher_ratio"
    shutil.copy(fixture_dir / "student_teacher_ratio_2022.csv", source_dir)
    original = (fixture_dir / "student_teacher_ratio_2023.csv").read_text(encoding="utf-8")
    kept_line = (
        '20222023,118,WHITLEY,133,Corbin Independent,"",---District Total---,'
        '133,"","",SESC,907,"",15:01'
    )
    edited_line = kept_line.replace(",15:01", ",16:01")
    assert kept_line in original
    (source_dir / "student_teacher_ratio_2023.csv").write_text(
        original.replace(kept_line, edited_line, 1),
        encoding="utf-8",
    )
    config = yaml.safe_load((ROOT / "config" / "mappings.yaml").read_text())
    with pytest.raises(KpiIntegrityError, match="school_code=133"):
        run_etl_module(
            "student_teacher_ratio",
            raw_root,
            proc_dir,
            config["sources"]["student_teacher_ratio"],
        )
    assert not (proc_dir / "student_teacher_ratio.csv").exists()
    assert not (proc_dir / "student_teacher_ratio_demographic_report.md").exists()
    assert "✅ Completed student_teacher_ratio pipeline" not in capsys.readouterr().out


def test_starred_ratio_from_a_real_row_is_suppressed(tmp_path):
    """A star is value NA with suppressed Y.

    No registered student-teacher ratio file contains ``*``. The identity
    cells are KYRC26 Bryan Station High School, school code 165170, from
    https://kdeschoolreportcard.blob.core.windows.net/datasets/KYRC26_OVW_Student_to_Teacher_Ratio.csv
    copied into the fixture. Only that row's ratio cell is replaced with
    ``*`` in this test. The Adair row in the same file stays 15.
    """
    import csv

    source = (
        ROOT
        / "tests"
        / "fixtures"
        / "student_teacher_ratio"
        / "KYRC26_OVW_Student_to_Teacher_Ratio.csv"
    )
    raw_dir = tmp_path / "raw" / "student_teacher_ratio"
    raw_dir.mkdir(parents=True)
    proc_dir = tmp_path / "processed"
    proc_dir.mkdir()
    found = False
    with source.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.reader(handle))
    header = rows[0]
    ratio_index = header.index("Student Teacher Ratio")
    code_index = header.index("School Code")
    for row in rows[1:]:
        if row[code_index] == "165170":
            assert row[ratio_index] == "15:01"
            row[ratio_index] = "*"
            found = True
    assert found
    with (raw_dir / "KYRC26_OVW_Student_to_Teacher_Ratio.csv").open(
        "w", newline="", encoding="utf-8"
    ) as handle:
        csv.writer(handle).writerows(rows)

    config = yaml.safe_load((ROOT / "config" / "mappings.yaml").read_text())
    transform(tmp_path / "raw", proc_dir, config["sources"]["student_teacher_ratio"])
    result = pd.read_csv(proc_dir / "student_teacher_ratio.csv", dtype=str)
    starred = result[result["school_id"] == "165170"]
    assert len(starred) == 1
    assert pd.isna(starred.iloc[0]["value"])
    assert starred.iloc[0]["suppressed"] == "Y"
    assert starred.iloc[0]["district"] == "Fayette County"
    assert starred.iloc[0]["school_name"] == "Bryan Station High School"
    assert starred.iloc[0]["year"] == "2026"
    adair = result[result["school_id"] == "001010"]
    assert len(adair) == 1
    assert float(adair.iloc[0]["value"]) == 15.0
    assert adair.iloc[0]["suppressed"] == "N"


def test_registered_sources_are_the_permanent_files():
    """KYRC24, KYRC25, and KYRC26 are registered. KYRC23 is not."""
    config = yaml.safe_load((ROOT / "config" / "kde_sources.yaml").read_text())
    names = []
    for entry in config["raw_directories"]["student_teacher_ratio"]:
        names.append(entry["file"] if isinstance(entry, dict) else entry)

    assert names == [
        "KYRC24_OVW_Student_to_Teacher_Ratio.csv",
        "KYRC25_OVW_Student_to_Teacher_Ratio.csv",
        "KYRC26_OVW_Student_to_Teacher_Ratio.csv",
        "student_teacher_ratio_2023.csv",
        "student_teacher_ratio_2022.csv",
        "student_teacher_ratio_2021.csv",
        "student_teacher_ratio_2020.csv",
        "STUDENT_TEACHER_RATIO_18-19.xlsx",
    ]
    assert not any("KYRC23" in name for name in names)
    assert not any("Student_to_Teacher_Ratio_20" in name for name in names)
    assert not any("Student_Teacher_Ratio_20" in name for name in names)
