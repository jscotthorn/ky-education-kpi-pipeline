"""
End-to-end test for the CTE Participation ETL pipeline.
"""
import unittest
from pathlib import Path
import pandas as pd
import tempfile
from etl.constants import KPI_COLUMNS
import shutil
import sys
from etl.identifiers import stored_school_id

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from etl.cte_participation import transform


class TestCTEParticipationEndToEnd(unittest.TestCase):
    """End-to-end test for CTE Participation ETL pipeline."""
    
    def setUp(self):
        """Set up test fixtures."""
        # Create temporary directories for testing
        self.test_dir = tempfile.mkdtemp()
        self.raw_dir = Path(self.test_dir) / "raw" / "cte_participation"
        self.proc_dir = Path(self.test_dir) / "processed"
        self.raw_dir.mkdir(parents=True)
        self.proc_dir.mkdir(parents=True)
        
        # Test configuration
        self.config = {
            "derive": {
                "processing_date": "2025-07-21",
                "data_quality_flag": "test"
            }
        }
    
    def tearDown(self):
        """Clean up test fixtures."""
        shutil.rmtree(self.test_dir)
    
    def create_test_data_2024(self):
        """Create test data mimicking 2024 format."""
        data = {
            'School Year': ['20232024', '20232024', '20232024', '20232024'],
            'County Number': ['', '', '001', '001'],
            'County Name': ['', '', 'Adair', 'Adair'],
            'District Number': ['999', '999', '001', '001'],
            'District Name': ['All Districts', 'All Districts', 'Adair County', 'Adair County'],
            'School Number': ['', '', '001', '001'],
            'School Name': ['All Schools', 'All Schools', 'Adair County High School', 'Adair County High School'],
            'School Code': ['999000', '999000', '001001', '001001'],
            'State School Id': ['', '', '1234', '1234'],
            'NCES ID': ['', '', '210001001234', '210001001234'],
            'CO-OP': ['', '', 'GRREC', 'GRREC'],
            'CO-OP Code': ['', '', '902', '902'],
            'School Type': ['', '', 'High School', 'High School'],
            'Demographic': ['All Students', 'Female', 'All Students', 'Male'],
            'Total Number of Student': ['143,415', '68,598', '523', '275'],
            'CTE Participants in All Grades': ['68.7', '67.6', '72.5', '75.2'],
            'Grade 12 CTE Eligible Completer': ['17,597', '8,128', '125', '65'],
            'Grade 12 CTE Completers': ['42.3', '40.8', '45.5', '48.2']
        }
        df = pd.DataFrame(data)
        df.to_csv(self.raw_dir / 'KYRC24_CTE_Participation.csv', index=False)
    
    def create_test_data_2023(self):
        """Create test data mimicking 2023 format."""
        data = {
            'SCHOOL YEAR': ['20222023', '20222023', '20222023'],
            'COUNTY NUMBER': ['001', '001', '001'],
            'COUNTY NAME': ['ADAIR', 'ADAIR', 'ADAIR'],
            'DISTRICT NUMBER': ['001', '001', '001'],
            'DISTRICT NAME': ['Adair County', 'Adair County', 'Adair County'],
            'SCHOOL NUMBER': ['', '', ''],
            'SCHOOL NAME': ['---District Total---', '---District Total---', '---District Total---'],
            'SCHOOL CODE': ['001', '001', '001'],
            'STATE SCHOOL ID': ['', '', ''],
            'NCES ID': ['', '', ''],
            'CO-OP': ['GRREC', 'GRREC', 'GRREC'],
            'CO-OP CODE': ['902', '902', '902'],
            'SCHOOL TYPE': ['', '', ''],
            'DEMOGRAPHIC': ['All Students', 'Female', 'African American'],
            'TOTAL NUMBER OF STUDENT': ['*', '*', '*'],
            'CTE PARTICIPANTS IN ALL GRADES': ['377', '196', '8'],
            'GRADE 12 CTE ELIGIBLE COMPLETER': ['56', '33', '*'],
            'GRADE 12 CTE COMPLETERS': ['37', '26', '*']
        }
        df = pd.DataFrame(data)
        df.to_csv(self.raw_dir / 'cte_by_student_group_2023.csv', index=False)
    
    def test_end_to_end_pipeline(self):
        """Test the complete CTE Participation ETL pipeline."""
        # Create test data
        self.create_test_data_2024()
        self.create_test_data_2023()
        
        # Run the transform
        transform(self.raw_dir.parent, self.proc_dir, self.config)
        
        # Check that output file was created
        output_file = self.proc_dir / 'cte_participation.csv'
        self.assertTrue(output_file.exists())
        
        # Read and validate the output
        kpi_df = pd.read_csv(output_file)
        
        # Check required columns exist
        required_columns = KPI_COLUMNS
        for col in required_columns:
            self.assertIn(col, kpi_df.columns)
        
        # Check metrics are created
        metrics = kpi_df['metric'].unique()
        self.assertIn('cte_participation_rate', metrics)
        self.assertIn('cte_eligible_completer_count_grade_12', metrics)
        self.assertIn('cte_completer_count_grade_12', metrics)
        self.assertIn('cte_completion_rate_grade_12', metrics)
        
        # Check years are extracted correctly
        years = sorted(kpi_df['year'].unique())
        self.assertIn(2023, years)
        self.assertIn(2024, years)
        
        # Validate specific data points
        # Check 2024 All Students participation rate
        all_students_2024 = kpi_df[
            (kpi_df['year'] == 2024) & 
            (kpi_df['student_group'] == 'All Students') & 
            (kpi_df['district'] == 'All Districts') &
            (kpi_df['metric'] == 'cte_participation_rate')
        ]
        self.assertEqual(len(all_students_2024), 1)
        self.assertAlmostEqual(all_students_2024.iloc[0]['value'], 68.7, places=1)
        
        # Check demographic standardization
        demographics = kpi_df['student_group'].unique()
        self.assertIn('All Students', demographics)
        self.assertIn('Female', demographics)
        self.assertIn('Male', demographics)
        
        # Check suppression handling
        suppressed_records = kpi_df[kpi_df['suppressed'] == 'Y']
        self.assertTrue((suppressed_records['value'].isna()).all())
        
        # Verify demographic report was created
        demographic_report = self.proc_dir / 'cte_participation_demographic_report.md'
        self.assertTrue(demographic_report.exists())
    
    def test_numeric_conversion(self):
        """Test that numeric values with commas are properly converted."""
        # Create test data with comma-separated numbers
        self.create_test_data_2024()
        
        # Run the transform
        transform(self.raw_dir.parent, self.proc_dir, self.config)
        
        # Read output
        kpi_df = pd.read_csv(self.proc_dir / 'cte_participation.csv')
        
        # The KYRC24 "Grade 12 CTE Eligible Completer" cell is the completer count.
        completer_count = kpi_df[
            (kpi_df['year'] == 2024) &
            (kpi_df['student_group'] == 'All Students') &
            (kpi_df['district'] == 'All Districts') &
            (kpi_df['metric'] == 'cte_completer_count_grade_12')
        ]
        self.assertEqual(len(completer_count), 1)
        self.assertEqual(completer_count.iloc[0]['value'], 17597)  # comma removed
        eligible_2024 = kpi_df[
            (kpi_df['year'] == 2024) &
            (kpi_df['metric'] == 'cte_eligible_completer_count_grade_12')
        ]
        self.assertTrue(eligible_2024.empty)
    
    def test_invalid_data_handling(self):
        """Test handling of invalid data values."""
        # Create test data with valid demographics but invalid values
        data = {
            'School Year': ['20232024', '20232024', '20232024', '20232024'],
            'District Number': ['999', '999', '999', '999'],
            'District Name': ['All Districts', 'All Districts', 'All Districts', 'All Districts'],
            'School Name': ['All Schools', 'All Schools', 'All Schools', 'All Schools'],
            'School Code': ['999000', '999000', '999000', '999000'],
            'Demographic': ['All Students', 'Female', 'Male', 'African American'],
            'CTE Participants in All Grades': ['150.0', '-10.0', 'N/A', '85.0'],  # invalid values
            'Grade 12 CTE Eligible Completer': ['-50', 'ABC', '*', '100'],  # invalid values
            'Grade 12 CTE Completers': ['110.0', 'Suppressed', '-5.0', '40.5']  # invalid values
        }
        df = pd.DataFrame(data)
        df.to_csv(self.raw_dir / 'test_invalid.csv', index=False)
        
        # Also create a valid file to ensure some output is generated
        self.create_test_data_2024()
        
        # Run the transform
        transform(self.raw_dir.parent, self.proc_dir, self.config)
        
        # Read output
        kpi_df = pd.read_csv(self.proc_dir / 'cte_participation.csv')
        
        # A published rate above 100 is kept. A negative is not stored.
        all_students_invalid = kpi_df[
            (kpi_df['year'] == 2024) &
            (kpi_df['student_group'] == 'All Students') &
            (kpi_df['source_file'] == 'test_invalid.csv') &
            (kpi_df['metric'] == 'cte_participation_rate')
        ]
        self.assertEqual(len(all_students_invalid), 1)
        self.assertEqual(all_students_invalid.iloc[0]['value'], 150.0)
        self.assertEqual(all_students_invalid.iloc[0]['suppressed'], 'N')

        female_invalid = kpi_df[
            (kpi_df['year'] == 2024) &
            (kpi_df['student_group'] == 'Female') &
            (kpi_df['source_file'] == 'test_invalid.csv')
        ]
        self.assertTrue(female_invalid.empty)


FIXTURE_DIR = Path(__file__).resolve().parent / "fixtures" / "cte_participation"

# Published KYRC24 percents. KYRC23 rates are asserted separately.
# KYRC25 and KYRC26 do not emit either rate.
PRIOR_RATE_ANCHORS = {
    ("2024", "999000"): 68.7,
    ("2024", "165000"): 64.3,
    ("2024", "165170"): 61.3,
    ("2024", "001010"): 63.9,
}

# KYRC24 published completion percent and completer count. The count is the
# "Grade 12 CTE Eligible Completer" cell. The third slot is unused.
# KYRC25 grade-12 anchors are the two published counts, with no rate.
PRIOR_GRADE12_ANCHORS = {
    ("2024", "999000"): (42.3, 17597, None),
    ("2024", "165000"): (38.5, 1053, None),
    ("2024", "165170"): (29.5, 136, None),
    ("2024", "001010"): (26.2, 38, None),
    ("2025", "999000"): (None, 19096, 42834),
    ("2025", "165000"): (None, 1281, 2937),
    ("2025", "165170"): (None, 152, 504),
    ("2025", "001010"): (None, 40, 172),
}

# 2022 and 2023 annual files publish counts. The 2022 rate metrics are
# absent. 2023 rates come from KYRC23 and are not on the 3-digit district
# and state ids. Bryan Station 2022 is 77 completers and 413 eligible,
# stored as counts. The state enrollment cell is *.
COUNT_ANCHORS = {
    ("2022", "999"): {
        "cte_participant_count": 167510,
        "cte_eligible_completer_count_grade_12": 43229,
        "cte_completer_count_grade_12": 13624,
    },
    ("2022", "165"): {
        "cte_participant_count": 11123,
        "cte_eligible_completer_count_grade_12": 2763,
        "cte_completer_count_grade_12": 782,
    },
    ("2022", "165060"): {
        "cte_high_school_enrollment_count": 2573,
        "cte_participant_count": 2081,
        "cte_eligible_completer_count_grade_12": 489,
        "cte_completer_count_grade_12": 82,
    },
    ("2022", "165125"): {
        "cte_high_school_enrollment_count": 1760,
        "cte_participant_count": 1245,
        "cte_eligible_completer_count_grade_12": 298,
        "cte_completer_count_grade_12": 120,
    },
    ("2022", "165170"): {
        "cte_high_school_enrollment_count": 2017,
        "cte_participant_count": 1528,
        "cte_eligible_completer_count_grade_12": 413,
        "cte_completer_count_grade_12": 77,
    },
    ("2022", "165898"): {
        "cte_high_school_enrollment_count": 216,
        "cte_participant_count": 114,
        "cte_eligible_completer_count_grade_12": 35,
        "cte_completer_count_grade_12": 3,
    },
    ("2023", "999"): {
        "cte_participant_count": 123372,
        "cte_eligible_completer_count_grade_12": 25097,
        "cte_completer_count_grade_12": 11471,
    },
    ("2023", "165"): {
        "cte_participant_count": 7569,
        "cte_eligible_completer_count_grade_12": 1519,
        "cte_completer_count_grade_12": 599,
    },
    ("2023", "165060"): {
        "cte_high_school_enrollment_count": 2592,
        "cte_participant_count": 1300,
        "cte_eligible_completer_count_grade_12": 246,
        "cte_completer_count_grade_12": 94,
    },
    ("2023", "165125"): {
        "cte_high_school_enrollment_count": 1853,
        "cte_participant_count": 944,
        "cte_eligible_completer_count_grade_12": 250,
        "cte_completer_count_grade_12": 89,
    },
    ("2023", "165170"): {
        "cte_high_school_enrollment_count": 2132,
        "cte_participant_count": 976,
        "cte_eligible_completer_count_grade_12": 188,
        "cte_completer_count_grade_12": 50,
    },
    ("2023", "165898"): {
        "cte_high_school_enrollment_count": 224,
        "cte_participant_count": 39,
        "cte_eligible_completer_count_grade_12": 14,
    },
}


def _run_fixtures(tmp_path: Path, filenames: list) -> pd.DataFrame:
    """Copy committed real-row excerpts into a raw directory and transform them."""
    raw_dir = tmp_path / "raw"
    source_dir = raw_dir / "cte_participation"
    source_dir.mkdir(parents=True)
    proc_dir = tmp_path / "processed"
    proc_dir.mkdir()
    for name in filenames:
        (source_dir / name).write_bytes((FIXTURE_DIR / name).read_bytes())
    transform(raw_dir, proc_dir, {"derive": {"processing_date": "2026-10-17"}})
    output = proc_dir / "cte_participation.csv"
    assert output.exists(), filenames
    return pd.read_csv(output, dtype=str)


def _comparable(df: pd.DataFrame) -> pd.DataFrame:
    """Drop the processing timestamp and sort so two runs can be compared."""
    columns = [column for column in df.columns if column != "last_updated"]
    return df[columns].sort_values(columns).reset_index(drop=True)


def _rows(df: pd.DataFrame, year: str, school_id: str, student_group: str) -> pd.DataFrame:
    school_id = stored_school_id(school_id)
    return df[
        (df["year"] == year)
        & (df["school_id"] == school_id)
        & (df["student_group"] == student_group)
    ]


def _metric_value(df: pd.DataFrame, year: str, school_id: str, metric: str, student_group: str = "All Students"):
    matches = _rows(df, year, school_id, student_group)
    matches = matches[matches["metric"] == metric]
    assert len(matches) == 1, (year, school_id, metric, student_group, len(matches))
    return matches.iloc[0]


def test_kyrc26_real_rows_and_prior_year_unchanged(tmp_path):
    """2025-26 KPIs from real CTE rows, with fixed earlier-year anchors.

    State All Students in 2026 is 144,661 participants and 201,255
    enrollments. Neither rate is stored. KPI year is 2026, from school
    year 20252026. District is All Districts. The 2024 anchors are the
    published percents and the published completer count. The 2025 anchors
    are the published counts. 2022 anchors are the published counts. 2023
    count anchors stay the annual file. KYRC23 adds the published rates.
    """
    prior_names = [
        "cte_by_student_group_2022.csv",
        "cte_by_student_group_2023.csv",
        "KYRC23_CTE_Participation.csv",
        "KYRC24_CTE_Participation.csv",
        "KYRC25_CTE_Participation.csv",
    ]
    current_names = prior_names + ["KYRC26_CTE_Participation.csv"]
    prior_only = _run_fixtures(tmp_path / "prior", prior_names)
    combined = _run_fixtures(tmp_path / "combined", current_names)

    # Same-branch check only: adding the 2026 excerpt does not rewrite earlier rows.
    # The fixed anchors below are the prior-year regression.
    prior_slice = combined[combined["year"].isin(["2022", "2023", "2024", "2025"])]
    assert _comparable(prior_slice).equals(_comparable(prior_only))

    assert set(combined["source_file"]) == set(current_names)
    assert "20252026" not in set(combined["year"])
    assert set(combined.loc[combined["source_file"].str.startswith("KYRC26_"), "year"]) == {"2026"}

    for (year, school_id), rate in PRIOR_RATE_ANCHORS.items():
        row = _metric_value(combined, year, school_id, "cte_participation_rate")
        assert float(row["value"]) == rate
        assert row["suppressed"] == "N"
    for (year, school_id), (rate, eligible_or_completers, participants) in PRIOR_GRADE12_ANCHORS.items():
        if rate is None:
            assert "cte_completion_rate_grade_12" not in set(
                _rows(combined, year, school_id, "All Students")["metric"]
            )
        else:
            completion = _metric_value(combined, year, school_id, "cte_completion_rate_grade_12")
            assert float(completion["value"]) == rate
            assert completion["suppressed"] == "N"
        if participants is None:
            completers = _metric_value(combined, year, school_id, "cte_completer_count_grade_12")
            assert float(completers["value"]) == eligible_or_completers
            assert "cte_eligible_completer_count_grade_12" not in set(
                _rows(combined, year, school_id, "All Students")["metric"]
            )
        else:
            completers = _metric_value(combined, year, school_id, "cte_completer_count_grade_12")
            grade_participants = _metric_value(combined, year, school_id, "cte_participant_count_grade_12")
            assert float(completers["value"]) == eligible_or_completers
            assert float(grade_participants["value"]) == participants

    for (year, school_id), expected in COUNT_ANCHORS.items():
        for metric, value in expected.items():
            row = _metric_value(combined, year, school_id, metric)
            assert float(row["value"]) == value
            assert row["suppressed"] == "N"
        rates = _rows(combined, year, school_id, "All Students")
        count_rows = rates[rates["metric"].isin(expected)]
        assert set(count_rows["source_file"]) == {f"cte_by_student_group_{year}.csv"}
        # 2022 publishes counts only. 2023 district and state counts and
        # KYRC23 rates are stored on the same six-digit id.
        if year == "2022":
            assert "cte_participation_rate" not in set(rates["metric"])
            assert "cte_completion_rate_grade_12" not in set(rates["metric"])
        if school_id == "999":
            state_count = _metric_value(combined, year, school_id, "cte_eligible_completer_count_grade_12")
            assert state_count["district"] == "All Districts"
            assert state_count["school_name"] == "---State Total---"
            enrollment = _metric_value(combined, year, school_id, "cte_high_school_enrollment_count")
            assert enrollment["suppressed"] == "Y"
            assert pd.isna(enrollment["value"])
    learning_2023 = _rows(combined, "2023", "165898", "All Students")
    completers = learning_2023[learning_2023["metric"] == "cte_completer_count_grade_12"]
    assert len(completers) == 1
    assert completers.iloc[0]["suppressed"] == "Y"
    assert pd.isna(completers.iloc[0]["value"])
    assert completers.iloc[0]["source_file"] == "cte_by_student_group_2023.csv"
    # KYRC23 publishes 0.0 for both rates on this row and leaves the completer blank.
    assert float(_metric_value(combined, "2023", "165898", "cte_participation_rate")["value"]) == 0.0
    assert float(_metric_value(combined, "2023", "165898", "cte_completion_rate_grade_12")["value"]) == 0.0
    assert _metric_value(combined, "2023", "165898", "cte_participation_rate")["source_file"] == "KYRC23_CTE_Participation.csv"

    # Published KYRC23 rates. Counts for these schools stay on the annual file.
    published_2023 = {
        "999000": (59.1, 45.7),
        "165000": (55.7, 39.4),
        "165060": (50.2, 38.2),
        "165125": (50.9, 35.6),
        "165170": (45.8, 26.6),
        "001010": (0.0, 66.1),
    }
    for school_id, (participation, completion) in published_2023.items():
        participation_row = _metric_value(combined, "2023", school_id, "cte_participation_rate")
        completion_row = _metric_value(combined, "2023", school_id, "cte_completion_rate_grade_12")
        assert float(participation_row["value"]) == participation
        assert float(completion_row["value"]) == completion
        assert participation_row["suppressed"] == "N"
        assert completion_row["suppressed"] == "N"
        assert participation_row["source_file"] == "KYRC23_CTE_Participation.csv"
        assert completion_row["source_file"] == "KYRC23_CTE_Participation.csv"
    assert _metric_value(combined, "2023", "165060", "cte_participant_count")["source_file"] == "cte_by_student_group_2023.csv"
    kyrc23_rows = combined[combined["source_file"] == "KYRC23_CTE_Participation.csv"]
    assert set(kyrc23_rows["metric"]) <= {"cte_participation_rate", "cte_completion_rate_grade_12"}
    assert set(kyrc23_rows["year"]) == {"2023"}

    # KYRC24 state participant count is the "Total Number of Student" cell.
    # The participation rate stays the published percent.
    assert float(_metric_value(combined, "2024", "999000", "cte_participant_count")["value"]) == 143415
    harlan = _metric_value(combined, "2024", "235025", "cte_participation_rate", "American Indian or Alaska Native")
    assert float(harlan["value"]) == 400.0
    assert harlan["suppressed"] == "N"
    learning_zero = _metric_value(combined, "2024", "165898", "cte_participation_rate")
    assert float(learning_zero["value"]) == 0.0
    assert learning_zero["suppressed"] == "N"
    # The May 2026 republish prints completion 0.0 and leaves the completer
    # count blank. The May 2025 copy starred both cells.
    learning_completion = _metric_value(combined, "2024", "165898", "cte_completion_rate_grade_12")
    assert float(learning_completion["value"]) == 0.0
    assert learning_completion["suppressed"] == "N"
    assert "cte_completer_count_grade_12" not in set(_rows(combined, "2024", "165898", "All Students")["metric"])

    bryan_2024 = _metric_value(combined, "2024", "165170", "cte_participation_rate")
    bryan_2025 = _metric_value(combined, "2025", "165170", "cte_participant_count")
    assert bryan_2024["nces_id"] == "210186000388"
    assert bryan_2025["nces_id"] == "210186000000"
    assert float(bryan_2025["value"]) == 1483
    assert float(_metric_value(combined, "2025", "165170", "cte_high_school_enrollment_count")["value"]) == 2262
    assert "cte_participation_rate" not in set(_rows(combined, "2025", "165170", "All Students")["metric"])
    assert bryan_2024["district"] == "Fayette County"
    assert bryan_2025["school_name"] == "Bryan Station High School"

    state = _metric_value(combined, "2026", "999000", "cte_participant_count")
    assert float(state["value"]) == 144661
    assert state["suppressed"] == "N"
    assert state["district"] == "All Districts"
    assert state["school_name"] == "---District Total---"
    assert state["year"] == "2026"
    assert state["school_id"] == "999000"
    assert state["source_file"] == "KYRC26_CTE_Participation.csv"
    assert "cte_participation_rate" not in set(_rows(combined, "2026", "999000", "All Students")["metric"])
    assert float(_metric_value(combined, "2026", "999000", "cte_high_school_enrollment_count")["value"]) == 201255
    assert "cte_completion_rate_grade_12" not in set(_rows(combined, "2026", "999000", "All Students")["metric"])
    assert float(_metric_value(combined, "2026", "999000", "cte_completer_count_grade_12")["value"]) == 19990
    assert float(_metric_value(combined, "2026", "999000", "cte_participant_count_grade_12")["value"]) == 44038

    district = _metric_value(combined, "2026", "165000", "cte_participant_count")
    assert float(district["value"]) == 9972
    assert district["district"] == "Fayette County"
    assert district["school_name"] == "---District Total---"
    assert district["school_id"] == "165000"
    assert district["co_op"] == "CKEC"
    assert district["co_op_code"] == "901"
    assert district["nces_id"] == "2101860"
    assert district["suppressed"] == "N"
    assert "cte_participation_rate" not in set(_rows(combined, "2026", "165000", "All Students")["metric"])
    assert float(_metric_value(combined, "2026", "165000", "cte_high_school_enrollment_count")["value"]) == 13244
    assert "cte_completion_rate_grade_12" not in set(_rows(combined, "2026", "165000", "All Students")["metric"])
    assert float(_metric_value(combined, "2026", "165000", "cte_completer_count_grade_12")["value"]) == 1404
    assert float(_metric_value(combined, "2026", "165000", "cte_participant_count_grade_12")["value"]) == 2946

    school = _metric_value(combined, "2026", "165170", "cte_participant_count")
    assert float(school["value"]) == 1358
    assert school["district"] == "Fayette County"
    assert school["school_name"] == "Bryan Station High School"
    assert school["state_school_id"] == "034165170"
    assert school["nces_id"] == "210186000388"
    assert school["school_type"] == "A1"
    assert school["county_name"] == "FAYETTE"
    assert school["co_op"] == "CKEC"
    assert school["co_op_code"] == "901"
    assert school["suppressed"] == "N"
    assert "cte_participation_rate" not in set(_rows(combined, "2026", "165170", "All Students")["metric"])
    assert float(_metric_value(combined, "2026", "165170", "cte_high_school_enrollment_count")["value"]) == 2241
    assert "cte_completion_rate_grade_12" not in set(_rows(combined, "2026", "165170", "All Students")["metric"])
    assert float(_metric_value(combined, "2026", "165170", "cte_completer_count_grade_12")["value"]) == 144
    assert float(_metric_value(combined, "2026", "165170", "cte_participant_count_grade_12")["value"]) == 482

    adair = _metric_value(combined, "2026", "001010", "cte_participant_count")
    assert float(adair["value"]) == 454
    assert adair["district"] == "Adair County"
    assert adair["school_name"] == "Adair County High School"
    assert adair["nces_id"] == "210003000001"
    assert adair["co_op"] == "GRREC"
    assert adair["co_op_code"] == "902"
    assert "cte_participation_rate" not in set(_rows(combined, "2026", "001010", "All Students")["metric"])
    assert float(_metric_value(combined, "2026", "001010", "cte_high_school_enrollment_count")["value"]) == 818
    assert "cte_completion_rate_grade_12" not in set(_rows(combined, "2026", "001010", "All Students")["metric"])
    assert float(_metric_value(combined, "2026", "001010", "cte_completer_count_grade_12")["value"]) == 37

    # Partial suppression. Participants 15 and enrollments 18 are published.
    # The participation rate is not calculated. The two 12th-grade cells are
    # * and are stored as value NA with suppressed Y.
    partial = _rows(combined, "2026", "165000", "American Indian or Alaska Native")
    assert set(partial["metric"]) == {
        "cte_participant_count",
        "cte_high_school_enrollment_count",
        "cte_completer_count_grade_12",
        "cte_participant_count_grade_12",
    }
    assert float(_metric_value(combined, "2026", "165000", "cte_participant_count", "American Indian or Alaska Native")["value"]) == 15
    assert float(_metric_value(combined, "2026", "165000", "cte_high_school_enrollment_count", "American Indian or Alaska Native")["value"]) == 18
    assert partial.iloc[0]["district"] == "Fayette County"
    for metric in (
        "cte_completer_count_grade_12",
        "cte_participant_count_grade_12",
    ):
        starred = _metric_value(combined, "2026", "165000", metric, "American Indian or Alaska Native")
        assert starred["suppressed"] == "Y"
        assert pd.isna(starred["value"])

    # Foster Care publishes participants 21 and enrollment 49. The participation
    # rate is not calculated. Grade-12 completers are * and grade-12 participants are 6.
    foster = _rows(combined, "2026", "165170", "Foster Care")
    assert "cte_participation_rate" not in set(foster["metric"])
    assert float(_metric_value(combined, "2026", "165170", "cte_participant_count", "Foster Care")["value"]) == 21
    assert float(_metric_value(combined, "2026", "165170", "cte_high_school_enrollment_count", "Foster Care")["value"]) == 49
    assert float(_metric_value(combined, "2026", "165170", "cte_participant_count_grade_12", "Foster Care")["value"]) == 6
    completers = _metric_value(combined, "2026", "165170", "cte_completer_count_grade_12", "Foster Care")
    assert completers["suppressed"] == "Y"
    assert pd.isna(completers["value"])
    assert "cte_completion_rate_grade_12" not in set(foster["metric"])
    assert foster.iloc[0]["school_name"] == "Bryan Station High School"

    # KYRC24 republish leaves the completer count blank and keeps the other
    # three cells as *. The May 2025 copy starred the completer count too.
    # KYRC26 is still fully starred.
    hawaiian_2024 = _rows(combined, "2024", "165170", "Native Hawaiian or Pacific Islander")
    assert set(hawaiian_2024["metric"]) == {
        "cte_participant_count",
        "cte_participation_rate",
        "cte_completion_rate_grade_12",
    }
    assert (hawaiian_2024["suppressed"] == "Y").all()
    assert hawaiian_2024["value"].isna().all()
    assert "cte_completer_count_grade_12" not in set(hawaiian_2024["metric"])
    hawaiian_2026 = _rows(combined, "2026", "165170", "Native Hawaiian or Pacific Islander")
    assert set(hawaiian_2026["metric"]) == {
        "cte_participant_count",
        "cte_high_school_enrollment_count",
        "cte_completer_count_grade_12",
        "cte_participant_count_grade_12",
    }
    assert (hawaiian_2026["suppressed"] == "Y").all()
    assert hawaiian_2026["value"].isna().all()

    # Career center: enrollment is the text N/A (not applicable; students count
    # at their home school). There is no participation rate and no completion
    # rate. Grade-12 counts stay: 122 completers and 241 participants.
    allen = _rows(combined, "2026", "005901", "All Students")
    assert set(allen["metric"]) == {
        "cte_participant_count",
        "cte_completer_count_grade_12",
        "cte_participant_count_grade_12",
    }
    assert float(_metric_value(combined, "2026", "005901", "cte_participant_count")["value"]) == 739
    assert float(_metric_value(combined, "2026", "005901", "cte_completer_count_grade_12")["value"]) == 122
    assert float(_metric_value(combined, "2026", "005901", "cte_participant_count_grade_12")["value"]) == 241
    assert allen.iloc[0]["school_name"] == "Allen County Career and Technical Center"
    assert allen.iloc[0]["school_type"] == "A2"
    assert allen.iloc[0]["nces_id"] == "210007002061"
    assert (allen["suppressed"] == "N").all()

    # Star beside an N/A enrollment. N/A is an empty denominator, so there is
    # no participation rate and no enrollment row. The starred counts are Y.
    allen_star = _rows(combined, "2026", "005901", "American Indian or Alaska Native")
    assert "cte_participation_rate" not in set(allen_star["metric"])
    assert "cte_high_school_enrollment_count" not in set(allen_star["metric"])
    assert set(allen_star["metric"]) == {
        "cte_participant_count",
        "cte_completer_count_grade_12",
        "cte_participant_count_grade_12",
    }
    assert (allen_star["suppressed"] == "Y").all()
    assert allen_star["value"].isna().all()

    # The 2025 career-center row has the same N/A enrollment. Published
    # grade-12 values stay what the base parser wrote. NCES id differs.
    allen_2025 = _rows(combined, "2025", "005901", "All Students")
    assert "cte_participation_rate" not in set(allen_2025["metric"])
    assert "cte_completion_rate_grade_12" not in set(allen_2025["metric"])
    assert float(_metric_value(combined, "2025", "005901", "cte_completer_count_grade_12")["value"]) == 107
    assert float(_metric_value(combined, "2025", "005901", "cte_participant_count_grade_12")["value"]) == 233
    assert allen_2025.iloc[0]["nces_id"] == "210007000000"

    # KYRC25 Bryan Station Military Dependent publishes enrollment 3.
    # Participants and both grade-12 cells are *. The participation rate is absent.
    military = _rows(combined, "2025", "165170", "Military Dependent")
    assert "cte_participation_rate" not in set(military["metric"])
    assert float(_metric_value(combined, "2025", "165170", "cte_high_school_enrollment_count", "Military Dependent")["value"]) == 3
    assert (military[military["metric"] == "cte_participant_count"]["suppressed"] == "Y").all()
    assert (military[military["metric"] == "cte_completer_count_grade_12"]["suppressed"] == "Y").all()

    # 2024 Foster Care publishes the participation rate and a participant
    # count of 9. The grade-12 cells are *. The eligible header is the
    # completer count.
    foster_2024 = _rows(combined, "2024", "165170", "Foster Care")
    assert float(_metric_value(combined, "2024", "165170", "cte_participation_rate", "Foster Care")["value"]) == 29.0
    assert float(_metric_value(combined, "2024", "165170", "cte_participant_count", "Foster Care")["value"]) == 9
    assert _metric_value(combined, "2024", "165170", "cte_participation_rate", "Foster Care")["suppressed"] == "N"
    completers = _metric_value(combined, "2024", "165170", "cte_completer_count_grade_12", "Foster Care")
    assert completers["suppressed"] == "Y"
    assert pd.isna(completers["value"])
    assert "cte_eligible_completer_count_grade_12" not in set(foster_2024["metric"])
    assert set(foster_2024["metric"]) == {
        "cte_participant_count",
        "cte_participation_rate",
        "cte_completer_count_grade_12",
        "cte_completion_rate_grade_12",
    }
    keys = combined[["year", "school_id", "student_group", "metric"]]
    assert not keys.duplicated().any()


if __name__ == '__main__':
    unittest.main()