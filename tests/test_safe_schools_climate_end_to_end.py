"""End-to-end tests for Safe Schools Climate ETL pipeline."""
import pytest
import pandas as pd
import tempfile
from pathlib import Path
import sys
from etl.constants import KPI_COLUMNS

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from etl.safe_schools_climate import transform


@pytest.fixture
def setup_test_data(tmp_path):
    """Create test data files."""
    raw_dir = tmp_path / "raw" / "safe_schools_climate"
    raw_dir.mkdir(parents=True)
    processed_dir = tmp_path / "processed"
    processed_dir.mkdir()
    
    # Create test precautionary measures file
    precautionary_data = pd.DataFrame({
        'School Year': ['20232024', '20232024', '20232024'],
        'County Number': ['001', '001', '001'],
        'County Name': ['TEST COUNTY', 'TEST COUNTY', 'TEST COUNTY'],
        'District Number': ['001', '001', '001'],
        'District Name': ['Test District', 'Test District', 'Test District'],
        'School Number': ['010', '020', '030'],
        'School Name': ['Test High School', 'Test Middle School', 'Test Elementary'],
        'School Code': ['001010', '001020', '001030'],
        'State School Id': ['001001010', '001001020', '001001030'],
        'NCES ID': ['210003000001', '210003000002', '210003000003'],
        'CO-OP': ['GRREC', 'GRREC', 'GRREC'],
        'CO-OP Code': ['902', '902', '902'],
        'School Type': ['A1', 'A1', 'A1'],
        'Are visitors to the building required to sign-in?': ['Yes', 'Yes', 'No'],
        'Do all classroom doors lock from the inside?': ['Yes', 'No', 'Yes'],
        'Do all classrooms have access to a telephone accessing outside lines?': ['Yes', 'Yes', 'Yes'],
        'Does your school administer a school climate survey annually?': ['Yes', 'Yes', 'Yes'],
        'Does your school collect and use student survey data?': ['Yes', 'No', 'Yes'],
        'Does your school have a full-time School Resource Officer?': ['Yes', 'Yes', 'No'],
        'Does your school have a process in place to provide mental health referrals for students?': ['Yes', 'Yes', 'Yes'],
        'Is the district discipline code distributed to parents?': ['Yes', 'Yes', 'Yes']
    })
    
    precautionary_file = raw_dir / "KYRC24_SAFE_Precautionary_Measures.csv"
    precautionary_data.to_csv(precautionary_file, index=False)

    # Create older precautionary measures file with synonym columns
    older_precautionary = pd.DataFrame({
        'SCHOOL YEAR': ['20212022'],
        'COUNTY NUMBER': ['001'],
        'COUNTY NAME': ['TEST COUNTY'],
        'DISTRICT NUMBER': ['001'],
        'DISTRICT NAME': ['Test District'],
        'SCHOOL NUMBER': ['050'],
        'SCHOOL NAME': ['Legacy School'],
        'SCHOOL CODE': ['001050'],
        'STATE SCHOOL ID': ['001001050'],
        'NCES ID': ['210003000005'],
        'CO-OP': ['GRREC'],
        'CO-OP CODE': ['902'],
        'SCHOOL TYPE': ['A1'],
        'Visitors required to sign-in': ['Yes'],
        'All classroom doors lock from the inside.': ['Yes'],
        'All classrooms have access to telephone': ['Yes'],
        'School climate survey administered annually.': ['Yes'],
        'Student survey data collected and used': ['Yes'],
        'Full-time resource officer': ['No'],
        'Mental health referral process in place': ['Yes'],
        'District discipline code distributed to parents': ['Yes']
    })

    old_file = raw_dir / "precautionary_measures_2022.csv"
    older_precautionary.to_csv(old_file, index=False)
    
    # Create accountability profile file for 2023 with climate/safety data
    accountability_data_2023 = pd.DataFrame({
        'SCHOOL YEAR': ['20222023', '20222023', '20222023'],
        'COUNTY NUMBER': ['001', '001', '001'],
        'COUNTY NAME': ['TEST COUNTY', 'TEST COUNTY', 'TEST COUNTY'],
        'DISTRICT NUMBER': ['001', '001', '001'],
        'DISTRICT NAME': ['Test District', 'Test District', 'Test District'],
        'SCHOOL NUMBER': ['', '', ''],
        'SCHOOL NAME': ['---District Total---', '---District Total---', '---District Total---'],
        'SCHOOL CODE': ['001', '001', '001'],
        'STATE SCHOOL ID': ['', '', ''],
        'NCES ID': ['', '', ''],
        'CO-OP': ['GRREC', 'GRREC', 'GRREC'],
        'CO-OP CODE': ['902', '902', '902'],
        'SCHOOL TYPE': ['', '', ''],
        'DEMOGRAPHIC': ['All Students', 'Female', 'Male'],
        'LEVEL': ['MS', 'MS', 'MS'],
        'SUPPRESSED': ['N', 'N', 'N'],
        'QUALITY OF SCHOOL CLIMATE AND SAFETY COMBINED INDICATOR RATE': [75.5, 78.8, 72.2]
    })
    
    accountability_file_2023 = raw_dir / "accountability_profile_2023.csv"
    accountability_data_2023.to_csv(accountability_file_2023, index=False)
    
    # Create 2024 KYRC index scores file with direct index data
    index_data_2024 = pd.DataFrame({
        'School Year': ['20232024', '20232024', '20232024'],
        'County Number': ['001', '001', '001'],
        'County Name': ['TEST COUNTY', 'TEST COUNTY', 'TEST COUNTY'],
        'District Number': ['001', '001', '001'],
        'District Name': ['Test District', 'Test District', 'Test District'],
        'School Number': ['010', '010', '020'],
        'School Name': ['Test High School', 'Test High School', 'Test Middle School'],
        'School Code': ['001010', '001010', '001020'],
        'State School Id': ['001001010', '001001010', '001001020'],
        'NCES ID': ['210003000001', '210003000001', '210003000002'],
        'CO-OP': ['GRREC', 'GRREC', 'GRREC'],
        'CO-OP Code': ['902', '902', '902'],
        'School Type': ['A1', 'A1', 'A1'],
        'Demographic': ['All Students', 'African American', 'All Students'],
        'Level': ['High School', 'High School', 'Middle School'],
        'Suppressed': ['N', 'Y', 'N'],
        'Climate Index': [70.0, '', 82.5],
        'Safety Index': [65.0, '', 78.3]
    })
    
    index_file_2024 = raw_dir / "KYRC24_ACCT_Index_Scores.csv"
    index_data_2024.to_csv(index_file_2024, index=False)
    
    return raw_dir.parent, processed_dir


def test_safe_schools_climate_transform_creates_output(setup_test_data):
    """Test that transform creates output file."""
    raw_dir, processed_dir = setup_test_data
    
    config = {
        "derive": {
            "processing_date": "2025-07-21",
            "data_quality_flag": "reviewed"
        }
    }
    
    # Run transform
    transform(raw_dir, processed_dir, config)
    
    # Check output file exists
    output_file = processed_dir / "safe_schools_climate.csv"
    assert output_file.exists()


def test_safe_schools_climate_output_structure(setup_test_data):
    """Test output file has correct structure."""
    raw_dir, processed_dir = setup_test_data
    
    config = {}
    transform(raw_dir, processed_dir, config)
    
    # Read output
    output_file = processed_dir / "safe_schools_climate.csv"
    df = pd.read_csv(output_file)
    
    # Check required columns
    required_columns = KPI_COLUMNS

    for col in required_columns:
        assert col in df.columns, f"Missing required column: {col}"


def test_safe_schools_climate_metrics_generated(setup_test_data):
    """Test that all three metric types are generated."""
    raw_dir, processed_dir = setup_test_data
    
    config = {}
    transform(raw_dir, processed_dir, config)
    
    # Read output
    output_file = processed_dir / "safe_schools_climate.csv"
    df = pd.read_csv(output_file)
    
    # Check metrics
    metrics = df['metric'].unique()
    assert 'safety_policy_compliance_rate' in metrics
    # Level is part of the metric name, so elementary, middle, and high
    # rows that share a school code do not collapse.
    assert 'climate_index_score_high' in metrics
    assert 'safety_index_score_high' in metrics
    assert 'climate_index_score_middle' in metrics
    assert 'safety_index_score_middle' in metrics


def test_safe_schools_climate_policy_compliance_calculation(setup_test_data):
    """Test policy compliance rate calculations."""
    raw_dir, processed_dir = setup_test_data
    
    config = {}
    transform(raw_dir, processed_dir, config)
    
    df = pd.read_csv(processed_dir / "safe_schools_climate.csv")
    
    # Check policy compliance rates
    policy_df = df[df['metric'] == 'safety_policy_compliance_rate']
    
    # Test High School should have 100% (all Yes)
    high_school = policy_df[policy_df['school_name'] == 'Test High School']
    # Debug: print what we got
    if len(high_school) != 1:
        print(f"Expected 1 record for Test High School, got {len(high_school)}")
        print(high_school[['school_name', 'year', 'source_file', 'value']])
    assert len(high_school) == 1
    assert high_school.iloc[0]['value'] == 100.0
    
    # Test Middle School should have 75% (6 Yes out of 8)
    middle_school = policy_df[policy_df['school_name'] == 'Test Middle School']
    assert len(middle_school) == 1
    assert middle_school.iloc[0]['value'] == 75.0
    
    # Test Elementary should have 75% (6 Yes out of 8)
    elementary = policy_df[policy_df['school_name'] == 'Test Elementary']
    assert len(elementary) == 1
    assert elementary.iloc[0]['value'] == 75.0

    # Legacy School from 2022 file should have 87.5% (7 Yes out of 8)
    legacy = policy_df[policy_df['school_name'] == 'Legacy School']
    assert len(legacy) == 1
    assert legacy.iloc[0]['value'] == 87.5


def test_safe_schools_climate_index_scores(setup_test_data):
    """Test climate and safety index scores."""
    raw_dir, processed_dir = setup_test_data
    
    config = {}
    transform(raw_dir, processed_dir, config)
    
    df = pd.read_csv(processed_dir / "safe_schools_climate.csv")
    
    # Check 2024 climate scores from direct index file
    climate_2024 = df[(df['metric'] == 'climate_index_score_high') & 
                      (df['year'] == 2024) & 
                      (df['student_group'] == 'All Students') &
                      (df['school_name'] == 'Test High School')]
    assert len(climate_2024) == 1
    assert climate_2024.iloc[0]['value'] == 70.0
    
    # 2023 accountability stores the combined rate once. It is not the index.
    combined_2023 = df[
        (df['metric'] == 'climate_safety_combined_indicator_rate_middle')
        & (df['year'] == 2023)
        & (df['student_group'] == 'All Students')
    ]
    assert len(combined_2023) == 1
    assert combined_2023.iloc[0]['value'] == 75.5
    assert df[
        (df['year'] == 2023)
        & (df['metric'].isin(['climate_index_score_middle', 'safety_index_score_middle']))
    ].empty


def test_safe_schools_climate_suppressed_data(setup_test_data):
    """Test handling of suppressed data."""
    raw_dir, processed_dir = setup_test_data
    
    config = {}
    transform(raw_dir, processed_dir, config)
    
    df = pd.read_csv(processed_dir / "safe_schools_climate.csv")
    
    # Check suppressed records from 2024 index file
    suppressed = df[(df['year'] == 2024) & 
                   (df['student_group'] == 'African American')]
    
    assert len(suppressed) == 2  # climate and safety scores
    for _, row in suppressed.iterrows():
        assert row['suppressed'] == 'Y'
        assert pd.isna(row['value'])


def test_safe_schools_climate_year_extraction(setup_test_data):
    """Test year extraction from different sources."""
    raw_dir, processed_dir = setup_test_data
    
    config = {}
    transform(raw_dir, processed_dir, config)
    
    df = pd.read_csv(processed_dir / "safe_schools_climate.csv")
    
    # Check years (note: years are stored as integers)
    years = df['year'].unique()
    assert 2022 in years  # From precautionary measures 2022
    assert 2023 in years  # From accountability profile 2023
    assert 2024 in years  # From KYRC24 files


def test_safe_schools_climate_no_duplicates(setup_test_data):
    """Test that duplicates are properly removed."""
    raw_dir, processed_dir = setup_test_data
    
    config = {}
    transform(raw_dir, processed_dir, config)
    
    df = pd.read_csv(processed_dir / "safe_schools_climate.csv")
    
    # Check for duplicates
    duplicate_check = df.duplicated(
        subset=['district', 'school_id', 'school_name', 'year', 'student_group', 'metric']
    )
    
    assert not duplicate_check.any(), "Found duplicate records in output"


RAW_DIR = Path(__file__).resolve().parents[1] / "data" / "raw" / "safe_schools_climate"
REAL_FILE_NAMES = (
    "KYRC23_ACCT_Index_Scores.csv",
    "KYRC24_ACCT_Index_Scores.csv",
    "KYRC25_ACCT_Index_Scores.csv",
    "KYRC26_ACCT_Index_Scores.csv",
    "KYRC24_SAFE_Precautionary_Measures.csv",
    "KYRC25_SAFE_Precautionary_Measures.csv",
    "KYRC26_SAFE_Precautionary_Measures.csv",
    "accountability_profile_2022.csv",
    "accountability_profile_2023.csv",
    "precautionary_measures_2020.csv",
    "precautionary_measures_2021.csv",
    "precautionary_measures_2022.csv",
    "precautionary_measures_2023.csv",
    "quality_of_school_climate_and_safety_survey_index_scores_2022.csv",
)


def _real_files_present() -> bool:
    return all((RAW_DIR / name).is_file() for name in REAL_FILE_NAMES)


@pytest.mark.skipif(not _real_files_present(), reason="safe_schools_climate raw files are not downloaded")
def test_real_kyrc26_file_matches_published_rows(tmp_path):
    """The downloaded KYRC26 file keeps the published state, district, and school cells."""
    processed_dir = tmp_path / "processed"
    processed_dir.mkdir()
    transform(RAW_DIR.parent, processed_dir, {})
    frame = pd.read_csv(
        processed_dir / "safe_schools_climate.csv",
        dtype={"school_id": "string", "year": "string"},
    )
    # Registered files wrote 400,581 rows against the 27 Nov 2026
    # KYRC26 precautionary object (198,110 bytes). The 12 Dec 2026
    # object is 198,254 bytes, md5 3358d6e56f6e107fc87caa27e0b77e27,
    # and the same pipeline writes two more rows. The 2021-22 index
    # still adds 95,148 KPI rows.
    assert len(frame) == 495731
    assert not frame.duplicated(["year", "school_id", "student_group", "metric"]).any()

    index_2023 = frame[
        (frame["year"] == "2023")
        & (frame["school_id"] == "999000")
        & (frame["student_group"] == "All Students")
        & (frame["district"] == "All Districts")
    ]
    kyrc23_state = {
        "climate_index_score_elementary": 79.5,
        "safety_index_score_elementary": 74.0,
        "climate_index_score_middle": 68.8,
        "safety_index_score_middle": 62.3,
        "climate_index_score_high": 64.3,
        "safety_index_score_high": 59.1,
    }
    for metric, value in kyrc23_state.items():
        row = index_2023[index_2023["metric"] == metric]
        assert len(row) == 1
        assert row.iloc[0]["value"] == value
        assert row.iloc[0]["suppressed"] == "N"

    indicator_2022 = frame[
        (frame["year"] == "2022")
        & (frame["school_id"] == "999000")
        & (frame["student_group"] == "All Students")
    ]
    assert indicator_2022.loc[
        indicator_2022["metric"] == "climate_safety_indicator_rate_elementary", "value"
    ].iloc[0] == 76.6
    assert indicator_2022.loc[
        indicator_2022["metric"] == "climate_safety_indicator_rate_high", "value"
    ].iloc[0] == 61.4
    assert indicator_2022.loc[
        indicator_2022["metric"] == "climate_safety_indicator_rate_middle", "value"
    ].iloc[0] == 65.9
    # The 2022 accountability profile still owns the indicator rate.
    # The published index file adds climate_index_score_* on the same
    # school code. State All Students elementary / middle / high climate
    # is 79.4 / 69.2 / 64.1.
    index_2022 = {
        "climate_index_score_elementary": 79.4,
        "safety_index_score_elementary": 73.8,
        "climate_index_score_middle": 69.2,
        "safety_index_score_middle": 62.6,
        "climate_index_score_high": 64.1,
        "safety_index_score_high": 58.6,
    }
    for metric, value in index_2022.items():
        rows = indicator_2022[indicator_2022["metric"] == metric]
        assert len(rows) == 1
        assert rows.iloc[0]["value"] == value
        assert rows.iloc[0]["suppressed"] == "N"
        assert rows.iloc[0]["district"] == "All Districts"
        assert rows.iloc[0]["source_file"] == (
            "quality_of_school_climate_and_safety_survey_index_scores_2022.csv"
        )
    combined_state = frame[
        (frame["year"] == "2023")
        & (frame["school_id"] == "999000")
        & (frame["metric"] == "climate_safety_combined_indicator_rate_elementary")
    ]
    assert combined_state.iloc[0]["value"] == 77.0
    breathitt = frame[
        (frame["year"] == "2023")
        & (frame["school_id"] == "061000")
        & (frame["metric"] == "climate_safety_combined_indicator_rate_elementary")
    ]
    assert breathitt.iloc[0]["value"] == 82.2

    state = frame[
        (frame["year"] == "2026")
        & (frame["school_id"] == "999000")
        & (frame["student_group"] == "All Students")
        & (frame["district"] == "All Districts")
    ]
    expected = {
        "climate_index_score_elementary": 80.0,
        "safety_index_score_elementary": 74.8,
        "climate_index_score_middle": 71.3,
        "safety_index_score_middle": 65.5,
        "climate_index_score_high": 68.6,
        "safety_index_score_high": 64.0,
    }
    for metric, value in expected.items():
        row = state[state["metric"] == metric]
        assert len(row) == 1
        assert row.iloc[0]["value"] == value
        assert row.iloc[0]["suppressed"] == "N"
        assert row.iloc[0]["school_name"] == "---District Total---"

    fayette = frame[
        (frame["year"] == "2026")
        & (frame["school_id"] == "165000")
        & (frame["student_group"] == "All Students")
        & (frame["metric"] == "climate_index_score_elementary")
    ]
    assert fayette.iloc[0]["value"] == 79.3
    assert fayette.iloc[0]["district"] == "Fayette County"

    bryan = frame[
        (frame["year"] == "2026")
        & (frame["school_id"] == "165170")
        & (frame["metric"] == "climate_index_score_high")
    ]
    published = bryan[bryan["student_group"] == "All Students"].iloc[0]
    starred = bryan[bryan["student_group"] == "American Indian or Alaska Native"].iloc[0]
    assert published["value"] == 67.8
    assert published["suppressed"] == "N"
    assert pd.isna(starred["value"])
    assert starred["suppressed"] == "Y"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])