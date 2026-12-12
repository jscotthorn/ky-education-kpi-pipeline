"""SAFE_SCHOOLS_18-19.xlsx: behavior events and discipline from one workbook.

The fixture rows are copied verbatim from the DATA sheet. Excel row numbers
are in the fixture header. The file is
https://www.education.ky.gov/Open-House/data/HistoricalDatasets/SAFE_SCHOOLS_18-19.xlsx
"""

from pathlib import Path

import pandas as pd

from etl.demographic_mapper import DemographicMapper
from etl.safe_schools_2018_19 import (
    NEW_EVENT_SUFFIXES,
    discipline_from_workbook,
    events_from_workbook,
)
from etl.safe_schools_discipline import (
    DISCIPLINE_STUDENTS_UNDUPLICATED,
    LEGAL_STUDENTS_UNDUPLICATED,
    transform as discipline_transform,
)
from etl.safe_schools_events import transform as events_transform

ROOT = Path(__file__).parent.parent
FIXTURE = ROOT / "tests" / "fixtures" / "safe_schools_2018_19" / "SAFE_SCHOOLS_18-19_rows.csv"
LONG_KEY = ["district", "school_id", "school_name", "year", "student_group", "metric"]


def _load_fixture() -> pd.DataFrame:
    return pd.read_csv(FIXTURE, dtype=str, comment="#")


def _one(frame: pd.DataFrame, **filters: str) -> pd.Series:
    # These frames come from events_from_workbook, before the shared id step.
    matched = frame
    for column, expected in filters.items():
        matched = matched[matched[column].astype(str) == expected]
    assert len(matched) == 1, (filters, len(matched))
    return matched.iloc[0]


def _value(cell: pd.Series) -> float:
    return float(cell["value"])


def test_shared_demographic_map_is_unchanged():
    """This workbook has no DEMO codes. CSG and ACD stay on the shared map."""
    text = (ROOT / "config" / "demographic_mappings.yaml").read_text()
    assert '"CSG": "Students with Disabilities (IEP)"' in text
    assert '- "ACD"' in text
    mapper = DemographicMapper()
    assert mapper.map_demographic("CSG", "2019", "SAFE_SCHOOLS_18-19.xlsx") == (
        "Students with Disabilities (IEP)"
    )
    assert mapper.map_demographic("ACD", "2019", "SAFE_SCHOOLS_18-19.xlsx") is None
    # The coversheet label is not a global alias. The module rewrites it locally.
    assert mapper.map_demographic(
        "Native American/Alaska Native", "2019", "SAFE_SCHOOLS_18-19.xlsx"
    ) == "Native American/Alaska Native"


def test_real_rows_state_district_school_and_cell_rules():
    """State 91,033 / 299,987, Fayette, Bryan Station, Adair, stars, 0, 1, and 2."""
    frame = _load_fixture()
    events = events_from_workbook(frame)
    discipline = discipline_from_workbook(frame)
    assert not events.duplicated(LONG_KEY).any()
    assert not discipline.duplicated(LONG_KEY).any()
    assert (events["school_id"] == "999000").sum() == 0
    assert (discipline["school_id"] == "999000").sum() == 0

    students = _one(
        events,
        school_id="999",
        student_group="All Students",
        metric="safe_students_affected_total",
    )
    counts = _one(
        events,
        school_id="999",
        student_group="All Students - Total Events",
        metric="safe_event_count_total",
    )
    assert _value(students) == 91033
    assert _value(counts) == 299987
    assert students["district"] == "State"
    assert students["school_name"] == "---State Total---"
    assert students["suppressed"] == "N"
    assert str(students["year"]) == "2019"

    # The context Total repeats the type Total. It is not a second total row.
    assert (
        (events["school_id"] == "999")
        & (events["metric"] == "safe_students_affected_total")
        & (events["student_group"] == "All Students")
    ).sum() == 1

    kindergarten = _one(
        events,
        school_id="999",
        student_group="All Students",
        metric="safe_students_affected_kindergarten",
    )
    assert _value(kindergarten) == 1538
    preschool = _one(
        events,
        school_id="999",
        student_group="All Students - Total Events",
        metric="safe_event_count_preschool",
    )
    assert _value(preschool) == 333
    grade_14 = _one(
        events,
        school_id="999",
        student_group="All Students",
        metric="safe_students_affected_grade_14",
    )
    assert _value(grade_14) == 30
    office = _one(
        events,
        school_id="999",
        student_group="All Students",
        metric="safe_students_affected_office",
    )
    assert _value(office) == 1243
    athletic = _one(
        events,
        school_id="999",
        student_group="All Students",
        metric="safe_students_affected_athletic_field",
    )
    assert _value(athletic) == 282
    asian_field = _one(
        events,
        school_id="999",
        student_group="Asian",
        metric="safe_event_count_athletic_field_by_demo",
    )
    assert _value(asian_field) == 1
    assert asian_field["suppressed"] == "N"
    alaskan_field = _one(
        events,
        school_id="999",
        student_group="American Indian or Alaska Native",
        metric="safe_event_count_athletic_field_by_demo",
    )
    assert _value(alaskan_field) == 0
    hawaiian = _one(
        events,
        school_id="999",
        student_group="Native Hawaiian or Pacific Islander",
        metric="safe_event_count_total_by_demo",
    )
    assert _value(hawaiian) == 297
    free_meal = _one(
        events,
        school_id="999",
        student_group="All Students",
        metric="safe_students_affected_free_meal_status",
    )
    assert _value(free_meal) == 65943
    assert not events["metric"].str.startswith("safe_incident_rate_").any()

    fayette = _one(
        events,
        school_id="165000",
        student_group="All Students",
        metric="safe_students_affected_total",
    )
    assert fayette["district"] == "Fayette County"
    assert fayette["school_name"] == "---District Total---"
    assert _value(fayette) == 6035
    assert _value(
        _one(
            events,
            school_id="165000",
            student_group="All Students - Total Events",
            metric="safe_event_count_total",
        )
    ) == 21285

    bryan = _one(
        events,
        school_id="034165170",
        student_group="All Students",
        metric="safe_students_affected_total",
    )
    assert bryan["school_name"] == "Bryan Station High School"
    assert _value(bryan) == 597
    adair_district = _one(
        events,
        school_id="001000",
        student_group="All Students",
        metric="safe_students_affected_total",
    )
    assert adair_district["district"] == "Adair County"
    assert adair_district["school_name"] == "---District Total---"
    assert _value(adair_district) == 483

    weapons = _one(
        events,
        school_id="001001010",
        student_group="All Students",
        metric="safe_students_affected_weapons",
    )
    assert _value(weapons) == 1
    assert weapons["suppressed"] == "N"
    alcohol_students = _one(
        events,
        school_id="001001016",
        student_group="All Students",
        metric="safe_students_affected_alcohol",
    )
    assert _value(alcohol_students) == 0
    assert alcohol_students["suppressed"] == "N"
    alcohol_black = _one(
        events,
        school_id="001001016",
        student_group="African American",
        metric="safe_event_count_alcohol_by_demo",
    )
    assert pd.isna(alcohol_black["value"])
    assert alcohol_black["suppressed"] == "Y"

    oss = _one(
        discipline,
        school_id="999",
        student_group="All Students",
        metric="out_of_school_suspension_count",
    )
    assert _value(oss) == 34345
    female = _one(
        discipline,
        school_id="999",
        student_group="Female",
        metric="out_of_school_suspension_count",
    )
    assert _value(female) == 18048
    assert _value(
        _one(
            discipline,
            school_id="999",
            student_group="All Students",
            metric=DISCIPLINE_STUDENTS_UNDUPLICATED,
        )
    ) == 86856
    assert _value(
        _one(
            discipline,
            school_id="999",
            student_group="All Students",
            metric="in_school_removal_count",
        )
    ) == 72865
    assert _value(
        _one(
            discipline,
            school_id="999",
            student_group="All Students",
            metric="arrest_count",
        )
    ) == 372
    assert _value(
        _one(
            discipline,
            school_id="999",
            student_group="Asian",
            metric="arrest_count",
        )
    ) == 1
    civil = _one(
        discipline,
        school_id="999",
        student_group="All Students",
        metric="civil_proceedings_count",
    )
    assert _value(civil) == 5
    civil_black = _one(
        discipline,
        school_id="999",
        student_group="African American",
        metric="civil_proceedings_count",
    )
    assert _value(civil_black) == 0
    assert civil_black["suppressed"] == "N"
    assert _value(
        _one(
            discipline,
            school_id="999",
            student_group="All Students",
            metric=LEGAL_STUDENTS_UNDUPLICATED,
        )
    ) == 3169
    # Total Events is not a discipline group. A subgroup Total is not stored.
    assert "All Students - Total Events" not in set(discipline["student_group"])
    subgroup_total = discipline[
        (discipline["student_group"] == "White (non-Hispanic)")
        & (discipline["metric"] == DISCIPLINE_STUDENTS_UNDUPLICATED)
    ]
    assert subgroup_total.empty

    adair_female = _one(
        discipline,
        school_id="001016",
        student_group="Female",
        metric="out_of_school_suspension_count",
    )
    assert _value(adair_female) == 2
    assert adair_female["suppressed"] == "N"
    adair_black = _one(
        discipline,
        school_id="001016",
        student_group="African American",
        metric="out_of_school_suspension_count",
    )
    assert pd.isna(adair_black["value"])
    assert adair_black["suppressed"] == "Y"
    bryan_oss = _one(
        discipline,
        school_id="165170",
        student_group="All Students",
        metric="out_of_school_suspension_count",
    )
    assert _value(bryan_oss) == 248
    assert bryan_oss["district"] == "Fayette County"


def test_identical_state_copy_is_dropped_and_a_differing_copy_is_kept():
    """SCH_CD 999000 is dropped only when every measure cell matches 999."""
    frame = _load_fixture()
    events = events_from_workbook(frame)
    assert (events["school_code"] == "999000").sum() == 0

    changed = frame.copy()
    mask = (
        (changed["SCH_CD"] == "999000")
        & (changed["TABLE"] == "Behavior Events")
        & (changed["CATEGORY"] == "Total")
    )
    assert mask.sum() == 1
    changed.loc[mask, "WHITE_CNT"] = "1"
    kept = events_from_workbook(changed)
    labeled = _one(
        kept,
        school_id="999",
        student_group="White (non-Hispanic)",
        metric="safe_event_count_total_by_demo",
    )
    unlabeled = _one(
        kept,
        school_id="999000",
        student_group="White (non-Hispanic)",
        metric="safe_event_count_total_by_demo",
    )
    assert _value(labeled) == 158451
    assert _value(unlabeled) == 1
    assert pd.isna(unlabeled["district"])
    assert pd.isna(unlabeled["school_name"])
    assert not kept.duplicated(LONG_KEY).any()


def test_location_context_and_ses_totals_are_not_stored():
    """Those Total rows repeat the type Total and are not a second safe_*_total."""
    frame = _load_fixture()
    assert (
        (frame["TABLE"] == "Behavior Events by Context") & (frame["CATEGORY"] == "Total")
    ).any()
    before = events_from_workbook(frame)
    base = frame.loc[
        (frame["SCH_CD"] == "999")
        & (frame["TABLE"] == "Behavior Events")
        & (frame["CATEGORY"] == "Total")
    ].iloc[0]
    extras = []
    for table in (
        "Behavior Events by Location",
        "Behavior Events by Socio-Economic Status",
    ):
        row = base.copy()
        row["TABLE"] = table
        row["CATEGORY"] = "Total"
        extras.append(row)
    after = events_from_workbook(pd.concat([frame, pd.DataFrame(extras)], ignore_index=True))
    assert len(after) == len(before)
    assert set(after["metric"]) == set(before["metric"])
    state_totals = after[
        (after["school_id"] == "999")
        & (after["metric"] == "safe_students_affected_total")
        & (after["student_group"] == "All Students")
    ]
    assert len(state_totals) == 1
    assert float(state_totals.iloc[0]["value"]) == 91033


def test_star_versus_number_keeps_the_unlabeled_state_copy():
    """A 999000 cell that is * where 999 is a number is not an identical copy."""
    frame = _load_fixture()
    mask = (
        (frame["SCH_CD"] == "999000")
        & (frame["TABLE"] == "Behavior Events")
        & (frame["CATEGORY"] == "Alcohol")
    )
    assert int(mask.sum()) == 1
    frame.loc[mask, "WHITE_CNT"] = "*"
    events = events_from_workbook(frame)
    labeled = _one(
        events,
        school_id="999",
        student_group="White (non-Hispanic)",
        metric="safe_event_count_alcohol_by_demo",
    )
    unlabeled = _one(
        events,
        school_id="999000",
        student_group="White (non-Hispanic)",
        metric="safe_event_count_alcohol_by_demo",
    )
    assert _value(labeled) == 610
    assert labeled["suppressed"] == "N"
    assert pd.isna(unlabeled["value"])
    assert unlabeled["suppressed"] == "Y"
    assert not events.duplicated(LONG_KEY).any()


def test_a_blank_measure_cell_is_omitted():
    """The workbook has no blank totals. A blank cell is still not a row."""
    frame = _load_fixture()
    mask = (
        (frame["SCH_CD"] == "001010")
        & (frame["CATEGORY"] == "Weapons")
    )
    assert mask.sum() == 1
    frame.loc[mask, "TOTAL_STUDENTS"] = ""
    events = events_from_workbook(frame)
    students = events[
        (events["school_id"] == "001001010")
        & (events["metric"] == "safe_students_affected_weapons")
        & (events["student_group"] == "All Students")
    ]
    assert students.empty
    counts = _one(
        events,
        school_id="001001010",
        student_group="All Students - Total Events",
        metric="safe_event_count_weapons",
    )
    assert _value(counts) == 1


def test_transform_keeps_2026_anchor_and_skips_new_suffix_rates(tmp_path: Path):
    """2019 loads beside the existing files. Office and free-meal have no rate."""
    raw = tmp_path / "raw" / "safe_schools"
    raw.mkdir(parents=True)
    fixture_dir = ROOT / "tests" / "fixtures" / "safe_schools_events"
    for path in fixture_dir.glob("*.csv"):
        (raw / path.name).write_bytes(path.read_bytes())
    workbook = _load_fixture()
    workbook.to_excel(raw / "SAFE_SCHOOLS_18-19.xlsx", sheet_name="DATA", index=False)

    output_path = events_transform(str(tmp_path / "raw"), str(tmp_path / "processed"), {})
    output = pd.read_csv(output_path, dtype={"year": "string", "school_id": "string"})
    assert not output.duplicated(["year", "school_id", "student_group", "metric"]).any()
    assert not output.duplicated(LONG_KEY).any()

    state_2026 = _one(
        output,
        year="2026",
        school_id="999000",
        student_group="All Students",
        metric="safe_students_affected_total",
    )
    assert _value(state_2026) == 86009
    state_2019 = _one(
        output,
        year="2019",
        school_id="999000",
        student_group="All Students",
        metric="safe_students_affected_total",
    )
    assert _value(state_2019) == 91033
    rate = _one(
        output,
        year="2019",
        school_id="999000",
        student_group="All Students",
        metric="safe_incident_rate_total",
    )
    assert _value(rate) == round(299987 / 91033, 3)
    kindergarten_rate = _one(
        output,
        year="2019",
        school_id="999000",
        student_group="All Students",
        metric="safe_incident_rate_kindergarten",
    )
    assert _value(kindergarten_rate) == round(5733 / 1538, 3)
    for suffix in NEW_EVENT_SUFFIXES:
        extra = output[output["metric"] == f"safe_incident_rate_{suffix}"]
        assert extra.empty
    office = _one(
        output,
        year="2019",
        school_id="999000",
        student_group="All Students",
        metric="safe_students_affected_office",
    )
    assert _value(office) == 1243


def test_discipline_process_keeps_the_2020_anchor(tmp_path: Path):
    """The 2020 CSV path is the same path. 2019 is an extra file beside it."""
    raw = tmp_path / "raw" / "safe_schools_discipline"
    raw.mkdir(parents=True)
    (tmp_path / "processed").mkdir()
    source = ROOT / "tests" / "fixtures" / "safe_schools_discipline" / "historical_2020_state.csv"
    (raw / "safe_schools_discipline_2020.csv").write_bytes(source.read_bytes())
    _load_fixture().to_excel(raw / "SAFE_SCHOOLS_18-19.xlsx", sheet_name="DATA", index=False)

    discipline_transform(tmp_path / "raw", tmp_path / "processed", {})
    output = pd.read_csv(
        tmp_path / "processed" / "safe_schools_discipline.csv",
        dtype={"year": "string", "school_id": "string"},
    )
    assert not output.duplicated(LONG_KEY).any()
    oss_2020 = _one(
        output,
        year="2020",
        school_id="999000",
        student_group="All Students",
        metric="out_of_school_suspension_count",
    )
    assert _value(oss_2020) == 28027
    unduplicated_2020 = _one(
        output,
        year="2020",
        school_id="999000",
        student_group="All Students",
        metric=DISCIPLINE_STUDENTS_UNDUPLICATED,
    )
    assert _value(unduplicated_2020) == 91644
    star = _one(
        output,
        year="2020",
        school_id="999000",
        student_group="All Students",
        metric="removal_by_hearing_officer_count",
    )
    assert star["value"] == "" or pd.isna(star["value"])
    assert star["suppressed"] == "Y"
    oss_2019 = _one(
        output,
        year="2019",
        school_id="999000",
        student_group="All Students",
        metric="out_of_school_suspension_count",
    )
    assert _value(oss_2019) == 34345
    adair_black = _one(
        output,
        year="2019",
        school_id="001016",
        student_group="African American",
        metric="out_of_school_suspension_count",
    )
    assert adair_black["value"] == "" or pd.isna(adair_black["value"])
    assert adair_black["suppressed"] == "Y"
    adair_female = _one(
        output,
        year="2019",
        school_id="001016",
        student_group="Female",
        metric="out_of_school_suspension_count",
    )
    assert _value(adair_female) == 2
    assert adair_female["suppressed"] == "N"
