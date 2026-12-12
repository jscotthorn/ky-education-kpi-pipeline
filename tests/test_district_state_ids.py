"""Shared district and state identifier step. Issue #61.

Real rows below are copied verbatim from the committed KDE fixtures.
Each fixture is under 50 KB. The URL is the file the pipeline registers.

- ``tests/fixtures/safe_schools_discipline/historical_2023_state.csv``
  line 2, state All Students. Historical host
  ``safe_schools_discipline_2023.csv``:
  https://www.education.ky.gov/Open-House/data/HistoricalDatasets/safe_schools_discipline_2023.csv
  School code ``999``, district ``State``.

- ``tests/fixtures/safe_schools_discipline/kyrc23_legal_sanctions.csv``
  lines 2-4, state, Adair County district, Adair County High.
  datasets ``KYRC23_SAFE_Legal_Sanctions.csv``:
  https://kdeschoolreportcard.blob.core.windows.net/datasets/KYRC23_SAFE_Legal_Sanctions.csv
  State is already ``999000`` / ``All Districts``. Adair district is
  ``001000``. The school is ``001010``.

- ``tests/fixtures/cte_participation/cte_by_student_group_2023.csv``
  lines 2-4, state, Fayette district, Lafayette. Historical host
  ``cte_by_student_group_2023.csv``:
  https://www.education.ky.gov/Open-House/data/HistoricalDatasets/cte_by_student_group_2023.csv
  Codes ``999``, ``165``, ``165060``.

- ``tests/fixtures/cte_participation/KYRC23_CTE_Participation.csv``
  lines 2-4, the same three organizations. datasets:
  https://kdeschoolreportcard.blob.core.windows.net/datasets/KYRC23_CTE_Participation.csv
  Codes ``999000``, ``165000``, ``165060``.

- ``tests/fixtures/spending_per_student/district_state/KYRC25_FT_Total_Spending_per_Student_All_Fund_Sources.csv``
  lines 2-3, state and Fayette. datasets:
  https://kdeschoolreportcard.blob.core.windows.net/datasets/KYRC25_FT_Total_Spending_per_Student_All_Fund_Sources.csv
  The file prints ``999000`` and ``165000``. This module rewrites those
  to ``999`` and ``165`` before the shared step widens them again.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import pandas as pd
import pytest

from etl.constants import KPI_COLUMNS
from etl.cte_participation import transform as cte_transform
from etl.identifiers import (
    CANONICAL_STATE_DISTRICT,
    canonical_aggregate_code,
    normalize_aligned_kpi_row,
    normalize_kpi_frame,
)
from etl.safe_schools_discipline import (
    DISCIPLINE_STUDENTS_UNDUPLICATED,
    LEGAL_STUDENTS_UNDUPLICATED,
    transform as discipline_transform,
)
from etl.spending_per_student import transform as spending_transform
from etl_runner import DuplicateKpiKeyError, combine_kpi_files

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures"
KEY = ["district", "school_id", "school_name", "year", "student_group", "metric"]


def _read(path: Path) -> pd.DataFrame:
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def _one(frame: pd.DataFrame, school_id: str, metric: str) -> pd.Series:
    rows = frame[(frame["school_id"] == school_id) & (frame["metric"] == metric)]
    assert len(rows) == 1, (school_id, metric, len(rows))
    return rows.iloc[0]


def _num(value: str) -> float:
    return float(value)


def test_short_district_and_state_codes_widen_and_schools_do_not():
    """1-3 digit district and state codes become xxx000. Schools do not."""
    assert canonical_aggregate_code("165") == "165000"
    assert canonical_aggregate_code("1") == "001000"
    assert canonical_aggregate_code("001") == "001000"
    assert canonical_aggregate_code("999") == "999000"
    assert canonical_aggregate_code("777") == "777000"
    assert canonical_aggregate_code("165.0") == "165000"
    assert canonical_aggregate_code("165000") == "165000"
    assert canonical_aggregate_code("165170") == "165170"
    # A float-rendered state school id keeps its digits and drops only ``.0``.
    assert canonical_aggregate_code("1001010.0") == "1001010"
    assert canonical_aggregate_code("34165005.0") == "34165005"
    assert canonical_aggregate_code("001010") == "001010"
    assert canonical_aggregate_code("034165170") == "034165170"
    assert canonical_aggregate_code("034165105") == "034165105"
    # Co-op totals and the placeholder zero are not district codes.
    assert canonical_aggregate_code("901") == "901"
    assert canonical_aggregate_code("909") == "909"
    assert canonical_aggregate_code("000") == "000"
    assert canonical_aggregate_code("A1") == "A1"
    assert canonical_aggregate_code(None) is None


def test_normalizer_changes_only_identifier_columns_and_drops_nothing():
    """Values, flags, and row count stay. A second pass is a no-op."""
    frame = pd.DataFrame(
        {
            "district": ["Fayette County", "State", "All Districts", "Fayette County"],
            "school_id": ["165", "999", "999000", "165170"],
            "school_code": ["165", "999", "999000", "165170"],
            "school_name": [
                "---District Total---",
                "---State Total---",
                "---District Total---",
                "Lafayette High School",
            ],
            "year": ["2023", "2023", "2023", "2023"],
            "student_group": ["All Students"] * 4,
            "metric": ["graduation_rate_4_year"] * 4,
            "value": [90.2, 91.4, 91.4, 93.8],
            "suppressed": ["N", "N", "N", "N"],
            "district_number": ["165", "999", "999", "165"],
            "state_school_id": ["", "", "", "034165060"],
        }
    )
    out = normalize_kpi_frame(frame)
    assert len(out) == len(frame)
    assert list(out["value"]) == [90.2, 91.4, 91.4, 93.8]
    assert list(out["suppressed"]) == ["N", "N", "N", "N"]
    assert list(out["district_number"]) == ["165", "999", "999", "165"]
    assert list(out["school_name"]) == list(frame["school_name"])
    assert list(out["state_school_id"]) == list(frame["state_school_id"])
    assert list(out["school_id"]) == ["165000", "999000", "999000", "165170"]
    assert list(out["school_code"]) == ["165000", "999000", "999000", "165170"]
    assert list(out["district"]) == [
        "Fayette County",
        CANONICAL_STATE_DISTRICT,
        CANONICAL_STATE_DISTRICT,
        "Fayette County",
    ]
    again = normalize_kpi_frame(out)
    assert again.equals(out)


def test_combine_reports_a_collapsed_duplicate_and_does_not_drop_it(tmp_path: Path):
    """165 and 165000 of one metric are one key after the shared step.

    The normalizer keeps both rows. Combine raises instead of dropping one.
    A different metric on the same widened id is not a duplicate.
    """
    base = {column: "" for column in KPI_COLUMNS}
    base.update(
        {
            "district": "Fayette County",
            "school_name": "---District Total---",
            "year": "2023",
            "student_group": "All Students",
            "metric": "student_teacher_ratio",
            "value": "13",
            "suppressed": "N",
            "district_number": "165",
        }
    )
    short = dict(base)
    short["school_id"] = "165"
    short["school_code"] = "165"
    wide = dict(base)
    wide["school_id"] = "165000"
    wide["school_code"] = "165000"
    other = dict(wide)
    other["metric"] = "student_teacher_ratio_other"
    other["value"] = "14"

    kept = normalize_kpi_frame(pd.DataFrame([short, wide]))
    assert len(kept) == 2
    assert set(kept["school_id"]) == {"165000"}
    assert list(kept["value"]) == ["13", "13"]

    proc = tmp_path / "processed"
    proc.mkdir()
    pd.DataFrame([short])[KPI_COLUMNS].to_csv(proc / "short.csv", index=False)
    pd.DataFrame([wide])[KPI_COLUMNS].to_csv(proc / "wide.csv", index=False)
    master = tmp_path / "kpi" / "kpi_master.csv"
    master.parent.mkdir()
    with pytest.raises(DuplicateKpiKeyError, match="165000"):
        combine_kpi_files(proc, master)
    assert not master.exists()

    proc_ok = tmp_path / "ok"
    proc_ok.mkdir()
    pd.DataFrame([short, other])[KPI_COLUMNS].to_csv(proc_ok / "both.csv", index=False)
    master_ok = tmp_path / "kpi_ok" / "kpi_master.csv"
    master_ok.parent.mkdir()
    combine_kpi_files(proc_ok, master_ok)
    stored = _read(master_ok)
    assert len(stored) == 2
    assert set(stored["school_id"]) == {"165000"}
    assert set(stored["value"]) == {"13", "14"}
    assert not stored.duplicated(KEY).any()


def test_aligned_row_matches_the_frame_rule():
    """The combine writer and the module writer use one rule."""
    row = [""] * len(KPI_COLUMNS)
    index = {name: position for position, name in enumerate(KPI_COLUMNS)}
    row[index["district"]] = "---State---"
    row[index["school_id"]] = "999"
    row[index["school_code"]] = "999"
    row[index["school_name"]] = "---State---"
    row[index["value"]] = "38.184805"
    row[index["suppressed"]] = "N"
    row[index["district_number"]] = "999"
    row[index["year"]] = "2026"
    row[index["metric"]] = "school_latitude"
    row[index["student_group"]] = "All Students"
    got = normalize_aligned_kpi_row(row, list(KPI_COLUMNS))
    assert got[index["school_id"]] == "999000"
    assert got[index["school_code"]] == "999000"
    assert got[index["district"]] == CANONICAL_STATE_DISTRICT
    assert got[index["school_name"]] == "---State---"
    assert got[index["value"]] == "38.184805"
    assert got[index["district_number"]] == "999"
    assert normalize_aligned_kpi_row(got, list(KPI_COLUMNS)) == got


def test_real_2023_discipline_rows_share_one_state_id(tmp_path: Path):
    """2023 discipline was 999/State. 2023 legal was already 999000.

    After the shared step both state rows are 999000 / All Districts.
    The school name still separates them. The published counts stay.
    """
    raw = tmp_path / "raw" / "safe_schools_discipline"
    raw.mkdir(parents=True)
    shutil.copy(
        FIXTURES / "safe_schools_discipline" / "historical_2023_state.csv",
        raw / "safe_schools_discipline_2023.csv",
    )
    shutil.copy(
        FIXTURES / "safe_schools_discipline" / "kyrc23_legal_sanctions.csv",
        raw / "KYRC23_SAFE_Legal_Sanctions.csv",
    )
    proc = tmp_path / "processed"
    proc.mkdir()
    discipline_transform(tmp_path / "raw", proc, {})
    frame = _read(proc / "safe_schools_discipline.csv")
    assert not frame.duplicated(KEY).any()

    discipline = _one(frame, "999000", DISCIPLINE_STUDENTS_UNDUPLICATED)
    assert _num(discipline["value"]) == 88141
    assert discipline["suppressed"] == "N"
    assert discipline["district"] == CANONICAL_STATE_DISTRICT
    assert discipline["school_name"] == "---State Total---"
    assert discipline["district_number"] == "999"
    suspensions = _one(frame, "999000", "out_of_school_suspension_count")
    assert _num(suspensions["value"]) == 40768
    assert suspensions["school_name"] == "---State Total---"

    legal = _one(frame, "999000", LEGAL_STUDENTS_UNDUPLICATED)
    assert _num(legal["value"]) == 4609
    assert legal["district"] == CANONICAL_STATE_DISTRICT
    assert legal["school_name"] == "---District Total---"
    assert frame[frame["school_id"] == "999"].empty

    school = _one(frame, "001010", LEGAL_STUDENTS_UNDUPLICATED)
    assert _num(school["value"]) == 31
    assert school["school_name"] == "Adair County High School"
    assert school["district"] == "Adair County"
    district = _one(frame, "001000", LEGAL_STUDENTS_UNDUPLICATED)
    assert _num(district["value"]) == 33
    assert district["co_op_code"] == "902"


def test_real_2023_cte_counts_and_rates_keep_their_values(tmp_path: Path):
    """Counts were 3-digit. Rates were already 6-digit. Metrics differ."""
    raw = tmp_path / "raw" / "cte_participation"
    raw.mkdir(parents=True)
    shutil.copy(
        FIXTURES / "cte_participation" / "cte_by_student_group_2023.csv",
        raw / "cte_by_student_group_2023.csv",
    )
    shutil.copy(
        FIXTURES / "cte_participation" / "KYRC23_CTE_Participation.csv",
        raw / "KYRC23_CTE_Participation.csv",
    )
    proc = tmp_path / "processed"
    proc.mkdir()
    cte_transform(tmp_path / "raw", proc, {})
    frame = _read(proc / "cte_participation.csv")
    assert not frame.duplicated(KEY).any()
    assert frame[frame["school_id"].isin(["165", "999"])].empty

    state_count = _one(frame, "999000", "cte_participant_count")
    assert _num(state_count["value"]) == 123372
    assert state_count["district"] == CANONICAL_STATE_DISTRICT
    assert state_count["school_name"] == "---State Total---"
    assert state_count["suppressed"] == "N"
    state_rate = _one(frame, "999000", "cte_participation_rate")
    assert _num(state_rate["value"]) == pytest.approx(59.1)
    assert state_rate["district"] == CANONICAL_STATE_DISTRICT
    assert state_rate["school_name"] == "---District Total---"

    fayette_count = _one(frame, "165000", "cte_participant_count")
    assert _num(fayette_count["value"]) == 7569
    assert fayette_count["district"] == "Fayette County"
    assert fayette_count["district_number"] == "165"
    assert fayette_count["co_op_code"] == "901"
    fayette_rate = _one(frame, "165000", "cte_participation_rate")
    assert _num(fayette_rate["value"]) == pytest.approx(55.7)
    assert fayette_rate["school_name"] == "---District Total---"

    lafayette_count = _one(frame, "165060", "cte_participant_count")
    assert _num(lafayette_count["value"]) == 1300
    assert lafayette_count["school_name"] == "Lafayette High School"
    lafayette_rate = _one(frame, "165060", "cte_participation_rate")
    assert _num(lafayette_rate["value"]) == pytest.approx(50.2)


def test_real_2025_spending_totals_are_widened_without_changing_amounts(tmp_path: Path):
    """The level file prints 6 digits. The module narrows them, then the shared step widens them."""
    raw = tmp_path / "raw" / "spending_per_student"
    raw.mkdir(parents=True)
    shutil.copy(
        FIXTURES
        / "spending_per_student"
        / "district_state"
        / "KYRC25_FT_Total_Spending_per_Student_All_Fund_Sources.csv",
        raw / "KYRC25_FT_Total_Spending_per_Student_All_Fund_Sources.csv",
    )
    proc = tmp_path / "processed"
    proc.mkdir()
    spending_transform(tmp_path / "raw", proc, {})
    frame = _read(proc / "spending_per_student.csv")
    assert not frame.duplicated(KEY).any()
    state = _one(frame, "999000", "total_spending_per_student_all_funds")
    assert _num(state["value"]) == 19973
    assert state["suppressed"] == "N"
    assert state["district"] == CANONICAL_STATE_DISTRICT
    assert state["school_name"] == "---State Total---"
    assert state["district_number"] == "999"
    fayette = _one(frame, "165000", "total_spending_per_student_all_funds")
    assert _num(fayette["value"]) == 22974
    assert fayette["district"] == "Fayette County"
    assert fayette["school_name"] == "---District Total---"
    assert fayette["co_op_code"] == "901"
    assert frame[frame["school_id"].isin(["165", "999"])].empty
