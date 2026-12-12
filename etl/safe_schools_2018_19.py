"""Load ``SAFE_SCHOOLS_18-19.xlsx`` for discipline and for behavior events.

The DATA sheet is one row per entity, table, and category. Race and gender
are wide count columns. There is no ``DEMO`` column and no ``DGROUP``
column, so issue #76's ``CSG`` / ``ACD`` swap does not apply. The shared
map in ``config/demographic_mappings.yaml`` is not edited.

The coversheet calls each race and gender column a count of students.
On every row where those cells are all numbers, Male plus Female equals
``TOTAL_EVENTS``, and the seven race cells equal ``TOTAL_EVENTS``. They
do not equal ``TOTAL_STUDENTS``. Later files store that same split:
``All Students`` is the unduplicated student count, and the other groups
are event counts. This loader stores ``TOTAL_STUDENTS`` as ``All Students``
and the race and gender cells as those event counts.

The state entity is published twice. ``SCH_CD`` ``999`` is district
``State`` and school ``---State Total---``. ``SCH_CD`` ``999000`` has a
blank district and a blank school name. A ``999000`` row is dropped only
when every measure cell matches the ``999`` row for that table and
category. A pair that differs is kept.

``config/demographic_mappings.yaml`` does not contain the coversheet
sentences ``Native American/Alaska Native`` or ``Hawaiian/Pacific
Islander``. Those two columns are labeled with strings the shared map
already knows (``American Indian or Alaska Native`` and ``Hawaiian/PI``)
before the mapper runs. That rewrite is local to this workbook.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Dict, List, Optional, Sequence, Union

import pandas as pd

try:
    from .constants import KPI_COLUMNS
except ImportError:
    from constants import KPI_COLUMNS
try:
    from .demographic_mapper import DemographicMapper
except ImportError:
    from demographic_mapper import DemographicMapper

logger = logging.getLogger(__name__)

WORKBOOK_NAME = "SAFE_SCHOOLS_18-19.xlsx"
STATE_CODE = "999"
UNLABELED_STATE_CODE = "999000"

MEASURE_COLUMNS: Sequence[str] = (
    "WHITE_CNT",
    "BLACK_CNT",
    "HISPANIC_CNT",
    "ASIAN_CNT",
    "ALASKAN_CNT",
    "HAWAIIAN_CNT",
    "TWO_OR_MORE_CNT",
    "MALE_CNT",
    "FEMALE_CNT",
    "TOTAL_STUDENTS",
    "TOTAL_EVENTS",
)

# Coversheet field descriptions, then the label passed to the shared mapper.
# ALASKAN and HAWAIIAN are the two local rewrites. The other labels are
# already in the 2019 year map or are standard names.
COVERSHEET_COUNT_LABEL: Dict[str, str] = {
    "WHITE_CNT": "White",
    "BLACK_CNT": "African American",
    "HISPANIC_CNT": "Hispanic",
    "ASIAN_CNT": "Asian",
    "ALASKAN_CNT": "American Indian or Alaska Native",
    "HAWAIIAN_CNT": "Hawaiian/PI",
    "TWO_OR_MORE_CNT": "Two or More Races",
    "MALE_CNT": "Male",
    "FEMALE_CNT": "Female",
}

GROUP_COLUMNS: Sequence[str] = tuple(COVERSHEET_COUNT_LABEL)

# Categories that later years do not publish. Stored as published.
# No incident rate is calculated for them (record 0054).
NEW_EVENT_SUFFIXES = frozenset({
    "athletic_field",
    "field_trip",
    "off_campus",
    "office",
    "free_meal_status",
    "reduced_meal_status",
    "paid_meal_status",
})

_TYPE_CATEGORY = {
    "Total": "total",
    "Alcohol": "alcohol",
    "Assault, 1st degree": "assault_1st",
    "Drugs": "drugs",
    "Harassment (includes bullying)": "harassment",
    "Other Assault or Violence": "assault_other",
    "State Resolutions not reported above": "other_state",
    "Tobacco": "tobacco",
    "Weapons": "weapons",
}
_LOCATION_CATEGORY = {
    "Classroom": "classroom",
    "Bus": "bus",
    "Hallway/Stairwell": "hallway",
    "Cafeteria": "cafeteria",
    "Restroom": "restroom",
    "Gymnasium": "gymnasium",
    "Playground": "playground",
    "Other": "other_location",
    "Campus Grounds": "campus",
    "Athletic Field": "athletic_field",
    "Field Trip": "field_trip",
    "Off-Campus": "off_campus",
    "Office": "office",
}
_CONTEXT_CATEGORY = {
    "School Sponsored Event; During School Hours": "school_sponsored_during",
    "School Sponsored Event; Not During School Hours": "school_sponsored_after",
    "Non School Sponsored Event; During School Hours": "non_school_sponsored_during",
    "Non School Sponsored Event; Not During School Hours": "non_school_after",
}
_SES_CATEGORY = {
    "Free Meal Status": "free_meal_status",
    "Reduced Meal Status": "reduced_meal_status",
    "Paid Meal Status": "paid_meal_status",
}
_SKIP_TOTAL = {
    "Behavior Events by Location",
    "Behavior Events by Context",
    "Behavior Events by Socio-Economic Status",
}
_DISCIPLINE_CATEGORY = {
    "Corporal Punishment (SSP5)": "corporal_punishment_count",
    "Expelled, not receiving services (SSP2)": "expelled_not_receiving_services_count",
    "Expelled, receiving services (SSP1)": "expelled_receiving_services_count",
    "In-School Removal (INSR)": "in_school_removal_count",
    "Out-of-School suspensions (SSP3)": "out_of_school_suspension_count",
    "Removal by Hearing Officer (IAES2)": "removal_by_hearing_officer_count",
    "Restraint (SSP7)": "restraint_count",
    "Seclusion (SSP8)": "seclusion_count",
    "Unilateral Removal by School Personnel (IAES1)": "unilateral_removal_count",
}
_LEGAL_CATEGORY = {
    "Arrests": "arrest_count",
    "Charges": "charges_count",
    # 2019-20 event details name this column CIVIL DAMAGES. KYRC23+ names
    # the same sanction Civil Proceedings.
    "Civil Damages": "civil_proceedings_count",
    "Court Designated Worker Involvement": "court_designated_worker_count",
    "School Resource Officer Involvement": "school_resource_officer_count",
}
DISCIPLINE_STUDENTS_UNDUPLICATED = (
    "safe_schools_discipline_resolutions_students_unduplicated"
)
LEGAL_STUDENTS_UNDUPLICATED = "safe_schools_legal_sanctions_students_unduplicated"

_LONG_KEY = [
    "district",
    "school_id",
    "school_name",
    "year",
    "student_group",
    "metric",
]


def is_workbook_frame(df: pd.DataFrame) -> bool:
    """True for the 2018-19 DATA sheet, before or after column cleanup."""
    return "TABLE" in df.columns and "CATEGORY" in df.columns


def _text(series: pd.Series) -> pd.Series:
    """Strip text. Empty cells and pandas missing values stay missing."""
    text = series.astype("string").str.strip()
    missing = text.isna() | text.eq("") | text.str.lower().isin(["nan", "<na>", "none"])
    return text.mask(missing)


def _measure_text(df: pd.DataFrame, column: str) -> pd.Series:
    """Original cell text, including a star copied before it became NA."""
    raw_name = f"_raw_{column}"
    if raw_name in df.columns:
        return _text(df[raw_name])
    if column not in df.columns:
        return pd.Series(pd.NA, index=df.index, dtype="string")
    return _text(df[column])


def _classify(text: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Return numeric values and a flag of number, star, blank, or invalid.

    A star is not a blank. A published 0 stays 0. A comma is stripped.
    """
    star = text.isin(["*", "**"]).fillna(False)
    blank = text.isna() | text.eq("")
    stripped = text.str.replace(",", "", regex=False)
    values = pd.to_numeric(stripped.mask(star | blank), errors="coerce")
    invalid = ~(star | blank) & values.isna()
    negative = values.notna() & (values < 0)
    invalid = invalid | negative
    values = values.mask(star | blank | invalid)
    flag = pd.Series("number", index=text.index, dtype="object")
    flag.loc[blank] = "blank"
    flag.loc[star] = "star"
    flag.loc[invalid] = "invalid"
    return values, flag


def resolve_duplicate_state(df: pd.DataFrame) -> pd.DataFrame:
    """Drop unlabeled state rows whose measure cells match ``SCH_CD`` 999.

    A ``999000`` row with no labeled pair, or a pair whose measure cells
    differ, is kept. The kept labeled identity is district ``State``,
    school code ``999``, school name ``---State Total---``.
    """
    if "SCH_CD" not in df.columns:
        return df
    code = _text(df["SCH_CD"])
    unlabeled = code.eq(UNLABELED_STATE_CODE).fillna(False)
    labeled = code.eq(STATE_CODE).fillna(False)
    if not bool(unlabeled.any()):
        return df
    if not bool(labeled.any()):
        logger.warning(
            "SAFE_SCHOOLS_18-19 has SCH_CD %s and no SCH_CD %s copy; keeping both",
            UNLABELED_STATE_CODE,
            STATE_CODE,
        )
        return df

    measures = [column for column in MEASURE_COLUMNS if column in df.columns or f"_raw_{column}" in df.columns]
    pair_cols = ["TABLE", "CATEGORY"]
    left_parts = [df.loc[labeled, pair_cols].reset_index(drop=True)]
    right_parts = [df.loc[unlabeled, pair_cols].reset_index(drop=True)]
    for column in measures:
        left_parts.append(_measure_text(df.loc[labeled], column).reset_index(drop=True).rename(f"{column}_labeled"))
        right_parts.append(
            _measure_text(df.loc[unlabeled], column).reset_index(drop=True).rename(f"{column}_unlabeled")
        )
    left = pd.concat(left_parts, axis=1)
    right = pd.concat(right_parts, axis=1)
    if left.duplicated(pair_cols).any() or right.duplicated(pair_cols).any():
        logger.warning(
            "SAFE_SCHOOLS_18-19 state rows repeat a category inside one school code; keeping both copies"
        )
        return df

    merged = left.merge(right, on=pair_cols, how="outer", indicator=True)
    both = merged["_merge"].eq("both")
    differ = pd.Series(False, index=merged.index)
    for column in measures:
        left_cell = merged[f"{column}_labeled"].astype("string").fillna("<NA>")
        right_cell = merged[f"{column}_unlabeled"].astype("string").fillna("<NA>")
        differ = differ | (both & left_cell.ne(right_cell))
    drop_pairs = merged.loc[both & ~differ, pair_cols]
    kept_differ = int((both & differ).sum())
    only_unlabeled = int(merged["_merge"].eq("right_only").sum())
    logger.info(
        "SAFE_SCHOOLS_18-19 duplicate state: dropping %s SCH_CD %s rows whose "
        "measure cells match SCH_CD %s (district State, school ---State Total---). "
        "Differing pairs kept: %s. Unlabeled rows with no labeled pair kept: %s.",
        len(drop_pairs),
        UNLABELED_STATE_CODE,
        STATE_CODE,
        kept_differ,
        only_unlabeled,
    )
    if kept_differ or only_unlabeled:
        logger.warning(
            "SAFE_SCHOOLS_18-19 kept unlabeled state rows that are not identical copies "
            "(differing pairs %s, unlabeled only %s)",
            kept_differ,
            only_unlabeled,
        )
    if drop_pairs.empty:
        return df
    drop_keys = set(
        drop_pairs["TABLE"].astype(str) + "\t" + drop_pairs["CATEGORY"].astype(str)
    )
    row_key = df["TABLE"].astype(str) + "\t" + df["CATEGORY"].astype(str)
    drop_mask = unlabeled & row_key.isin(drop_keys)
    return df.loc[~drop_mask].copy()


def prepare_workbook(df: pd.DataFrame) -> pd.DataFrame:
    """Drop the identical unlabeled state copy and keep the original cell text.

    ``_raw_*`` columns are read after ``standardize_missing_values`` turns
    a star into NA. The visible measure columns are left unchanged here.
    """
    prepared = resolve_duplicate_state(df)
    for column in MEASURE_COLUMNS:
        if column in prepared.columns:
            prepared[f"_raw_{column}"] = prepared[column].copy()
    return prepared


def _grade_suffix(category: str) -> Optional[str]:
    """Map a grade category onto the later grade metric suffix."""
    if category == "Total":
        return "all_grades"
    if category == "Grade K":
        return "kindergarten"
    if category == "Grade Preschool":
        return "preschool"
    if category.startswith("Grade "):
        token = category.replace("Grade ", "", 1).strip()
        if token.isdigit():
            return f"grade_{int(token)}"
    return None


def _event_suffix(table: str, category: str) -> Optional[str]:
    """Return the event suffix, or None when the cell is not stored.

    Location, context, and socio-economic ``Total`` rows match the type
    ``Total`` and are not stored again under ``safe_*_total``.
    """
    if table == "Behavior Events":
        return _TYPE_CATEGORY.get(category)
    if table == "Behavior Events by Grade Level":
        return _grade_suffix(category)
    if table in _SKIP_TOTAL and category == "Total":
        return None
    if table == "Behavior Events by Location":
        return _LOCATION_CATEGORY.get(category)
    if table == "Behavior Events by Context":
        return _CONTEXT_CATEGORY.get(category)
    if table == "Behavior Events by Socio-Economic Status":
        return _SES_CATEGORY.get(category)
    return None


def _discipline_metric(table: str, category: str) -> Optional[str]:
    """Return the discipline or legal metric, or None for a Total row.

    The Total row's student count is the unduplicated metric, handled
    separately. Its race and gender cells repeat the event sum and are
    not stored.
    """
    if category == "Total":
        return None
    if table == "Discipline-Resolutions":
        return _DISCIPLINE_CATEGORY.get(category)
    if table == "Legal Sanctions":
        return _LEGAL_CATEGORY.get(category)
    return None


def _warn_unknown(table: str, category: str, known: set[tuple[str, str]]) -> None:
    key = (table, category)
    if key in known:
        return
    known.add(key)
    logger.warning(
        "SAFE_SCHOOLS_18-19 category is not mapped and is not stored: table %s, category %s",
        table,
        category,
    )


def _identity(df: pd.DataFrame, id_mode: str) -> pd.DataFrame:
    """Entity columns shared by every cell on the row.

    ``events`` uses the state school id when KDE published one, otherwise
    the school code. ``discipline`` uses the school code. A blank school
    name on a district total (school number 000, not the state) becomes
    ``---District Total---``, the same rule ``BaseETL`` already uses.
    """
    district_number = _text(df["DIST_NUMBER"]) if "DIST_NUMBER" in df.columns else pd.Series(pd.NA, index=df.index, dtype="string")
    district_name = _text(df["DIST_NAME"]) if "DIST_NAME" in df.columns else pd.Series(pd.NA, index=df.index, dtype="string")
    school_number = _text(df["SCH_NUMBER"]) if "SCH_NUMBER" in df.columns else pd.Series(pd.NA, index=df.index, dtype="string")
    school_name = _text(df["SCH_NAME"]) if "SCH_NAME" in df.columns else pd.Series(pd.NA, index=df.index, dtype="string")
    school_code = _text(df["SCH_CD"]) if "SCH_CD" in df.columns else pd.Series(pd.NA, index=df.index, dtype="string")
    state_school_id = _text(df["STATE_SCH_ID"]) if "STATE_SCH_ID" in df.columns else pd.Series(pd.NA, index=df.index, dtype="string")

    school_rows = school_number.notna() & ~school_number.isin(["000", "0"])
    lookup = pd.DataFrame({
        "district_number": district_number,
        "district_name": district_name,
    }).loc[school_rows & district_name.notna()]
    lookup = lookup.drop_duplicates()
    counts = lookup.groupby("district_number")["district_name"].nunique()
    unique_districts = counts[counts.eq(1)].index
    name_map = (
        lookup.loc[lookup["district_number"].isin(unique_districts)]
        .drop_duplicates("district_number")
        .set_index("district_number")["district_name"]
    )
    filled = district_number.map(name_map)
    district = district_name.fillna(filled)

    district_total = (
        school_name.isna()
        & school_number.isin(["000", "0"])
        & district_number.ne(STATE_CODE)
    )
    school_name = school_name.mask(district_total, "---District Total---")

    if id_mode == "events":
        school_id = state_school_id.where(state_school_id.notna(), school_code)
    else:
        school_id = school_code

    year_text = _text(df["SCH_YEAR"]) if "SCH_YEAR" in df.columns else pd.Series(pd.NA, index=df.index, dtype="string")
    year = year_text.where(year_text.str.len() != 8, year_text.str[-4:])

    def _col(name: str) -> pd.Series:
        if name not in df.columns:
            return pd.Series(pd.NA, index=df.index, dtype="string")
        return _text(df[name])

    return pd.DataFrame({
        "district": district,
        "school_id": school_id,
        "school_name": school_name,
        "year": year,
        "county_number": _col("CNTYNO"),
        "county_name": _col("CNTYNAME"),
        "district_number": district_number,
        "school_code": school_code,
        "state_school_id": state_school_id,
        "nces_id": _col("NCESID"),
        "co_op": _col("COOP"),
        "co_op_code": _col("COOP_CODE"),
        "school_type": pd.Series(pd.NA, index=df.index, dtype="string"),
    })


def _stack(
    ids: pd.DataFrame,
    text: pd.Series,
    student_group: Union[str, pd.Series],
    metric: Union[str, pd.Series],
    source_file: str,
    stamped: str,
) -> pd.DataFrame:
    """One KPI row per number or star. A blank or invalid cell is omitted."""
    values, flag = _classify(text)
    invalid = int(flag.eq("invalid").sum())
    if invalid:
        logger.warning("SAFE_SCHOOLS_18-19 skipped %s non-numeric cells", invalid)
    keep = flag.isin(["number", "star"])
    if not bool(keep.any()):
        return pd.DataFrame(columns=KPI_COLUMNS)
    out = ids.loc[keep].copy()
    if isinstance(student_group, str):
        out["student_group"] = student_group
    else:
        out["student_group"] = student_group.loc[keep].to_numpy()
    if isinstance(metric, str):
        out["metric"] = metric
    else:
        out["metric"] = metric.loc[keep].to_numpy()
    out["value"] = values.loc[keep].to_numpy()
    out["suppressed"] = "N"
    starred = flag.loc[keep].eq("star").to_numpy()
    out.loc[starred, "value"] = pd.NA
    out.loc[starred, "suppressed"] = "Y"
    out["source_file"] = source_file
    out["last_updated"] = stamped
    out = out.loc[out["student_group"].notna() & out["metric"].notna()].copy()
    return out.reindex(columns=KPI_COLUMNS)


def _mapped_groups(
    df: pd.DataFrame,
    mapper: DemographicMapper,
    source_file: str,
) -> Dict[str, pd.Series]:
    """Map each race and gender column through the shared mapper.

    The column label is the coversheet name, with the two local rewrites
    applied first. ``CSG`` and ``ACD`` are never passed in.
    """
    groups: Dict[str, pd.Series] = {}
    for column, label in COVERSHEET_COUNT_LABEL.items():
        mapped = mapper.map_demographic(label, "2019", source_file)
        groups[column] = pd.Series(mapped, index=df.index, dtype="object")
    return groups


def _assert_unique(frame: pd.DataFrame) -> None:
    """Raise when the dashboard key repeats inside this workbook's output."""
    if frame.empty:
        return
    duplicate = frame.duplicated(_LONG_KEY, keep=False)
    if not bool(duplicate.any()):
        return
    sample = frame.loc[duplicate, _LONG_KEY].head(5)
    raise ValueError(
        f"SAFE_SCHOOLS_18-19 has {int(duplicate.sum())} duplicate-key rows. "
        f"Sample: {sample.to_dict('records')}"
    )


def _year_typed(frame: pd.DataFrame, as_int: bool) -> pd.DataFrame:
    if frame.empty or "year" not in frame.columns:
        return frame
    if as_int:
        frame["year"] = pd.to_numeric(frame["year"], errors="coerce").astype("int64")
    else:
        frame["year"] = frame["year"].astype("string")
    return frame


def events_from_workbook(
    df: pd.DataFrame,
    source_file: str = WORKBOOK_NAME,
    mapper: Optional[DemographicMapper] = None,
) -> pd.DataFrame:
    """Behavior-event KPI rows. Discipline and legal tables are not included.

    Counts only. The events module adds ``safe_incident_rate_*`` for the
    suffixes later years already calculate, and not for ``NEW_EVENT_SUFFIXES``.
    """
    if mapper is None:
        mapper = DemographicMapper()
    prepared = prepare_workbook(df)
    tables = prepared["TABLE"].astype("string")
    behavior = tables.isin([
        "Behavior Events",
        "Behavior Events by Grade Level",
        "Behavior Events by Location",
        "Behavior Events by Context",
        "Behavior Events by Socio-Economic Status",
    ])
    frame = prepared.loc[behavior].copy()
    if frame.empty:
        return pd.DataFrame(columns=KPI_COLUMNS)

    suffix = [
        _event_suffix(str(table), str(category))
        for table, category in zip(frame["TABLE"].astype(str), frame["CATEGORY"].astype(str))
    ]
    frame = frame.copy()
    frame["_suffix"] = suffix
    unknown: set[tuple[str, str]] = set()
    for table, category, mapped in zip(
        frame["TABLE"].astype(str),
        frame["CATEGORY"].astype(str),
        frame["_suffix"],
    ):
        if mapped is None and not (table in _SKIP_TOTAL and category == "Total"):
            if table == "Behavior Events by Grade Level" and _grade_suffix(category) is None and category != "Total":
                _warn_unknown(table, category, unknown)
            elif table == "Behavior Events" and category not in _TYPE_CATEGORY:
                _warn_unknown(table, category, unknown)
            elif table == "Behavior Events by Location" and category not in _LOCATION_CATEGORY and category != "Total":
                _warn_unknown(table, category, unknown)
            elif table == "Behavior Events by Context" and category not in _CONTEXT_CATEGORY and category != "Total":
                _warn_unknown(table, category, unknown)
            elif table == "Behavior Events by Socio-Economic Status" and category not in _SES_CATEGORY and category != "Total":
                _warn_unknown(table, category, unknown)
    stored = frame.loc[frame["_suffix"].notna()].copy()
    if stored.empty:
        return pd.DataFrame(columns=KPI_COLUMNS)

    ids = _identity(stored, "events")
    stamped = datetime.now().isoformat()
    pieces: List[pd.DataFrame] = [
        _stack(
            ids,
            _measure_text(stored, "TOTAL_STUDENTS"),
            "All Students",
            "safe_students_affected_" + stored["_suffix"].astype(str),
            source_file,
            stamped,
        ),
        _stack(
            ids,
            _measure_text(stored, "TOTAL_EVENTS"),
            "All Students - Total Events",
            "safe_event_count_" + stored["_suffix"].astype(str),
            source_file,
            stamped,
        ),
    ]
    groups = _mapped_groups(stored, mapper, source_file)
    for column, student_group in groups.items():
        pieces.append(
            _stack(
                ids,
                _measure_text(stored, column),
                student_group,
                "safe_event_count_" + stored["_suffix"].astype(str) + "_by_demo",
                source_file,
                stamped,
            )
        )
    result = pd.concat(pieces, ignore_index=True)
    result = _year_typed(result, as_int=True)
    _assert_unique(result)
    return result.reindex(columns=KPI_COLUMNS)


def discipline_from_workbook(
    df: pd.DataFrame,
    source_file: str = WORKBOOK_NAME,
    mapper: Optional[DemographicMapper] = None,
    *,
    already_prepared: bool = False,
) -> pd.DataFrame:
    """Discipline and legal KPI rows. Behavior tables are not included.

    ``All Students`` is ``TOTAL_STUDENTS``. Race and gender cells are the
    event counts. ``TOTAL_EVENTS`` is not stored. On a ``Total`` category
    only the unduplicated student count is stored, and only for
    ``All Students``.
    """
    if mapper is None:
        mapper = DemographicMapper()
    prepared = df if already_prepared else prepare_workbook(df)
    tables = prepared["TABLE"].astype("string")
    kept = tables.isin(["Discipline-Resolutions", "Legal Sanctions"])
    frame = prepared.loc[kept].copy()
    if frame.empty:
        return pd.DataFrame(columns=KPI_COLUMNS)

    metrics = [
        _discipline_metric(str(table), str(category))
        for table, category in zip(frame["TABLE"].astype(str), frame["CATEGORY"].astype(str))
    ]
    frame = frame.copy()
    frame["_metric"] = metrics
    unknown: set[tuple[str, str]] = set()
    for table, category, mapped in zip(
        frame["TABLE"].astype(str),
        frame["CATEGORY"].astype(str),
        frame["_metric"],
    ):
        if mapped is None and category != "Total":
            _warn_unknown(table, category, unknown)

    ids = _identity(frame, "discipline")
    stamped = datetime.now().isoformat()
    pieces: List[pd.DataFrame] = []
    detail = frame.loc[frame["_metric"].notna()].copy()
    if not detail.empty:
        detail_ids = ids.loc[detail.index]
        pieces.append(
            _stack(
                detail_ids,
                _measure_text(detail, "TOTAL_STUDENTS"),
                "All Students",
                detail["_metric"].astype(str),
                source_file,
                stamped,
            )
        )
        groups = _mapped_groups(detail, mapper, source_file)
        for column, student_group in groups.items():
            pieces.append(
                _stack(
                    detail_ids,
                    _measure_text(detail, column),
                    student_group,
                    detail["_metric"].astype(str),
                    source_file,
                    stamped,
                )
            )

    totals = frame.loc[frame["CATEGORY"].astype(str).eq("Total")].copy()
    if not totals.empty:
        unduplicated = totals["TABLE"].astype(str).map({
            "Discipline-Resolutions": DISCIPLINE_STUDENTS_UNDUPLICATED,
            "Legal Sanctions": LEGAL_STUDENTS_UNDUPLICATED,
        })
        pieces.append(
            _stack(
                ids.loc[totals.index],
                _measure_text(totals, "TOTAL_STUDENTS"),
                "All Students",
                unduplicated.astype(str),
                source_file,
                stamped,
            )
        )

    if not pieces:
        return pd.DataFrame(columns=KPI_COLUMNS)
    result = pd.concat(pieces, ignore_index=True)
    result = _year_typed(result, as_int=False)
    _assert_unique(result)
    return result.reindex(columns=KPI_COLUMNS)
