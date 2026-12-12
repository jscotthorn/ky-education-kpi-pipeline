"""Canonical district and state identifiers for stored KPI rows.

Issue #61. Source files use two conventions:

- 2020-2023, and a few later files that copied that layout: district and
  state totals are 1-3 digit school codes (``165``, ``001``, ``999``) and
  the state district is ``State``.
- 2024+ KYRC files, and some 2023 republishes: the same totals are six
  digits (``165000``, ``001000``, ``999000``) and the state district is
  ``All Districts``.

School codes that are already four or more digits are schools, or totals
that are already in the six-digit form. They stay as published, including a
leading zero (``034165105`` stays ``034165105``). A trailing ``.0`` on an
all-digit code is removed. That does not put back a leading zero a float
parse already dropped (``34165105.0`` stays ``34165105``).
``safe_schools_events`` reads ``State School Id`` as text so the published
leading zero is still there when this step runs. Cooperative totals
``901``-``909`` are not district codes. The placeholder ``000`` is not a
district code.
``district_number`` stays the three-digit number KDE prints. School names
stay as each module already stored them.

The step is idempotent. Applying it twice does not change a row the first
pass already stored. It does not drop rows. A key that exists on both
widths is still two rows after this step; the combine duplicate-key guard
is what reports that overlap.
"""

from __future__ import annotations

from typing import Any, Mapping, Optional

import pandas as pd

CANONICAL_STATE_DISTRICT = "All Districts"
# Labels that mean the state aggregate. ``All Districts`` is already canonical.
_STATE_DISTRICT_LABELS = frozenset({"State", "---State---"})
# Educational cooperative totals. Not district codes, so they are not widened.
_COOP_CODES = frozenset(str(code) for code in range(901, 910))


def _missing(value: Any) -> bool:
    """True for None and pandas missing. A published 0 is not missing."""
    if value is None:
        return True
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def _clean_code(value: Any) -> Optional[str]:
    """Strip a code. Missing stays None so the caller can leave the cell."""
    if _missing(value):
        return None
    text = str(value).strip()
    if text.lower() in {"", "<na>", "nan", "none", "null"}:
        return None
    if text.endswith(".0") and text[:-2].replace("-", "", 1).isdigit():
        text = text[:-2]
    return text


def canonical_aggregate_code(value: Any) -> Any:
    """Widen a 1-3 digit district or state code to ``xxx000``.

    A missing cell is returned unchanged. A non-numeric code, a code of
    four or more digits, a co-op code ``901``-``909``, and a placeholder
    made only of zeros are returned unchanged.
    """
    text = _clean_code(value)
    if text is None:
        return value
    if not text.isdigit():
        return text
    if text in _COOP_CODES or set(text) <= {"0"}:
        return text
    if len(text) <= 3:
        return text.zfill(3) + "000"
    return text


def stored_school_id(value: Any) -> Any:
    """School id as this module stores it. Anything else is unchanged."""
    return canonical_aggregate_code(value)


def _code_series(series: pd.Series) -> pd.Series:
    """String view of a code column. Missing stays missing."""
    text = series.astype("string").str.strip()
    stripped = text.str.replace(r"\.0$", "", regex=True)
    # Only strip a trailing ``.0`` when the stem is digits. ``A1`` is unchanged.
    stem = stripped
    use_stem = text.str.match(r"^\d+\.0$").fillna(False)
    return text.where(~use_stem, stem)


def _canonical_code_series(series: pd.Series) -> pd.Series:
    """Vectorized ``canonical_aggregate_code``. Missing stays missing."""
    text = _code_series(series)
    digits = text.str.match(r"^\d+$").fillna(False)
    coop = text.isin(list(_COOP_CODES)).fillna(False)
    zeros = text.str.match(r"^0+$").fillna(False)
    short = digits & text.str.len().le(3) & ~coop & ~zeros
    widened = text.str.zfill(3) + "000"
    return text.where(~short, widened)


def normalize_kpi_frame(frame: pd.DataFrame) -> pd.DataFrame:
    """Return a copy with district and state identifiers in one convention.

    Columns other than ``school_id``, ``school_code``, and the state
    ``district`` label are not modified. ``school_code`` is widened only
    when it is the same code as ``school_id``, or when widening it lands
    on the same code as the widened ``school_id``. A 3-digit school number
    that is not the row's school id is left as published.
    """
    if frame.empty or "school_id" not in frame.columns:
        return frame
    out = frame.copy()
    old_id = _code_series(out["school_id"])
    new_id = _canonical_code_series(out["school_id"])
    out["school_id"] = new_id

    if "school_code" in out.columns:
        old_code = _code_series(out["school_code"])
        new_code = _canonical_code_series(out["school_code"])
        same_as_id = old_code.eq(old_id).fillna(False)
        lands_on_id = new_code.eq(new_id).fillna(False)
        update = same_as_id | lands_on_id
        if bool(update.any()):
            current = out["school_code"].astype("string")
            out["school_code"] = current.where(~update, new_code)

    if "district" in out.columns:
        district = out["district"].astype("string").str.strip()
        rename = new_id.eq("999000").fillna(False) & district.isin(
            list(_STATE_DISTRICT_LABELS)
        ).fillna(False)
        if bool(rename.any()):
            current = out["district"].astype("string")
            out["district"] = current.where(~rename, CANONICAL_STATE_DISTRICT)
    return out


def _stored_code(value: Any) -> Any:
    """Widened code, or the original cell when there is nothing to widen."""
    if _clean_code(value) is None:
        return value
    widened = canonical_aggregate_code(value)
    if _missing(widened):
        return value
    return str(widened)


def normalize_aligned_kpi_row(row: list[str], columns: list[str]) -> list[str]:
    """Normalize one combined-file row already in ``columns`` order.

    The combine writer passes ``KPI_COLUMNS``. This does not build a
    DataFrame. A row that does not carry ``school_id`` is returned unchanged.
    """
    if "school_id" not in columns or len(row) < len(columns):
        return list(row)
    index = {name: position for position, name in enumerate(columns)}
    updated = list(row)
    sid_at = index["school_id"]
    old_id = updated[sid_at]
    old_id_text = _clean_code(old_id) or ""
    updated[sid_at] = _stored_code(old_id)
    new_id_text = _clean_code(updated[sid_at]) or ""

    if "school_code" in index:
        code_at = index["school_code"]
        old_code = updated[code_at]
        old_code_text = _clean_code(old_code) or ""
        new_code = _stored_code(old_code)
        new_code_text = _clean_code(new_code) or ""
        if old_code_text and (
            old_code_text == old_id_text or new_code_text == new_id_text
        ):
            updated[code_at] = new_code

    if "district" in index and new_id_text == "999000":
        district_at = index["district"]
        label = str(updated[district_at]).strip()
        if label in _STATE_DISTRICT_LABELS:
            updated[district_at] = CANONICAL_STATE_DISTRICT
    return updated


def normalize_kpi_mapping(record: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize one KPI row. Used by the streaming writer."""
    columns = list(record.keys())
    raw = ["" if _missing(record[name]) else record[name] for name in columns]
    updated = normalize_aligned_kpi_row([str(value) for value in raw], columns)
    normalized: dict[str, Any] = {}
    for name, value in zip(columns, updated):
        if value == "" and _missing(record[name]):
            normalized[name] = record[name]
        else:
            normalized[name] = value
    return normalized
