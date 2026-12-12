"""State directory rows are not sent to the Census geocoder."""
import pandas as pd

from etl.school_tract_geocoding import load_school_locations


def _write_locations(path) -> None:
    """KPI-shaped rows. The state point is present. A Fayette school is too."""
    rows = [
        ("999000", "---State---", "---State---", "", 2026, "school_latitude", "38.184805"),
        ("999000", "---State---", "---State---", "", 2026, "school_longitude", "-84.848799"),
        ("999", "---State Total---", "State", "", 2023, "school_latitude", "38.184805"),
        ("999", "---State Total---", "State", "", 2023, "school_longitude", "-84.848799"),
        ("165645", "FCPS Virtual Academy", "Fayette County", "FAYETTE", 2023, "school_latitude", "38.036167"),
        ("165645", "FCPS Virtual Academy", "Fayette County", "FAYETTE", 2023, "school_longitude", "-84.485275"),
        ("134150", "Ninth District Elementary", "Covington Independent", "KENTON", 2026, "school_latitude", "39.052306"),
        ("134150", "Ninth District Elementary", "Covington Independent", "KENTON", 2026, "school_longitude", "-84.509323"),
        ("165170", "Bryan Station High School", "Fayette County", "FAYETTE", 2026, "school_latitude", "38.067239"),
        ("165170", "Bryan Station High School", "Fayette County", "FAYETTE", 2026, "school_longitude", "-84.456803"),
    ]
    frame = pd.DataFrame(
        rows,
        columns=["school_id", "school_name", "district", "county_name", "year", "metric", "value"],
    )
    frame.to_csv(path, index=False)


def test_state_row_is_not_geocoded(tmp_path):
    """The state directory row is dropped. Fayette and Ninth District stay.

    ``165645`` is FCPS Virtual Academy. It has coordinates and is not the
    state row, so the filter keeps it.
    """
    path = tmp_path / "district_school_list.csv"
    _write_locations(path)

    year_2026 = load_school_locations(path, year=2026)
    assert set(year_2026["school_id"]) == {"134150", "165170"}
    assert "---State---" not in set(year_2026["school_name"])
    ninth = year_2026[year_2026["school_id"] == "134150"].iloc[0]
    assert ninth["school_name"] == "Ninth District Elementary"
    assert ninth["district"] == "Covington Independent"

    year_2023 = load_school_locations(path, year=2023)
    assert set(year_2023["school_id"]) == {"165645"}
    row = year_2023.iloc[0]
    assert row["district"] == "Fayette County"
    assert row["school_name"] == "FCPS Virtual Academy"
    assert row["latitude"] == 38.036167
    assert row["longitude"] == -84.485275
    assert "---State Total---" not in set(year_2023["school_name"])
