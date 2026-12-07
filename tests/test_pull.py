"""Offline tests of the cleaning steps in cdc_mortality_pull.py on tiny hand-made frames.

The Socrata API returns every value as text, so the inputs here use strings too.
"""

from __future__ import annotations

import pandas as pd
import pytest

from cdc_mortality_pull import clean_national, clean_states, weeks_per_year


def week_endings(year: int, n_weeks: int, first: str) -> pd.DataFrame:
    """n_weeks Saturday week-ending dates for one year, as the API returns them (text)."""
    dates = pd.date_range(first, periods=n_weeks, freq="7D").strftime("%Y-%m-%dT00:00:00.000")
    return pd.DataFrame({"year": str(year), "week_ending_date": dates})


def test_clean_states_merges_new_york_city_into_new_york() -> None:
    raw = pd.DataFrame({
        "state_abbreviation": ["NY", "YC", "NY", "YC", "OH"],
        "jurisdiction": ["New York", "New York City", "New York", "New York City", "Ohio"],
        "year": ["2020", "2020", "2021", "2021", "2020"],
        "deaths": ["100.4", "50.2", "110", "60", "70"],
    })
    out = clean_states(raw)
    assert "YC" not in set(out["State"])
    assert "New York City" not in set(out["StateName"])
    ny = out[out["State"] == "NY"].set_index("Year")["Deaths65Plus"].to_dict()
    assert ny == {2020: 150, 2021: 170}  # rounded per row (100, 50), then summed
    assert list(out.columns) == ["State", "StateName", "Year", "Deaths65Plus"]


def test_clean_states_converts_text_to_ints_and_sorts_by_state_then_year() -> None:
    raw = pd.DataFrame({
        "state_abbreviation": ["WY", "AL", "AL"],
        "jurisdiction": ["Wyoming", "Alabama", "Alabama"],
        "year": ["2016", "2016", "2015"],
        "deaths": ["3913.6", "40000.2", "39000.5"],
    })
    out = clean_states(raw)
    assert list(zip(out["State"], out["Year"], strict=True)) == [
        ("AL", 2015), ("AL", 2016), ("WY", 2016)]
    assert out["Deaths65Plus"].tolist() == [39000, 40000, 3914]  # round half to even
    assert pd.api.types.is_integer_dtype(out["Year"])
    assert pd.api.types.is_integer_dtype(out["Deaths65Plus"])


def test_clean_national_strips_years_suffix_and_renames_columns() -> None:
    raw = pd.DataFrame({
        "year": ["2015", "2015", "2015"],
        "age_group": ["25-44 years", "85 years and older", "Under 25 years"],
        "deaths": ["124889.0", "1000.6", "20"],
    })
    out = clean_national(raw)
    assert list(out.columns) == ["Year", "AgeGroup", "Deaths"]
    assert out["AgeGroup"].tolist() == ["25-44", "85 and older", "Under 25"]
    assert out["Deaths"].tolist() == [124889, 1001, 20]
    assert out["Year"].tolist() == [2015, 2015, 2015]


def test_weeks_per_year_is_53_for_mmwr_2020_and_52_otherwise() -> None:
    week_dates = pd.concat([
        week_endings(2019, 52, "2019-01-05"),
        week_endings(2020, 53, "2020-01-04"),  # MMWR 2020 ends Jan 2, 2021
        week_endings(2021, 52, "2021-01-09"),
    ])
    out = weeks_per_year(week_dates)
    assert list(out.columns) == ["death_year", "weeks_in_year"]
    assert dict(zip(out["death_year"], out["weeks_in_year"], strict=True)) == {
        2019: 52, 2020: 53, 2021: 52}


def test_weeks_per_year_counts_each_week_once_across_duplicate_rows() -> None:
    # The SoQL query groups by year and week, but one row per jurisdiction would also be fine.
    one_year = week_endings(2018, 52, "2018-01-06")
    out = weeks_per_year(pd.concat([one_year, one_year, one_year]))
    assert out["weeks_in_year"].tolist() == [52]


def test_weeks_per_year_rejects_a_partial_year() -> None:
    with pytest.raises(AssertionError, match="Unexpected week counts"):
        weeks_per_year(week_endings(2023, 37, "2023-01-07"))
