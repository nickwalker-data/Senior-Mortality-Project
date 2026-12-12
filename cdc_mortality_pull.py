"""
Senior Mortality Shift - Phase 1: pull CDC data from a REST API.
Source: CDC weekly deaths by jurisdiction and age (dataset y5bj-9g5w), Socrata SODA API.
"""

import pandas as pd
import requests

BASE_URL = "https://data.cdc.gov/resource/y5bj-9g5w.json"
YEARS = ("2015", "2022")                 # full years only (series ends Sept 2023)
SENIOR_GROUPS = ["65-74 years", "75-84 years", "85 years and older"]

# 'Predicted (weighted)' adjusts for late-reported deaths. Year is text, so it's quoted.
BASE_WHERE = (
    "type='Predicted (weighted)' "
    f"AND year between '{YEARS[0]}' and '{YEARS[1]}'"
)

# National deaths by Year x Age group (CDC's server does the GROUP BY).
NATIONAL_QUERY: dict[str, str | int] = {
    "$select": "year, age_group, sum(number_of_deaths) as deaths",
    "$where": BASE_WHERE + " AND jurisdiction='United States'",
    "$group": "year, age_group",
    "$order": "year, age_group",
    "$limit": 5000,
}

# 65+ deaths by State x Year (50 states + DC).
_AGE_LIST = ",".join(f"'{a}'" for a in SENIOR_GROUPS)
STATES_QUERY: dict[str, str | int] = {
    "$select": "state_abbreviation, jurisdiction, year, sum(number_of_deaths) as deaths",
    "$where": BASE_WHERE + f" AND age_group in({_AGE_LIST})"
              " AND jurisdiction!='United States' AND state_abbreviation!='PR'",
    "$group": "state_abbreviation, jurisdiction, year",
    "$limit": 50000,
}

# Weeks per year: distinct week-ending dates per year.
WEEK_DATES_QUERY: dict[str, str | int] = {
    "$select": "year, week_ending_date",
    "$where": BASE_WHERE,
    "$group": "year, week_ending_date",
    "$limit": 5000,
}


def soql(params: dict[str, str | int]) -> pd.DataFrame:
    """Send one GET request with SoQL parameters and return a DataFrame."""
    resp = requests.get(BASE_URL, params=params, timeout=60)
    resp.raise_for_status()               # stop loudly on 4xx/5xx instead of silently
    return pd.DataFrame(resp.json())


# --- Pure cleaning steps (no network), unit-tested in tests/test_pull.py ---

def weeks_per_year(week_dates: pd.DataFrame) -> pd.DataFrame:
    """Count distinct week-ending dates per year -> columns death_year, weeks_in_year.

    CDC years run 52 or 53 weeks (MMWR 2020 has 53), so the trend baseline needs each
    year's week count. Raises AssertionError if any year isn't 52 or 53 weeks.
    """
    weeks = (
        week_dates.assign(year=week_dates["year"].astype(int))
        .groupby("year")["week_ending_date"].nunique()
        .rename("weeks_in_year").reset_index()
        .rename(columns={"year": "death_year"})
    )
    assert weeks["weeks_in_year"].between(52, 53).all(), f"Unexpected week counts:\n{weeks}"
    return weeks


def _year_and_deaths_to_int(df: pd.DataFrame) -> None:
    """The API returns text: convert year and deaths to integers in place."""
    df["year"] = df["year"].astype(int)
    df["deaths"] = pd.to_numeric(df["deaths"]).round().astype(int)


def clean_national(national: pd.DataFrame) -> pd.DataFrame:
    """National year x age rows -> columns Year, AgeGroup ('25-44', ...), Deaths."""
    _year_and_deaths_to_int(national)
    national["age_group"] = national["age_group"].str.replace(" years", "", regex=False)
    return national.rename(columns={"year": "Year", "age_group": "AgeGroup", "deaths": "Deaths"})


def clean_states(states: pd.DataFrame) -> pd.DataFrame:
    """State x year 65+ rows -> State, StateName, Year, Deaths65Plus, with NYC merged into NY."""
    _year_and_deaths_to_int(states)
    # CDC reports New York City (YC) separately; merge it into New York.
    is_nyc = states["state_abbreviation"] == "YC"
    states.loc[is_nyc, ["state_abbreviation", "jurisdiction"]] = ["NY", "New York"]
    return (
        states.groupby(["state_abbreviation", "jurisdiction", "year"], as_index=False)["deaths"]
        .sum()
        .rename(columns={"state_abbreviation": "State", "jurisdiction": "StateName",
                         "year": "Year", "deaths": "Deaths65Plus"})
        .sort_values(["State", "Year"])
    )


def main() -> None:
    # --- Step 1: discovery - what columns does this endpoint return? ---
    sample = soql({"$limit": 1})
    print("Columns:", list(sample.columns))
    print(sample.T, "\n")

    # --- Step 2a/2b/2c: national, state 65+ and week-date pulls (queries defined above) ---
    national = soql(NATIONAL_QUERY)
    states = soql(STATES_QUERY)
    week_dates = soql(WEEK_DATES_QUERY)
    weeks = weeks_per_year(week_dates)

    # --- Step 3: clean with pandas (API returns text -> convert to numbers) ---
    national = clean_national(national)
    states = clean_states(states)

    national.to_csv("us_deaths_by_age_year.csv", index=False)
    states.to_csv("state_deaths_65plus.csv", index=False)
    print(f"Saved us_deaths_by_age_year.csv ({len(national)} rows)")
    print(f"Saved state_deaths_65plus.csv ({len(states)} rows, "
          f"{states['State'].nunique()} jurisdictions)")

    # Week counts go to a dbt seed (used by the fct_ marts) and are read by cdc_trend_analysis.py.
    weeks.to_csv("cdc_dbt/seeds/cdc_weeks_per_year.csv", index=False)
    print("Saved cdc_dbt/seeds/cdc_weeks_per_year.csv:",
          ", ".join(f"{r.death_year}={r.weeks_in_year}" for r in weeks.itertuples()))

    # --- Step 4: validation - one number we already know ---
    check = national.query("Year == 2015 and AgeGroup == '25-44'")["Deaths"].iloc[0]
    assert check == 124889, f"Validation failed: got {check}, expected 124889"
    print("Validation passed: 2015, ages 25-44 = 124,889 deaths")

    # Share of US deaths that are 65+, by year
    pivot = national.pivot(index="Year", columns="AgeGroup", values="Deaths")
    senior_cols = ["65-74", "75-84", "85 and older"]
    share = (pivot[senior_cols].sum(axis=1) / pivot.sum(axis=1) * 100).round(1)
    print("\n% of US deaths age 65+:\n", share.to_string())


if __name__ == "__main__":
    main()
