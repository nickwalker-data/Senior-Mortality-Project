"""Pure data checks (no Dagster, no network), so they can be unit-tested on small frames."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date

import pandas as pd

# Same numbers as the dbt tests assert_raw_row_counts and assert_2015_ages_25_44_matches_cdc.
EXPECTED_NATIONAL_ROWS = 48     # 6 age groups x 8 years
EXPECTED_STATE_ROWS = 408       # 51 jurisdictions x 8 years
KNOWN_2015_AGES_25_44 = 124_889
MAX_DATA_AGE_DAYS = 21


@dataclass
class CheckOutcome:
    name: str
    passed: bool
    metadata: dict[str, object] = field(default_factory=dict)


def extract_checks(national: pd.DataFrame, states: pd.DataFrame) -> list[CheckOutcome]:
    """Blocking checks on the cleaned extract frames (columns from cdc_mortality_pull)."""
    match = national[(national["Year"] == 2015) & (national["AgeGroup"] == "25-44")]["Deaths"]
    total_2015 = int(match.sum()) if len(match) else None
    return [
        CheckOutcome("national_row_count", len(national) == EXPECTED_NATIONAL_ROWS,
                     {"rows": len(national), "expected": EXPECTED_NATIONAL_ROWS}),
        CheckOutcome("state_row_count", len(states) == EXPECTED_STATE_ROWS,
                     {"rows": len(states), "expected": EXPECTED_STATE_ROWS}),
        CheckOutcome("deaths_2015_ages_25_44", total_2015 == KNOWN_2015_AGES_25_44,
                     {"value": total_2015, "expected": KNOWN_2015_AGES_25_44}),
    ]


def freshness_check(newest_week: date, today: date,
                    max_age_days: int = MAX_DATA_AGE_DAYS) -> CheckOutcome:
    """Non-blocking: fails (as a warning) when the newest CDC week is older than max_age_days."""
    age_days = (today - newest_week).days
    return CheckOutcome("cdc_data_freshness", age_days <= max_age_days,
                        {"newest_week": newest_week.isoformat(), "age_days": age_days,
                         "max_age_days": max_age_days})


def load_checks(staging_rows: int, csv_rows: int, null_deaths: int) -> list[CheckOutcome]:
    """Blocking checks on a BigQuery staging table before it replaces the real table."""
    return [
        CheckOutcome("staging_row_count_matches_csv", staging_rows == csv_rows,
                     {"staging_rows": staging_rows, "csv_rows": csv_rows}),
        CheckOutcome("staging_no_null_deaths", null_deaths == 0,
                     {"null_deaths": null_deaths}),
    ]
