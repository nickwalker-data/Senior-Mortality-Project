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


# BigQuery reports legacy and standard SQL names for the same type.
_TYPE_ALIASES = {"INTEGER": "INT64", "FLOAT": "FLOAT64", "BOOLEAN": "BOOL", "RECORD": "STRUCT"}

Schema = list[tuple[str, str]]


def _normalize(schema: Schema) -> Schema:
    return [(name, _TYPE_ALIASES.get(kind.upper(), kind.upper())) for name, kind in schema]


def schema_check(staging: Schema, target: Schema | None) -> CheckOutcome:
    """Staging columns (names, order and types) must match the existing real table.

    A missing real table has nothing to protect, so it passes (and says so in metadata).
    """
    if target is None:
        return CheckOutcome("staging_schema_matches_target", True,
                            {"target_exists": False, "staging": _fmt(staging)})
    passed = _normalize(staging) == _normalize(target)
    return CheckOutcome("staging_schema_matches_target", passed,
                        {"target_exists": True, "staging": _fmt(staging), "target": _fmt(target)})


def _fmt(schema: Schema) -> str:
    return ", ".join(f"{name} {kind}" for name, kind in _normalize(schema))


def load_checks(staging_rows: int, csv_rows: int, null_deaths: int,
                staging_schema: Schema | None = None,
                target_schema: Schema | None = None) -> list[CheckOutcome]:
    """Blocking checks on a BigQuery staging table before it replaces the real table."""
    outcomes = [
        CheckOutcome("staging_row_count_matches_csv", staging_rows == csv_rows,
                     {"staging_rows": staging_rows, "csv_rows": csv_rows}),
        CheckOutcome("staging_no_null_deaths", null_deaths == 0,
                     {"null_deaths": null_deaths}),
    ]
    if staging_schema is not None:
        outcomes.append(schema_check(staging_schema, target_schema))
    return outcomes
