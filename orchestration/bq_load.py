"""Load a CSV into a BigQuery _staging table, check it, then replace the real table.

The real table is only touched by the final copy job, which runs after every check passes.
Checks: row count vs CSV, no NULL deaths, and column names/types equal to the real table.
If a check fails, LoadCheckError is raised and the real table is left as it was.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd
from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from orchestration.checks import CheckOutcome, load_checks

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_PROJECT = "confident-inn-262715"   # same project as cdc_dbt/ci/profiles.yml
DATASET = "CDC"


@dataclass(frozen=True)
class LoadTable:
    asset: str                  # Dagster asset name
    csv_file: str               # written by cdc_extract, relative to the repo root
    target: str                 # real table read by dbt (identifier in _sources.yml)
    staging: str
    deaths_column: str
    schema: tuple[tuple[str, str], ...]

    @property
    def csv_path(self) -> Path:
        return REPO_ROOT / self.csv_file


# Keyed by dbt source table name (source('cdc', <key>)).
TABLES: dict[str, LoadTable] = {
    "us_deaths_by_age_year": LoadTable(
        asset="bq_us_deaths_by_age_year",
        csv_file="us_deaths_by_age_year.csv",
        target="us deaths by age year",     # the existing BigQuery table name has spaces
        staging="us_deaths_by_age_year_staging",
        deaths_column="Deaths",
        schema=(("Year", "INT64"), ("AgeGroup", "STRING"), ("Deaths", "INT64")),
    ),
    "state_deaths_65plus": LoadTable(
        asset="bq_state_deaths_65plus",
        csv_file="state_deaths_65plus.csv",
        target="state_deaths_65plus",
        staging="state_deaths_65plus_staging",
        deaths_column="Deaths65Plus",
        schema=(("State", "STRING"), ("StateName", "STRING"), ("Year", "INT64"),
                ("Deaths65Plus", "INT64")),
    ),
}


class LoadCheckError(Exception):
    """A staging check failed; the real table was not replaced."""

    def __init__(self, table: LoadTable, outcomes: list[CheckOutcome], job_ids: dict[str, str]):
        failed = [o.name for o in outcomes if not o.passed]
        super().__init__(
            f"Checks failed on {DATASET}.{table.staging}: {', '.join(failed)}. "
            f"{DATASET}.{table.target} was left unchanged."
        )
        self.outcomes = outcomes
        self.job_ids = job_ids


@dataclass
class LoadResult:
    rows: int
    bytes_processed: int
    job_ids: dict[str, str]
    outcomes: list[CheckOutcome] = field(default_factory=list)


def table_id(project: str, name: str) -> str:
    return f"{project}.{DATASET}.{name}"


def table_schema(client, full_id: str, missing_ok: bool = False) -> list[tuple[str, str]] | None:
    """[(column, type), ...] of a BigQuery table; None if it doesn't exist and missing_ok."""
    try:
        return [(f.name, f.field_type) for f in client.get_table(full_id).schema]
    except NotFound:
        if missing_ok:
            return None
        raise


def load_with_checks(client, table: LoadTable, project: str = DEFAULT_PROJECT,
                     csv_path: Path | None = None) -> LoadResult:
    """CSV -> staging (WRITE_TRUNCATE) -> checks (rows, NULLs, schema) -> replace real table."""
    csv_path = csv_path or table.csv_path
    csv_rows = len(pd.read_csv(csv_path))
    staging_id = table_id(project, table.staging)
    target_id = table_id(project, table.target)

    load_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        schema=[bigquery.SchemaField(name, kind) for name, kind in table.schema],
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    with csv_path.open("rb") as f:
        load_job = client.load_table_from_file(f, staging_id, job_config=load_config)
    load_job.result()

    check_job = client.query(
        f"SELECT COUNT(*) AS n, COUNTIF({table.deaths_column} IS NULL) AS null_deaths "
        f"FROM `{staging_id}`"
    )
    row = next(iter(check_job.result()))
    job_ids = {"load": load_job.job_id, "check": check_job.job_id}
    outcomes = load_checks(staging_rows=int(row["n"]), csv_rows=csv_rows,
                           null_deaths=int(row["null_deaths"]),
                           staging_schema=table_schema(client, staging_id),
                           target_schema=table_schema(client, target_id, missing_ok=True))
    if not all(o.passed for o in outcomes):
        raise LoadCheckError(table, outcomes, job_ids)

    copy_config = bigquery.CopyJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE
    )
    copy_job = client.copy_table(staging_id, target_id, job_config=copy_config)
    copy_job.result()
    job_ids["copy"] = copy_job.job_id

    bytes_processed = (load_job.output_bytes or 0) + (check_job.total_bytes_processed or 0)
    return LoadResult(rows=int(row["n"]), bytes_processed=bytes_processed,
                      job_ids=job_ids, outcomes=outcomes)
