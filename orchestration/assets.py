"""Pipeline assets: cdc_extract -> bq_* loads -> dbt models (and their tests)."""

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path

import pandas as pd
from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetExecutionContext,
    ConfigurableResource,
    Failure,
    Output,
    asset,
)
from dagster_dbt import DbtCliResource, dbt_assets

from cdc_mortality_pull import (
    NATIONAL_QUERY,
    STATES_QUERY,
    WEEK_DATES_QUERY,
    clean_national,
    clean_states,
    soql,
    weeks_per_year,
)
from orchestration.bq_load import (
    DEFAULT_PROJECT,
    REPO_ROOT,
    TABLES,
    LoadCheckError,
    LoadTable,
    load_with_checks,
)
from orchestration.checks import CheckOutcome, extract_checks, freshness_check
from orchestration.dbt_project import (
    CdcTranslator,
    dbt_project,
    ensure_manifest,
    write_dbt_run_records,
)
from orchestration.run_log import RunRecord, short_error, track, write_record

GROUP = "cdc_pipeline"

# Newest week in the whole CDC series (no year filter), for the freshness check.
NEWEST_WEEK_QUERY: dict[str, str | int] = {"$select": "max(week_ending_date) AS newest_week"}

# Same three files cdc_mortality_pull.py writes, keyed by dbt source / seed name.
OUTPUT_FILES = {
    "us_deaths_by_age_year": TABLES["us_deaths_by_age_year"].csv_path,
    "state_deaths_65plus": TABLES["state_deaths_65plus"].csv_path,
    "cdc_weeks_per_year": REPO_ROOT / "cdc_dbt" / "seeds" / "cdc_weeks_per_year.csv",
}

EXTRACT_CHECKS = ("national_row_count", "state_row_count", "deaths_2015_ages_25_44")
FRESHNESS_CHECK = "cdc_data_freshness"
LOAD_CHECKS = ("staging_row_count_matches_csv", "staging_no_null_deaths",
               "staging_schema_matches_target")


class BigQueryClient(ConfigurableResource):
    """Builds a BigQuery client. Credentials: GOOGLE_APPLICATION_CREDENTIALS (env or .env)."""

    project: str = DEFAULT_PROJECT

    def get_client(self):
        from dotenv import load_dotenv
        from google.cloud import bigquery

        load_dotenv(REPO_ROOT / ".env", override=False)
        return bigquery.Client(project=self.project)


@dataclass
class ExtractFrames:
    national: pd.DataFrame
    states: pd.DataFrame
    weeks: pd.DataFrame
    newest_week: date


def run_extract(fetch: Callable[[dict], pd.DataFrame] = soql) -> ExtractFrames:
    """The pull from cdc_mortality_pull.py, returning cleaned frames instead of writing them."""
    newest = fetch(NEWEST_WEEK_QUERY)["newest_week"].iloc[0]
    return ExtractFrames(
        national=clean_national(fetch(NATIONAL_QUERY)),
        states=clean_states(fetch(STATES_QUERY)),
        weeks=weeks_per_year(fetch(WEEK_DATES_QUERY)),
        newest_week=pd.Timestamp(newest).date(),
    )


def write_outputs(frames: ExtractFrames, files: dict[str, Path] = OUTPUT_FILES) -> None:
    frames.national.to_csv(files["us_deaths_by_age_year"], index=False)
    frames.states.to_csv(files["state_deaths_65plus"], index=False)
    frames.weeks.to_csv(files["cdc_weeks_per_year"], index=False)


def check_result(outcome: CheckOutcome, asset_name: str, warn_only: bool = False
                 ) -> AssetCheckResult:
    severity = AssetCheckSeverity.WARN if warn_only else AssetCheckSeverity.ERROR
    return AssetCheckResult(asset_key=asset_name, check_name=outcome.name, passed=outcome.passed,
                            severity=severity, metadata=dict(outcome.metadata))


def summarize(outcomes: list[CheckOutcome], warn_only: tuple[str, ...] = ()) -> dict[str, str]:
    """Check results for the run log: passed, failed, or warn (non-blocking check failed)."""
    return {o.name: "passed" if o.passed else ("warn" if o.name in warn_only else "failed")
            for o in outcomes}


@asset(
    group_name=GROUP,
    kinds={"python"},
    check_specs=[AssetCheckSpec(name, asset="cdc_extract", blocking=True)
                 for name in EXTRACT_CHECKS]
    + [AssetCheckSpec(FRESHNESS_CHECK, asset="cdc_extract", blocking=False,
                      description="Warns if the newest CDC week is more than 21 days old.")],
    description="Pull CDC y5bj-9g5w (SoQL, aggregated server-side) and write the three CSVs.",
)
def cdc_extract(context: AssetExecutionContext) -> Iterator:
    with track(context.run.run_id, "cdc_extract") as record:
        frames = run_extract()
        blocking = extract_checks(frames.national, frames.states)
        fresh = freshness_check(frames.newest_week, datetime.now(UTC).date())
        record.rows = len(frames.national) + len(frames.states)
        record.check_results = summarize([*blocking, fresh], warn_only=(FRESHNESS_CHECK,))
        results = [check_result(o, "cdc_extract") for o in blocking]
        results.append(check_result(fresh, "cdc_extract", warn_only=True))

        if not all(o.passed for o in blocking):
            # Don't overwrite the last good CSVs with data that failed its checks.
            yield from results
            failed = [o.name for o in blocking if not o.passed]
            raise Failure(f"Extract checks failed: {', '.join(failed)}. CSVs were not written.")

        write_outputs(frames)
        yield Output(None, metadata={
            "national_rows": len(frames.national),
            "state_rows": len(frames.states),
            "week_rows": len(frames.weeks),
            "newest_cdc_week": frames.newest_week.isoformat(),
            "files": ", ".join(p.name for p in OUTPUT_FILES.values()),
            "duration_s": round((datetime.now(UTC)
                                 - datetime.fromisoformat(record.started_at)).total_seconds(), 3),
        })
        yield from results


def build_load_asset(source: str, table: LoadTable):
    @asset(
        name=table.asset,
        group_name=GROUP,
        kinds={"bigquery"},
        deps=["cdc_extract"],
        check_specs=[AssetCheckSpec(name, asset=table.asset, blocking=True)
                     for name in LOAD_CHECKS],
        description=f"Load {table.csv_file} into CDC.{table.staging}, check it, then replace "
                    f"CDC.`{table.target}`.",
    )
    def _load(context: AssetExecutionContext, bigquery: BigQueryClient) -> Iterator:
        with track(context.run.run_id, table.asset) as record:
            try:
                result = load_with_checks(bigquery.get_client(), table, project=bigquery.project,
                                          csv_path=OUTPUT_FILES[source])
            except LoadCheckError as exc:
                record.check_results = summarize(exc.outcomes)
                yield from (check_result(o, table.asset) for o in exc.outcomes)
                raise Failure(str(exc), metadata={"job_ids": exc.job_ids}) from exc
            record.rows = result.rows
            record.bytes_processed = result.bytes_processed
            record.check_results = summarize(result.outcomes)
            yield Output(None, metadata={
                "rows_loaded": result.rows,
                "bytes_processed": result.bytes_processed,
                "job_ids": result.job_ids,
                "staging_table": f"CDC.{table.staging}",
                "target_table": f"CDC.{table.target}",
                "duration_s": round((datetime.now(UTC) - datetime.fromisoformat(
                    record.started_at)).total_seconds(), 3),
            })
            yield from (check_result(o, table.asset) for o in result.outcomes)

    return _load


load_assets = [build_load_asset(source, t) for source, t in TABLES.items()]


@dbt_assets(manifest=ensure_manifest(), project=dbt_project,
            dagster_dbt_translator=CdcTranslator())
def cdc_dbt_assets(context: AssetExecutionContext, dbt: DbtCliResource) -> Iterator:
    """`dbt build`: seed, models and all dbt tests. Any failed model or test fails the run."""
    invocation = dbt.cli(["build"], context=context, raise_on_error=False)
    try:
        yield from invocation.stream()
    finally:
        try:
            write_dbt_run_records(context.run.run_id, invocation.get_artifact("run_results.json"),
                                  invocation.manifest)
        except Exception as exc:  # no run_results.json: dbt itself failed to run
            write_record(RunRecord(run_id=context.run.run_id, asset="cdc_dbt_assets",
                                   status="failed", error=short_error(exc)))
    if not invocation.is_successful():
        raise Failure("dbt build failed: see the dbt step's logs and the run log.")
