"""Dagster entry point: `dagster dev -m orchestration.definitions`."""

from dagster import (
    AssetSelection,
    DefaultScheduleStatus,
    Definitions,
    ScheduleDefinition,
    define_asset_job,
)
from dagster_dbt import DbtCliResource

from orchestration.assets import BigQueryClient, cdc_dbt_assets, cdc_extract, load_assets
from orchestration.dbt_project import DBT_EXECUTABLE, dbt_project

cdc_pipeline_job = define_asset_job(
    "cdc_pipeline_job",
    selection=AssetSelection.all(),
    description="CDC pull -> BigQuery staging + checks -> replace raw tables -> dbt build.",
)

# Defined but stopped: it only fires when the daemon runs and it is switched on in the UI.
cdc_pipeline_daily = ScheduleDefinition(
    name="cdc_pipeline_daily",
    job=cdc_pipeline_job,
    cron_schedule="0 11 * * *",      # 11:00 UTC (6 AM Eastern), same as dbt-daily.yml
    execution_timezone="UTC",
    default_status=DefaultScheduleStatus.STOPPED,
)

defs = Definitions(
    assets=[cdc_extract, *load_assets, cdc_dbt_assets],
    jobs=[cdc_pipeline_job],
    schedules=[cdc_pipeline_daily],
    resources={
        "bigquery": BigQueryClient(),
        "dbt": DbtCliResource(project_dir=dbt_project, dbt_executable=DBT_EXECUTABLE),
    },
)
