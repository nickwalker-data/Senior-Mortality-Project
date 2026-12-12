# Spec: Orchestrate the CDC pipeline with Dagster (extract -> load -> dbt build -> checks)

Goal: today the CDC pull and the BigQuery load are manual and only `dbt build` runs on a schedule.
Make the whole pipeline one Dagster job, where each step waits on the one before it, every run is
logged, and data checks stop bad data from reaching the marts. Monitoring from day one.

## Ground rules
- Do NOT read, print, or edit `.env`. Check variables only with python-dotenv, printing True/False.
  The BigQuery key path comes from the environment (same as today), never hard-coded or committed.
- Reuse `cdc_mortality_pull.py` (import its functions; don't change its outputs) and the existing
  dbt project in `cdc_dbt/`. Existing tests and both existing CI workflows must keep passing.
- **Never overwrite an existing BigQuery table without checks.** Loads go to a `_staging` table
  first; only after the checks pass is the real table replaced (copy/WRITE_TRUNCATE). If a check
  fails, the real table is left untouched and the run fails with a clear message.
- `CDC.weekly_deaths_plain` stays as it is (out of scope). First, read the README and code and tell
  Nick how it was loaded; don't change it.
- ruff + pytest green; tests are offline (no CDC API, no BigQuery).
- Keep it small: one `orchestration/` package, plain Dagster assets, no cloud deployment.

## New package: `orchestration/`
`orchestration/definitions.py` exporting `defs = Definitions(...)`, plus helpers in small modules.

### Assets (in dependency order)
1. `cdc_extract` - calls the pull (`soql`, `clean_national`, `clean_states`, `weeks_per_year`)
   and writes the same three CSVs as today. Metadata: row counts, file paths, duration.
2. `bq_us_deaths_by_age_year` and `bq_state_deaths_65plus` - load each CSV into
   `CDC.<table>_staging`, run checks (below), then replace `CDC.<table>`. Metadata: rows loaded,
   bytes, duration, job IDs.
3. dbt assets via `dagster-dbt` (`@dbt_assets` over the project manifest), so each dbt model and
   its tests appear as assets downstream of the two load assets (map the dbt `source('cdc', ...)`
   tables to the load assets). The seed `cdc_weeks_per_year` is built as part of dbt.
4. A job `cdc_pipeline_job` that materializes all of the above, and a daily
   `ScheduleDefinition` (defined, but only active when Nick runs the daemon or CI, see below).

### Checks (Dagster asset checks; blocking where noted)
- Extract: national rows == 48, state rows == 408 (same counts as `assert_raw_row_counts`),
  and 2015 ages 25-44 total == 124,889 (same as `assert_2015_ages_25_44_matches_cdc`). **Blocking.**
- Load: staging row count equals the CSV row count; no NULL deaths. **Blocking** (the real table is
  replaced only after these pass).
- dbt: the existing 58 dbt tests run as part of `dbt build`; any failure fails the run.
- Freshness: a non-blocking check that warns if the newest CDC week is more than 21 days old.

### Monitoring (required)
- Every asset and check records metadata (rows, duration, bytes, status) visible in the Dagster UI.
- Also append one JSON line per asset per run to `orchestration/logs/pipeline_runs.jsonl`
  (path from env var `PIPELINE_LOG_PATH`): `run_id, asset, started_at (UTC ISO), duration_s,
  status (success|failed|skipped), rows, bytes_processed, check_results, error (short, redacted)`.
- `logs/` git-ignored. No secrets in any log line (reuse or mirror the existing `redact()`).

## Running it
- Local UI: `pip install -r requirements-orchestration.txt` then `dagster dev -m orchestration.definitions`
  (README: how to open the UI, click Materialize all, where the run log is).
- `requirements-orchestration.txt`: pinned `dagster`, `dagster-webserver`, `dagster-dbt`,
  `dbt-bigquery` (same range as the dbt workflow), `google-cloud-bigquery`, `pandas`, `requests`,
  `python-dotenv`.

## Tests: `tests/test_orchestration.py` (offline)
1. `defs` loads and validates (`Definitions.validate_loadable` or equivalent).
2. Asset graph order: extract -> loads -> dbt assets (check upstream keys).
3. Extract checks pass on a hand-made good frame and fail on wrong row counts / wrong 2015 total.
4. Load helper with a fake BigQuery client: writes staging first; replaces the real table only
   when checks pass; leaves it untouched (and raises) when they fail.
5. Freshness check warns but does not block.
6. JSONL run log: one line per asset with all fields; no secret values (sentinel test).

## CI
- Extend `python-ci.yml` to install `requirements-orchestration.txt` (or a light subset) so the
  new tests run, without any cloud credentials.
- Optional, **only after Nick says go**: a `pipeline-daily.yml` workflow that runs
  `dagster job execute -m orchestration.definitions -j cdc_pipeline_job` with the existing
  `GCP_SA_KEY` secret, uploading the JSONL log as an artifact. Keep `dbt-daily.yml` until the new
  workflow has passed at least once; then Nick decides whether to retire it.

## Build order
1. Report how `weekly_deaths_plain` was loaded (read-only). Build the package, checks, run log and
   tests; ruff + pytest green; commit on a new branch. Stop and show results. ($0, offline.)
2. Only after Nick says go: one real local run (`dagster job execute ...`) against BigQuery. Show the
   run log, check results and dbt results. (Pennies; BigQuery free tier/credits.)
3. README "Orchestration (Dagster)" section with a real screenshot description or the real run log
   line (never invented numbers), CI update, merge to main, push, confirm workflows pass.
4. Optional: the scheduled `pipeline-daily.yml`, only on Nick's go.

## Out of scope
Dagster Cloud, sensors, partitions/backfills, changing `weekly_deaths_plain`, retiring
`dbt-daily.yml` without Nick's approval.
