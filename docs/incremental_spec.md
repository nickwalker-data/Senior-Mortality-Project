# Incremental model spec (gap work #2, Dec 2026)

Goal: make `fct_deaths` (the star schema fact table) an incremental model, so a daily run only
processes recent weeks instead of rebuilding all ~132K rows, and handles CDC revising recent weeks.

Instructions for Claude Code:
1. `git pull` first. Read this file and `cdc_dbt/models/marts/star/fct_deaths.sql` + `_star.yml`.
   Never read or print `.env`; load credentials the same way as last time without displaying them.
   Use the Python 3.11 environment you used for the star schema build (dbt won't run on 3.15).
2. Replace `fct_deaths.sql` with the version below. Keep all existing tests.
3. Prove it works, and capture the numbers for the README:
   a. `dbt build --select fct_deaths+ --full-refresh` -> note rows and bytes processed.
   b. `dbt build --select fct_deaths+` (incremental run) -> note rows merged and bytes processed.
   c. Confirm the row count is identical after (a) and (b), and the grain uniqueness test passes.
   d. Run the full `dbt build`; everything must pass (58 tests before this change).
4. Add the README section below (after "## Star schema (weekly grain)"), filling in the real
   numbers from step 3. Update the test count everywhere if it changed.
5. Commit on `main`: "Make fct_deaths incremental (merge, 8-week lookback, monthly partitions)" and push.
6. Report: full-refresh vs incremental rows/bytes, row counts match (yes/no), test count.

## New `cdc_dbt/models/marts/star/fct_deaths.sql`
```sql
-- Grain: one jurisdiction x one MMWR week x one age group (weighted). National 'US' row excluded.
-- Incremental: each run re-processes only the most recent 8 weeks and MERGEs them on the grain key,
-- because CDC revises recent weeks as late death reports arrive. --full-refresh rebuilds everything.
{{ config(
    materialized = 'incremental',
    incremental_strategy = 'merge',
    unique_key = ['state_code', 'week_ending_date', 'age_group'],
    partition_by = {'field': 'week_ending_date', 'data_type': 'date', 'granularity': 'month'},
    cluster_by = ['state_code', 'age_group'],
    on_schema_change = 'fail'
) }}

select
    state_code,
    week_ending_date,
    age_group,
    deaths
from {{ ref('stg_weekly_deaths') }}
where state_code != 'US'
{% if is_incremental() %}
  -- lookback window: re-pull the last 8 weeks already loaded, to pick up CDC revisions
  and week_ending_date >= (
      select date_sub(max(week_ending_date), interval 8 week) from {{ this }}
  )
{% endif %}
```
If `week_ending_date` in the source is not a DATE (e.g. TIMESTAMP or STRING), cast it in
`stg_weekly_deaths` so the partition and the dim_date join both use DATE.

## README section to add
```markdown
## Incremental loading

`fct_deaths` is an incremental dbt model. Instead of rebuilding every row each day, a run re-processes
only the last 8 weeks and MERGEs them on the grain key (jurisdiction, week, age group).

- **Why a lookback window, not just "new rows":** CDC revises recent weeks as late death reports
  arrive, so last month's numbers can still change. Re-merging 8 weeks picks up revisions without
  creating duplicates (the grain uniqueness test guards this).
- **Partitioned by month, clustered by state and age group**, so the merge touches only recent
  partitions.
- `dbt build --full-refresh` rebuilds the table from scratch when the logic changes.

| Run | Rows processed | Bytes processed |
|---|---|---|
| Full refresh | X | X |
| Incremental | X | X |
```
