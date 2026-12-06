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
