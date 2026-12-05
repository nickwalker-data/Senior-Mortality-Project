-- Grain: one jurisdiction x one MMWR week x one age group (weighted). National 'US' row excluded.
select
    state_code,
    week_ending_date,
    age_group,
    deaths
from {{ ref('stg_weekly_deaths') }}
where state_code != 'US'
