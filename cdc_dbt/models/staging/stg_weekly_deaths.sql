-- One row per jurisdiction x week x age group, weighted counts only.
select
    state_code,
    jurisdiction,
    week_ending_date,
    year      as mmwr_year,
    week      as mmwr_week,
    age_group,
    deaths
from {{ source('cdc', 'weekly_deaths_plain') }}
where type = 'Predicted (weighted)'
