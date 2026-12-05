with weeks as (
    select distinct week_ending_date, mmwr_year, mmwr_week
    from {{ ref('stg_weekly_deaths') }}
)
select
    week_ending_date,
    mmwr_year,
    mmwr_week,
    extract(year from week_ending_date)                                  as calendar_year,
    count(*) over (partition by mmwr_year)                               as weeks_in_year,
    count(*) over (partition by mmwr_year) >= 52                         as is_complete_year
from weeks
