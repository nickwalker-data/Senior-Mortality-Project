-- Fails if any jurisdiction x week x age group appears more than once (e.g. both types loaded).
select state_code, week_ending_date, age_group, count(*) as n
from {{ ref('fct_deaths') }}
group by 1, 2, 3
having count(*) > 1
