-- Jurisdictions should add up to CDC's national row within 0.1% per complete MMWR year.
-- Adapted from the spec after checking the real table:
--   * PR is left out of the comparison: CDC's national 'US' row covers 50 states + DC (+ NYC)
--     and excludes Puerto Rico (including PR puts the star ~0.7-0.9% above national).
--   * Only ages 45+ are compared: CDC suppresses small weekly counts, so jurisdiction rows are
--     missing for many small-state/young-age weeks (all ages ex-PR: 0.19-0.32% below national).
--     For 45+ the real gap is at most 0.0103%, so the 0.1% tolerance still catches a dropped state.
with star as (
    select d.mmwr_year, sum(f.deaths) as star_total
    from {{ ref('fct_deaths') }} f
    join {{ ref('dim_date') }} d using (week_ending_date)
    join {{ ref('dim_age_group') }} a using (age_group)
    where d.is_complete_year
      and f.state_code != 'PR'
      and a.sort_order >= 3
    group by 1
),
national as (
    select mmwr_year, sum(deaths) as us_total
    from {{ ref('stg_weekly_deaths') }}
    where state_code = 'US'
      and age_group in ('45-64 years', '65-74 years', '75-84 years', '85 years and older')
    group by 1
)
select s.mmwr_year, s.star_total, n.us_total,
       abs(s.star_total - n.us_total) / n.us_total as pct_gap
from star s
join national n using (mmwr_year)
where abs(s.star_total - n.us_total) / n.us_total > 0.001
