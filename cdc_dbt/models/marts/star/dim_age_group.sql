select distinct
    age_group,
    case age_group
        when 'Under 25 years'     then 1
        when '25-44 years'        then 2
        when '45-64 years'        then 3
        when '65-74 years'        then 4
        when '75-84 years'        then 5
        when '85 years and older' then 6
    end                                                              as sort_order,
    age_group in ('65-74 years', '75-84 years', '85 years and older') as is_65_plus
from {{ ref('stg_weekly_deaths') }}
