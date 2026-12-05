select distinct
    state_code,
    jurisdiction                                        as state_name,
    case when state_code = 'YC' then 'NY' else state_code end as state_group_code,
    state_code = 'PR'                                   as is_territory,
    state_code = 'YC'                                   as is_sub_state_area
from {{ ref('stg_weekly_deaths') }}
where state_code != 'US'
