# Star schema spec (gap work, Dec 2026)

Goal: add a small star schema to `cdc_dbt/` at weekly grain, built from the raw BigQuery table
`CDC.weekly_deaths_plain` (columns used: `jurisdiction`, `state_code`, `week_ending_date`, `year`,
`week`, `age_group`, `type`, `deaths`). Keep every existing model and test untouched.

Instructions for Claude Code:
1. `git pull` first. Read this file, then the existing `cdc_dbt/models/staging/_sources.yml`.
2. Before writing SQL, check the real table: column names and types, distinct `type` values,
   distinct `age_group` values, distinct `state_code` values, min/max `year`, and whether
   `deaths` has NULLs (CDC suppresses small counts). If anything differs from this spec, adapt
   the SQL and note the difference in the README section. Print only counts and values, never
   credentials. Never read or print `.env`.
3. Create the files below, run `dbt build --select +fct_deaths+ dim_state dim_date dim_age_group`
   from `cdc_dbt/`, fix any failures, then run the full `dbt build` so all existing tests still pass.
4. Commit on `main` with message "Add weekly star schema: fct_deaths + 3 dimensions with grain docs and tests" and push.
   The daily GitHub Actions build will then run the new tests too.
5. Report: row counts of each new table, the national reconciliation gap (%), and the test count
   (was 43).

## Design

```
                 dim_date (week_ending_date)
                        |
dim_state (state_code) — fct_deaths — dim_age_group (age_group)
```

| Table | Grain (one row =) | Key |
|---|---|---|
| `fct_deaths` | one jurisdiction × one MMWR week × one age group, weighted counts only | (`state_code`, `week_ending_date`, `age_group`) |
| `dim_state` | one reporting jurisdiction (50 states, DC, PR, and NYC as `YC`); national 'US' row excluded | `state_code` |
| `dim_date` | one MMWR week | `week_ending_date` |
| `dim_age_group` | one CDC age band | `age_group` |

Design decisions (keep these in the README write-up):
- Only `type = 'Predicted (weighted)'` is loaded. Loading both types would double every total.
- The national 'US' row is NOT in the fact table: it's a pre-added total, and mixing totals with
  detail rows invites double counting. A test checks the jurisdictions add up to CDC's national row.
- NYC (`YC`) stays its own jurisdiction (that's the source grain). `dim_state.state_group_code`
  maps YC to NY so New York State = NY + YC in one GROUP BY.
- `dim_date` carries both `mmwr_year` and `calendar_year` (week ending 2021-01-02 is MMWR 2020),
  plus `weeks_in_year` (52, or 53 for 2020) and `is_complete_year` (latest partial year = false).
- `dim_age_group` carries `sort_order` (charts in age order) and `is_65_plus` (one flag instead of
  listing three bands every time).
- Natural keys are used because they're stable and readable here; with changing source codes
  you'd add surrogate keys.

## Files

### Add to `cdc_dbt/models/staging/_sources.yml` (under the existing `cdc` source's `tables:`)
```yaml
      - name: weekly_deaths_plain
        description: "CDC weekly deaths by jurisdiction, week and age group (y5bj-9g5w), both weighted and unweighted rows."
```

### `cdc_dbt/models/staging/stg_weekly_deaths.sql`
```sql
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
```

### `cdc_dbt/models/marts/star/dim_state.sql`
```sql
select distinct
    state_code,
    jurisdiction                                        as state_name,
    case when state_code = 'YC' then 'NY' else state_code end as state_group_code,
    state_code = 'PR'                                   as is_territory,
    state_code = 'YC'                                   as is_sub_state_area
from {{ ref('stg_weekly_deaths') }}
where state_code != 'US'
```

### `cdc_dbt/models/marts/star/dim_date.sql`
```sql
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
```

### `cdc_dbt/models/marts/star/dim_age_group.sql`
```sql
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
```

### `cdc_dbt/models/marts/star/fct_deaths.sql`
```sql
-- Grain: one jurisdiction x one MMWR week x one age group (weighted). National 'US' row excluded.
select
    state_code,
    week_ending_date,
    age_group,
    deaths
from {{ ref('stg_weekly_deaths') }}
where state_code != 'US'
```

### `cdc_dbt/models/marts/star/_star.yml`
```yaml
version: 2

models:
  - name: fct_deaths
    description: "Grain: one jurisdiction x one MMWR week x one age group, CDC 'Predicted (weighted)' counts. National 'US' row excluded (see assert_star_reconciles_to_national)."
    columns:
      - name: state_code
        tests:
          - not_null
          - relationships: {to: ref('dim_state'), field: state_code}
      - name: week_ending_date
        tests:
          - not_null
          - relationships: {to: ref('dim_date'), field: week_ending_date}
      - name: age_group
        tests:
          - not_null
          - relationships: {to: ref('dim_age_group'), field: age_group}

  - name: dim_state
    description: "Grain: one reporting jurisdiction. YC (NYC) maps to NY through state_group_code."
    columns:
      - name: state_code
        tests: [unique, not_null]

  - name: dim_date
    description: "Grain: one MMWR week. mmwr_year can differ from calendar_year; weeks_in_year is 52 or 53."
    columns:
      - name: week_ending_date
        tests: [unique, not_null]

  - name: dim_age_group
    description: "Grain: one CDC age band, with sort_order and an is_65_plus flag."
    columns:
      - name: age_group
        tests:
          - unique
          - not_null
          - accepted_values:
              values: ['Under 25 years', '25-44 years', '45-64 years', '65-74 years', '75-84 years', '85 years and older']
```

### `cdc_dbt/tests/assert_fct_deaths_grain_unique.sql`
```sql
-- Fails if any jurisdiction x week x age group appears more than once (e.g. both types loaded).
select state_code, week_ending_date, age_group, count(*) as n
from {{ ref('fct_deaths') }}
group by 1, 2, 3
having count(*) > 1
```

### `cdc_dbt/tests/assert_star_reconciles_to_national.sql`
```sql
-- Jurisdictions should add up to CDC's national row within 0.1% per complete MMWR year.
with star as (
    select d.mmwr_year, sum(f.deaths) as star_total
    from {{ ref('fct_deaths') }} f
    join {{ ref('dim_date') }} d using (week_ending_date)
    where d.is_complete_year
    group by 1
),
national as (
    select mmwr_year, sum(deaths) as us_total
    from {{ ref('stg_weekly_deaths') }}
    where state_code = 'US'
    group by 1
)
select s.mmwr_year, s.star_total, n.us_total,
       abs(s.star_total - n.us_total) / n.us_total as pct_gap
from star s
join national n using (mmwr_year)
where abs(s.star_total - n.us_total) / n.us_total > 0.001
```

## README section to add (before "## Query optimization (BigQuery)")

```markdown
## Star schema (weekly grain)

`cdc_dbt/models/marts/star/` models the weekly data as a star schema for BI tools: one fact
table and three dimensions.

| Table | Grain (one row =) |
|---|---|
| `fct_deaths` | one jurisdiction × one MMWR week × one age group (CDC weighted counts) |
| `dim_state` | one reporting jurisdiction (50 states, DC, PR, NYC as `YC`) |
| `dim_date` | one MMWR week |
| `dim_age_group` | one CDC age band |

The dimensions carry the data's traps so analysts can't fall into them:
- Only weighted rows are loaded, so totals can't double.
- The national 'US' row is kept out of the fact table; a test checks the jurisdictions add up to it (within 0.1% per year; actual gap: X%).
- `dim_state.state_group_code` maps NYC (`YC`) to NY, so New York State is one GROUP BY.
- `dim_date` has MMWR and calendar year side by side, `weeks_in_year` (2020 has 53), and `is_complete_year`.
- `dim_age_group` has `sort_order` and an `is_65_plus` flag.

Tests: unique and not-null keys on every dimension, relationships from the fact to each dimension, a composite-grain uniqueness test, and the national reconciliation test.
```
(Fill in the real gap and row counts after the build. Update the "43 automated data tests" count
everywhere in the README to the new total.)
