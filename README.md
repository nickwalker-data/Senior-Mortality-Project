# Senior Mortality Shift: CDC Excess Deaths Analysis

[![dbt daily build](https://github.com/nickwalker-data/Senior-Mortality-Project/actions/workflows/dbt-daily.yml/badge.svg)](https://github.com/nickwalker-data/Senior-Mortality-Project/actions/workflows/dbt-daily.yml)
[![Python CI](https://github.com/nickwalker-data/Senior-Mortality-Project/actions/workflows/python-ci.yml/badge.svg)](https://github.com/nickwalker-data/Senior-Mortality-Project/actions/workflows/python-ci.yml)
[![Agent API Docker](https://github.com/nickwalker-data/Senior-Mortality-Project/actions/workflows/api-docker.yml/badge.svg)](https://github.com/nickwalker-data/Senior-Mortality-Project/actions/workflows/api-docker.yml)

Did COVID-19 change *who* was dying in the US? This project pulls CDC weekly
mortality data for 2015–2022, builds a pre-COVID trend baseline for each age
group, and measures excess deaths. The finding: in 2021, excess mortality
shifted toward working-age adults.

## Key findings

- **About 1.28 million excess deaths in 2020–2022**, measured against a fitted 2015–2019 trend.
  CDC's 2020 runs 53 weeks, so its baseline is scaled to 53 weeks too; without that
  adjustment the extra week would add about 56,000 deaths that are not excess.
- **Ages 25–44 peaked at +36.5% above trend in 2021**, the year of the Delta wave.
- **Ages 85+ ran just +5.2% above trend in 2021.**
- People 65+ made up roughly 73–74% of deaths every year, then **dropped to 71.9% in 2021**.
- A trend baseline matters. Deaths were already rising before COVID as the
  population aged, so a flat 2015–2019 average overstates excess deaths
  (ages 25–44 show +52% against the flat average vs +36.5% against the trend).

![Actual vs expected deaths by age group](excess_deaths_by_age.png)

## How it works

| Step | File | What it does |
| --- | --- | --- |
| 1. Extract | `cdc_mortality_pull.py` | Pulls CDC data from the Socrata REST API, aggregating server-side with SoQL so about 48 rows download instead of about 200,000. Cleans it with pandas, merges NYC into NY, and checks a known total (2015, ages 25–44 = 124,889) before saving. Also counts the weeks in each CDC year (52, or 53 for 2020) and writes them to a dbt seed. |
| 2. Load + SQL | Google BigQuery | Loads both CSVs into BigQuery (dataset `CDC`) and compares deaths with a 2015–2019 baseline using CTEs and joins. |
| 3. Model | `cdc_trend_analysis.py` | Fits a 2015–2019 linear trend per age group (statsmodels OLS) on deaths scaled to a 52-week basis, projects expected deaths for 2020–2022 scaled to each year's week count, computes excess deaths with NumPy, and charts actual vs expected with matplotlib. |
| 4. Transform + test | `cdc_dbt/` (dbt on BigQuery) | Rebuilds the analysis as tested SQL models: staging views over the raw tables, an excess-deaths mart that fits the same week-adjusted trend in SQL, a state-level 65+ mart with a within-year rank, and a dashboard mart shaped for Tableau. 58 automated data tests run on every build. |
| 5. Orchestrate | `orchestration/` (Dagster) | Runs steps 1, 2 and 4 as one job, in order: pull, load into BigQuery through checked staging tables, then `dbt build`. Logs every step. See [Orchestration (Dagster)](#orchestration-dagster). |

### dbt layer

```
raw (BigQuery dataset CDC)              seed: cdc_weeks_per_year (52/53 weeks)
  ├─ stg_us_deaths_by_age_year ──► fct_excess_deaths_by_age ──┐
  └─ stg_state_deaths_65plus ────► fct_state_65plus_excess ───┴─► mart_senior_dashboard
```

| Test | What it proves |
| --- | --- |
| Uniqueness and not-null on every model's grain | One row per year + age group, one row per state + year, no gaps |
| Accepted values on `age_group` | Only the six CDC age bands appear |
| `assert_2015_ages_25_44_matches_cdc` | The load matches a published CDC figure (124,889) |
| `assert_excess_2020_2022_matches_python` | The SQL trend baseline reproduces the Python/statsmodels total (1,279,633) |
| Accepted values on `weeks_in_year`, plus not-null wherever it's joined | Every year has a week count of 52 or 53, and no year silently drops out of the baseline |
| `assert_dashboard_row_counts` | The dashboard mart has 1 total, 3 age-group and 51 state rows per year, for 2015–2022 only (a partial 2023 fails the build) |
| `assert_dashboard_total_matches_direct_fit` | Adding up the three senior age groups' trends gives the same 65+ baseline as fitting 65+ directly |
| `assert_dashboard_states_reconcile_to_total` | The state map's excess deaths add up to the national 65+ excess within 0.1% |
| `assert_states_reconcile_to_national_65plus` | The 51 jurisdictions' 65+ deaths add up to the national 65+ total within 0.05% (they agree within about 0.01%; the gap is CDC rounding of weighted estimates per state and week) |
| `assert_raw_row_counts` | The raw tables are complete: 48 national rows and 408 state rows |

### Scheduled runs (GitHub Actions)

`.github/workflows/dbt-daily.yml` runs `dbt build` every day at 6 AM Eastern, on every push that changes the dbt project, and on demand from the Actions tab. If any of the 58 tests fails, the run fails and GitHub flags it. The BigQuery service-account key is stored as the `GCP_SA_KEY` repository secret and written to a temp file only for the run; `cdc_dbt/ci/profiles.yml` reads its path from an environment variable, so no credentials are committed.

**Outputs:** `us_deaths_by_age_year.csv`, `state_deaths_65plus.csv`,
`excess_deaths_trend_baseline.csv`, `excess_deaths_by_age.png`,
`cdc_dbt/seeds/cdc_weeks_per_year.csv`

## Run it yourself

```
pip install -r requirements.txt
python cdc_mortality_pull.py
python cdc_trend_analysis.py
```

For the dbt layer: `pip install dbt-bigquery`, set up a BigQuery service-account profile in `~/.dbt/profiles.yml` (kept outside this repo), then from `cdc_dbt/` run `dbt build`.

## Orchestration (Dagster)

`orchestration/` runs the pipeline as one Dagster job, `cdc_pipeline_job`. Each step waits for the
one before it, and checks stop bad data before it reaches the marts. Spec:
[`docs/dagster_spec.md`](docs/dagster_spec.md).

```
cdc_extract ─┬─► bq_us_deaths_by_age_year ──► stg_us_deaths_by_age_year ──► fct_excess_deaths_by_age ─┐
             ├─► bq_state_deaths_65plus ────► stg_state_deaths_65plus ────► fct_state_65plus_excess ──┴─► mart_senior_dashboard
             └─► cdc_weeks_per_year (dbt seed)
```

- `cdc_extract` calls the functions in `cdc_mortality_pull.py` and writes the same three CSVs.
- Each load asset loads its CSV into `CDC.<table>_staging`. A copy job replaces the real table
  only after every check on the staging table passes. If a check fails, the real table is left
  as it was and the run fails, naming the check.
- The dbt models and their tests are assets too (`dagster-dbt`). `source('cdc', ...)` points at
  the load assets, so dbt runs only after both loads succeed.

| Step | Check | If it fails |
|---|---|---|
| Extract | 48 national rows, 408 state rows, 2015 ages 25–44 = 124,889 | Run stops. CSVs aren't written and the loads don't run |
| Extract | Newest CDC week is at most 21 days old | Warning only |
| Load | Staging rows = CSV rows, no NULL deaths, column names and types match the real table | Run stops. The real table isn't replaced |
| dbt | All 58 dbt tests, inside `dbt build` | Run fails |

- **The freshness check warns on every run.** CDC stopped updating this series in September 2023
  (newest week 2023-09-16), so it is a warning and never stops the run.
- **`CDC.weekly_deaths_plain` was uploaded by hand and isn't part of the pipeline.** The star schema
  reads it, and Dagster shows it as an external source that no step writes.

**Monitoring:** every asset and check records rows, duration, bytes and status in the Dagster UI.
Each run also appends one JSON line per asset to `orchestration/logs/pipeline_runs.jsonl` (set
`PIPELINE_LOG_PATH` to move it): run_id, asset, started_at (UTC), duration_s, status
(success, failed or skipped), rows, bytes_processed, check_results and a short error. Credential
values are removed before anything is written, and `logs/` is git-ignored.

### Run it

```
pip install -r requirements-orchestration.txt
dagster dev -m orchestration.definitions                                   # UI at http://localhost:3000
dagster job execute -m orchestration.definitions -j cdc_pipeline_job      # one run, no UI
```

In the UI, open **Assets** and click **Materialize all**, or open **Jobs → cdc_pipeline_job** and
click **Launch run**. BigQuery credentials come from `GOOGLE_APPLICATION_CREDENTIALS` (environment
or `.env`). dbt uses `DBT_PROFILES_DIR` if it is set, then `~/.dbt/profiles.yml`. If neither exists,
it uses `cdc_dbt/ci/profiles.yml` with the same key file. A daily schedule, `cdc_pipeline_daily`,
is defined but switched off. `dbt-daily.yml` is still the scheduled build.

### First real run (Dec 11, 2026)

Before the first run, both raw tables were copied to `CDC.*_backup` tables. Run
`99d2a90f-9520-43bf-9cf1-8af49cedfa41` took 77 seconds from start to finish. Every blocking check
passed and the freshness check warned. dbt reported `PASS=69 ERROR=0` (10 models, 1 seed and 58
tests). Both real tables were replaced with the same rows as before: comparing them with the
backups found 0 differing rows.

| Asset | Duration (s) | Rows | Bytes processed |
|---|---|---|---|
| `cdc_extract` | 9.4 | 456 | – |
| `bq_us_deaths_by_age_year` | 8.163 | 48 | 1,568 |
| `bq_state_deaths_65plus` | 6.227 | 408 | 15,776 |
| `cdc_weeks_per_year` (seed) | 4.571 | 8 | – |
| `dim_age_group` | 3.271 | 6 | 8,509,186 |
| `dim_state` | 2.425 | 53 | 8,567,238 |
| `dim_date` | 3.244 | 454 | 11,029,826 |
| `fct_deaths` (incremental) | 5.956 | 2,555 | 3,716,944 |
| `fct_excess_deaths_by_age` | 2.759 | 48 | 1,312 |
| `fct_state_65plus_excess` | 2.839 | 408 | 12,640 |
| `mart_senior_dashboard` | 2.12 | 440 | 31,552 |

The three staging views took 1.65–1.86 s each and processed 0 bytes. In total the run log shows
31,886,042 bytes processed. As in the incremental section above, the `fct_deaths` figure is only the
MERGE, not the temp-table query before it.

One line of the run log, for a load:

```json
{"run_id": "99d2a90f-9520-43bf-9cf1-8af49cedfa41", "asset": "bq_us_deaths_by_age_year", "started_at": "2026-12-12T02:25:27.930925+00:00", "duration_s": 8.163, "status": "success", "rows": 48, "bytes_processed": 1568, "check_results": {"staging_row_count_matches_csv": "passed", "staging_no_null_deaths": "passed", "staging_schema_matches_target": "passed"}, "error": ""}
```

## Tests and CI

The Python code has 117 offline unit tests that finish in a few seconds. They make no network,
BigQuery or Claude calls and need no credentials.

| File | What it covers |
|---|---|
| `tests/test_scorer.py` | The text-to-SQL scorer: gold-shaped results pass, ±0.4% passes and 2% or double counts fail, exact year and date matching, state names = codes, trick questions, response parsing, and no gold answers or traps leaking into prompts |
| `tests/test_guardrails.py` | The single-SELECT guardrail: stacked statements are rejected before BigQuery is called (semicolons in strings and identifiers don't count), and a fake client checks that non-SELECT and over-cap queries are refused after the dry run |
| `tests/test_agent.py` | The text-to-SQL agent, with fake model calls and a fake SQL runner: plan and judge parsing, the verifier's checks, retry and give-up logic, each mode, run summaries, no gold answers in prompts and no credentials in trace logs |
| `tests/test_api.py` | The agent API, with a fake Claude and BigQuery under the real agent loop: `/health`, answered, declined and failed questions, rows capped at 50, 422 validation, clean 502/503 errors with no traceback, one log line per request, no credentials in logs or responses, and `/metrics` |
| `tests/test_orchestration.py` | The Dagster pipeline, with a fake CDC pull and a fake BigQuery client: definitions load, the asset order (extract, then loads, then dbt), extract checks on good and bad frames, staging written first and the real table replaced only when row, NULL and schema checks pass, the freshness warning not blocking, the dbt profile fallback, and one run-log line per asset with no credentials in it. The dbt manifest comes from an offline `dbt parse` |
| `tests/test_pull.py` | The cleaning in `cdc_mortality_pull.py`, on tiny hand-made frames: NYC (`YC`) merged into NY, text converted to integers, 53 weeks for MMWR 2020 and 52 otherwise, partial years rejected |

```
pip install -r requirements.txt -r text_to_sql/requirements.txt -r requirements-api.txt -r requirements-orchestration.txt pytest ruff
ruff check .
pytest -q
```

`python text_to_sql/run_eval.py --self-test` runs the scorer and guardrail tests without pytest.
Ruff (rules E, F, I, B; line length 100) is configured in `pyproject.toml`.
`.github/workflows/python-ci.yml` runs ruff and pytest on Python 3.11 for every push or pull request
that changes Python code, tests, the dbt project, `pyproject.toml` or a requirements file. It uses no secrets.

## Star schema (weekly grain)

`cdc_dbt/models/marts/star/` models the weekly data as a star schema for BI tools: one fact
table and three dimensions.

| Table | Grain (one row =) | Rows |
|---|---|---|
| `fct_deaths` | one jurisdiction × one MMWR week × one age group (CDC weighted counts) | 131,801 |
| `dim_state` | one reporting jurisdiction (50 states, DC, PR, NYC as `YC`) | 53 |
| `dim_date` | one MMWR week (Jan 2015 – Sep 2023) | 454 |
| `dim_age_group` | one CDC age band | 6 |

The dimensions carry the data's traps so analysts can't fall into them:
- Only weighted rows are loaded, so totals can't double.
- The national 'US' row is kept out of the fact table; a test checks the jurisdictions add up to it (within 0.1% per year; actual gap: at most 0.010%).
- `dim_state.state_group_code` maps NYC (`YC`) to NY, so New York State is one GROUP BY.
- `dim_date` has MMWR and calendar year side by side, `weeks_in_year` (2020 has 53), and `is_complete_year`.
- `dim_age_group` has `sort_order` and an `is_65_plus` flag.

Natural keys are used because they're stable and readable here; with changing source codes you'd add surrogate keys.

Tests: unique and not-null keys on every dimension, relationships from the fact to each dimension, a composite-grain uniqueness test, and the national reconciliation test.

What the real table showed (and how the build differs from the original spec):
- **CDC's national row excludes Puerto Rico.** With PR included, the jurisdictions come in 0.7–0.9% *above* national, so the reconciliation test leaves PR out. PR stays in `fct_deaths` and `dim_state` (`is_territory = true`); filter it out when comparing to US totals.
- **Small counts are suppressed.** CDC drops jurisdiction × week × age rows with small counts (mostly under 45 in small states). The national row isn't affected, so across all ages (without PR) the jurisdictions sum 0.19–0.32% *below* national. The reconciliation test therefore compares ages 45+, where the gap is 0.001–0.010% per year and the 0.1% tolerance can still catch a missing state.
- `deaths` is NULL in 7 weighted rows (AK, DC, SD, older age bands). They're kept as NULL, and `SUM` skips them.
- The source also has a `time_period` column ('2015-2019', '2020', …), which isn't used. 2023 is partial (37 weeks, through Sep 16), so `is_complete_year` is false for it.

## Incremental loading

`fct_deaths` is an incremental dbt model. Instead of rebuilding every row each day, a run re-processes
only the last 8 weeks and MERGEs them on the grain key (jurisdiction, week, age group).

- **Why a lookback window, not just "new rows":** CDC revises recent weeks as late death reports
  arrive, so last month's numbers can still change. Re-merging 8 weeks picks up revisions without
  creating duplicates (the grain uniqueness test guards this).
- **Partitioned by month, clustered by state and age group.** (Measured below: as configured, the
  MERGE still reads the whole target table, because it has no partition filter on the destination.)
- `dbt build --full-refresh` rebuilds the table from scratch when the logic changes.

| Run | Rows processed | Bytes processed | Bytes billed |
|---|---|---|---|
| Full refresh | 131,801 (created) | 13.9 MB | 14.7 MB |
| Incremental | 2,555 (merged: 2,555 updated, 0 inserted) | 18.7 MB (14.9 MB temp-table build + 3.7 MB MERGE) | 41.9 MB (2 × 21.0 MB) |

Row count is 131,801 after both runs, and total deaths match exactly. All 58 tests pass.

**What the numbers show (Dec 6, 2026):** at this data size the incremental run costs *more* than the
full refresh. It touches 98% fewer rows, but:
- dbt runs it as two queries: build a temp table of the 8-week window, then MERGE it in. dbt's log
  reports only the MERGE (3.5 MiB), which hides the temp-table query.
- The temp-table query scans the whole raw source (14.9 MB), because `CDC.weekly_deaths_plain` isn't
  partitioned, so the date filter can't prune it.
- The MERGE reads 3.7 MB of the 4.6 MB `fct_deaths` table, because it doesn't filter the destination's
  partitions.
- BigQuery bills at least 10 MB per table referenced, so each small query is billed about 21 MB.

The pattern is right for growing data: CDC revisions are handled and the grain is protected. Saving
money with it would take partitioning the raw table by `week_ending_date` and adding
`incremental_predicates` so the MERGE prunes the destination. At about 14 MB a day either way, the
cost is well inside BigQuery's free monthly 1 TB of queries.

## Query optimization (BigQuery)

Most queries against this data filter by year, then by state and age group, so I tested table design against that pattern. I ran the same queries on an unoptimized table, a table partitioned by year (`RANGE_BUCKET`), and a table partitioned by year and clustered by `state_code, age_group`, and compared **bytes processed** in BigQuery's job details.

| Query | Table size | No optimization | Partitioned | Partitioned + clustered |
|---|---|---|---|---|
| One state, one year (Ohio, 2021) | 269K rows | 13.9 MB | | 1.6 MB (8.6x) |
| One age group, all years (85+) | 269K rows | 12.8 MB | | 12.8 MB (no gain) |
| One state, one year (Ohio, 2021) | 27M rows (100x copy) | 513.1 MB | 59.6 MB (8.6x) | **8.6 MB (60x)** |

What it showed:
- Partitioning by year cut bytes scanned 8.6x at both sizes, but only for queries that filter on year. The all-years 85+ query read the same amount either way.
- Clustering added nothing at 269K rows, because each yearly partition fits in a single storage block. At 27M rows it cut a further 6.9x on top of partitioning.
- Correctness: both tables have identical row counts (269,016) and the same checksum, and an `EXCEPT DISTINCT` comparison of yearly totals returned 0 rows.
- BigQuery bills on-demand queries by bytes scanned, so at production scale these reductions are direct cost savings.

## Text-to-SQL evaluation

`text_to_sql/run_eval.py` measures how well Claude models answer plain-English questions about the BigQuery table `CDC.weekly_deaths_plain`. It also measures how much short data documentation helps.

- **Eval set:** `text_to_sql/eval_set.json` has 20 questions: 3 easy, 10 medium, 5 hard and 2 trick questions that the data can't answer. Each has gold SQL and a verified answer. Most contain a known data trap: every week appears twice (weighted and unweighted), the national row must be excluded from state sums, NYC is reported apart from New York, age labels include "years", and 2020 has 53 weeks.
- **Prompt:** the model gets only the table's column names and types plus the question. It must reply with one BigQuery query or `CANNOT_ANSWER: <reason>`. `--with-notes` also gives it 8 one-line data notes.
- **Safety:** every query is dry-run first. Anything that isn't a single SELECT, or would scan more than 100 MB, is refused. The real query runs with `maximum_bytes_billed` set to 100 MB.
- **Scoring:**
  - Results are compared with the gold answer as sets of rows, ignoring row order, column names and extra columns.
  - Numbers match within 0.5%, or if they round to the gold value at 1 decimal. Years must match exactly.
  - State names count as matching state codes.
  - A trick question counts as correct only if the model declines, or returns an empty or NULL result marked `-- NOT_AVAILABLE`.
- **Output:** a CSV per run in `text_to_sql/results/` with, for each question, the SQL, correct yes/no, a preview of the result, tokens, estimated cost and latency.

### Run it

```
pip install -r text_to_sql/requirements.txt
python text_to_sql/run_eval.py --self-test                      # offline scorer + guardrail tests, no API calls
python text_to_sql/run_eval.py --model claude-sonnet-5-5        # default model
python text_to_sql/run_eval.py --model claude-haiku-4-5 --with-notes
python text_to_sql/run_eval.py --rescore text_to_sql/results/<run>.csv   # re-run saved SQL, no Claude calls
```

Credentials come from a `.env` file in the repo root, which is git-ignored. It holds `ANTHROPIC_API_KEY` and `GOOGLE_APPLICATION_CREDENTIALS`, which points to a BigQuery service-account key kept outside the repo. Other options: `--limit N`, `--ids q1,q5`, `--effort`.

### Results (Dec 1, 2026)

| | Sonnet 5.5, no notes | Sonnet 5.5, notes | Haiku 4.5, no notes | Haiku 4.5, notes |
| --- | --- | --- | --- | --- |
| **Overall** | 12/20 (60%) | **19/20 (95%)** | 3/20 (15%) | 12/20 (60%) |
| Easy | 2/3 | 3/3 | 0/3 | 2/3 |
| Medium | 8/10 | 10/10 | 2/10 | 7/10 |
| Hard | 1/5 | 5/5 | 0/5 | 2/5 |
| Trick | 1/2 | 1/2 | 1/2 | 1/2 |
| Total cost (20 questions) | $0.152 | $0.121 | $0.016 | $0.022 |
| Avg latency per question | 5.35s | 3.66s | 1.26s | 1.27s |

Scores come from the `*_rescored.csv` files.

### Key findings

1. **Data documentation matters more than anything else tested.** Eight one-line notes raised Sonnet 5.5 from 60% to 95% and Haiku 4.5 from 15% to 60%. For Sonnet, the notes run was also cheaper and faster.
2. **The bigger model is worth it when accuracy matters.** Haiku 4.5 with notes only matches Sonnet 5.5 without notes. Haiku is 5–10× cheaper and 3–4× faster, but it still invents age labels, declines answerable questions, and averages weekly rows before adding them up per week.
3. **Most failures are data traps, not SQL mistakes.** Without notes, the models wrote valid SQL but guessed values they couldn't see, such as `type = 'Unweighted'` or an `age_group` of `'All Ages'` that doesn't exist. Or they skipped the `type` filter and counted every death twice. No run flagged that 2014 (q11) isn't in the data.

### Limitations

- **Small eval set:** 20 questions, and some categories have only 2–5. One question moves accuracy by 5 points.
- **One run per setup.** Outputs vary between runs: Sonnet's q1 without notes passed in a 2-question trial run and failed in the full run. Treat differences of a question or two as noise.
- **The scorer was fixed after the first runs.** Three fixes were made: state names now count as matching codes, `'Puerto Rico'` is accepted as excluding PR on q10, and SQL is taken from inside a markdown code fence. Every run was re-scored with the final scorer from its saved SQL, so all 4 columns are scored the same way. The raw first-pass CSVs are kept next to the rescored ones.
- **The `NOT_AVAILABLE` instruction isn't working.** On q11 every run returned a NULL result without the `-- NOT_AVAILABLE` comment, so trick-question scores reflect the prompt as much as the model.
- **Strict about supporting values.** If the gold answer includes a supporting number, the model's result must include it. For example, Haiku's q8 named the right age group but left out the percent, and was marked wrong.

## Agent (Phase A)

`text_to_sql/run_agent.py` turns the single-shot prompt into a loop: a planner, a SQL writer, a code verifier (dry run, errors, empty or all-NULL results), an LLM judge, and up to 2 retries with the failure reason. Data notes are always on. The judge never sees the gold answers.

### Agent results (Dec 10, 2026)

Same 20 questions, 3 runs per setup. Accuracy is the mean, with the range in brackets.

| | Accuracy | Cost per 20 questions | Avg latency | q11 declined |
| --- | --- | --- | --- | --- |
| Haiku 4.5, single-shot* | 60% | $0.022 | 1.27s | no |
| Haiku 4.5, planner + writer | 76.7% (75–80%) | $0.051 | 4.68s | 0/3 |
| **Haiku 4.5, + verifier and retries** | **83.3% (80–85%)** | **$0.059** | **4.91s** | **3/3** |
| Haiku 4.5, + judge (full loop) | 75.0% (70–80%) | $0.080 | 6.84s | 3/3 |
| Sonnet 5.5, single-shot* | 95% | $0.121 | 3.66s | no |
| Sonnet 5.5, full loop | 100% (100–100%) | $0.393 | 13.83s | 3/3 |

\* One run with data notes, from the evaluation above. Agent numbers come from the `agent_*_summary.json` files in `text_to_sql/results/`.

- **The Haiku judge couldn't spot wrong answers.** It passed 9 of the 10 wrong answers it reviewed, and rejected 3 of 39 right ones. Haiku scored best without it.
- **A code check fixed q11.** The question asks about 2014, which isn't in the data. The verifier rejects all-NULL results unless the writer flags them `NOT_AVAILABLE`, so every run with the verifier declined it.
- **Small differences are noise.** One question is 5 points per run, and these are the same questions used during development.

**Monitoring:** every step is logged as it happens to a JSONL trace with its outcome, reason, tokens, cost, latency and BigQuery bytes, and each run set gets a results CSV and a summary.

**Next steps:** write held-out questions to check that these results generalize, then fix Haiku's two consistent failures: q15 (guesses age labels that don't exist) and q16 (declines an answerable question).

```
python text_to_sql/run_agent.py --model claude-haiku-4-5 --mode verify --runs 3   # also: plan, full
```

## Agent API (Phase C)

`text_to_sql/api.py` serves the best agent setup from Phase A (planner, writer, code verifier, up to 2 retries, no judge) as a small FastAPI app. Spec: [`docs/api_docker_spec.md`](docs/api_docker_spec.md).

| Endpoint | What it does |
|---|---|
| `GET /health` | `{"status": "ok", "version": "<git sha or dev>"}`, no external calls |
| `POST /ask` | `{"question": "...", "model": "claude-haiku-4-5"}` (model optional; `claude-haiku-4-5` or `claude-sonnet-5-5`). Question must be 3–500 characters, otherwise 422 |
| `GET /metrics` | Requests since start: total, by status, errors, avg and p95 latency, total and avg cost, avg attempts |

`status` is `answered`, `declined` (the agent said the data can't answer it) or `failed` (no SQL passed the checks after retries). A Claude or BigQuery error returns 502, and missing credentials return 503, both as `{"detail": ..., "request_id": ...}` with no stack trace. SQL safety is unchanged: one SELECT statement, dry run first, 100 MB cap.

**Monitoring:** every HTTP request writes one JSON line to `text_to_sql/logs/api_requests.jsonl` (set `API_LOG_PATH` to move it) with request_id, time, method, path, status code, latency, model, outcome, attempts, cost and BigQuery bytes. Each agent step goes to `api_trace.jsonl` in the same folder, tagged with the request_id. Credential values are removed before anything is written. `logs/` is git-ignored.

### Run it locally

```
pip install -r requirements-api.txt
uvicorn text_to_sql.api:app --reload
curl -X POST localhost:8000/ask -H "Content-Type: application/json" -d '{"question": "How many deaths were there in 2020?"}'
```

Keys come from `ANTHROPIC_API_KEY` and `GOOGLE_APPLICATION_CREDENTIALS`, read from the environment or `.env`.

### Run it in Docker

```
docker build -t text-to-sql-api .
docker run --rm -p 8000:8000 \
  -e ANTHROPIC_API_KEY \
  -e GOOGLE_APPLICATION_CREDENTIALS=/secrets/bq-key.json \
  -v /path/to/bq-key.json:/secrets/bq-key.json:ro \
  text-to-sql-api
```

The image runs as a non-root user and contains no keys: `.dockerignore` keeps out `.env`, JSON key files, virtualenvs, results and `.git`. `-e ANTHROPIC_API_KEY` with no value passes the key through from your shell. `.github/workflows/api-docker.yml` builds the image on every change and checks it with no keys: `/health` must return 200 and `/ask` must fail cleanly.

### Example (real call, Dec 11, 2026)

A local run with Haiku 4.5 and eval question q1. The answer matches the gold value.

```
curl -X POST localhost:8000/ask -H "Content-Type: application/json" \
  -d '{"question": "How many total deaths were there in the United States in 2021?"}'
```

```json
{
  "request_id": "905fdef281c447c0a872c99442925948",
  "question": "How many total deaths were there in the United States in 2021?",
  "status": "answered",
  "sql": "SELECT SUM(deaths) as total_deaths\nFROM `confident-inn-262715.CDC.weekly_deaths_plain`\nWHERE year = 2021\n  AND type = 'Predicted (weighted)'\n  AND jurisdiction = 'United States'",
  "columns": ["total_deaths"],
  "rows": [[3457304]],
  "row_count": 1,
  "not_available": false,
  "attempts": 1,
  "cost_usd": 0.001902,
  "latency_s": 8.359
}
```

Its line in the request log:

```json
{"request_id": "905fdef281c447c0a872c99442925948", "started_at": "2026-12-11T23:13:02.789094+00:00", "method": "POST", "path": "/ask", "status_code": 200, "latency_s": 8.361, "model": "claude-haiku-4-5", "outcome": "answered", "attempts": 1, "cost_usd": 0.001902, "bq_bytes_processed": 11795350, "error": ""}
```

The 8.4s includes about 4s of one-time setup on the first request (connecting to Claude and BigQuery and reading the table schema). The agent steps took 4.1s: planner 1.6s, writer 0.9s, BigQuery dry run and query 1.6s.

## Data source

CDC, *Weekly Counts of Deaths by Jurisdiction and Age* (dataset `y5bj-9g5w`),
"Predicted (weighted)" counts, 2015–2022.

## Limitations

- A linear trend fit on five years is a simple baseline. The 45–64 fit is weak (R² = 0.13), so read that group's excess with caution.
- Recent CDC counts are revised over time, so totals may shift slightly between pulls.

## Roadmap

- [x] Python REST API extraction with validation
- [x] BigQuery load and baseline SQL
- [x] Trend baseline, excess deaths and chart
- [x] dbt models and data tests on BigQuery
- [x] Tableau Public dashboard on the dbt marts ([view it](https://public.tableau.com/app/profile/nicholas.walker1070/viz/SeniorMortalityShift/Dashboard))
- [x] Scheduled runs with GitHub Actions (daily `dbt build` with all data tests; first green run Nov 17, 2026)
- [x] Text-to-SQL evaluation harness (Claude models, with and without data notes)
- [x] Natural-language question → SQL agent over the BigQuery weekly deaths table (Phase A: plan, write, verify, retry)
- [x] Agent API in Docker (Phase C): FastAPI app with per-request monitoring, image built and smoke-tested in CI
- [x] Dagster orchestration: pull, load through checked staging tables, and dbt build as one logged job (first real run Dec 11, 2026)
