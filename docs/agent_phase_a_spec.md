# Spec: Text-to-SQL Agent, Phase A (plan -> write -> verify -> judge -> retry), with monitoring

Design doc (approved for build): "Text-to-SQL Agent: Design for Review".
Goal: raise Haiku 4.5 (with data notes) from 60% to 85%+ on the existing 20-question gold set,
at an average cost under $0.06 per 20 questions, and decline q11. Every run is logged
(monitoring from day one, per mentor advice).

## Ground rules
- Do NOT read, print, or edit `.env`. Check variables only with python-dotenv, printing True/False.
- Reuse `text_to_sql/run_eval.py` (import its functions). Do not change its behavior or its CSV
  format; existing tests must still pass.
- The judge never sees gold answers. Scoring against gold happens only after the loop, with the
  existing `score()`.
- Same safety as today: SELECT only, dry run first, 100 MB byte cap (`run_sql()` already does this).
- Pure logic goes in small functions with no network calls, so it can be unit tested offline.
- ruff (E/F/I/B, line length 100) and pytest must pass. No new heavy dependencies (no LangGraph);
  a plain Python loop is enough at this size.

## New file: `text_to_sql/run_agent.py`

### CLI
```
python text_to_sql/run_agent.py --model claude-haiku-4-5 --mode full --runs 3
python text_to_sql/run_agent.py --model claude-haiku-4-5 --mode plan --runs 3
python text_to_sql/run_agent.py --model claude-haiku-4-5 --mode full --ids q1,q11 --runs 1   # smoke test
```
Flags: `--model` (writer + planner), `--judge-model` (default: same as `--model`),
`--mode {plan,full}` (`plan` = planner + writer, single attempt, no verifier/judge/retry;
`full` = whole loop), `--runs N` (default 3), `--max-retries` (default 2), `--ids`, `--limit`,
`--max-tokens` (default 4000), `--eval-set`. Data notes are always on (the agent's baseline is
Haiku + notes).

### Steps (each Claude call has one narrow job)
1. **Planner** (Claude call). Input: question, schema, data notes. Output: a short plan in this
   exact form, or `CANNOT_ANSWER: <reason>`:
   ```
   COLUMNS: ...
   FILTERS: ...
   TRAPS: <which data notes apply, or none>
   STEPS: ...
   ```
   No SQL. If the plan is CANNOT_ANSWER, stop: that is the final answer for the question.
2. **Writer** (Claude call). Input: question, schema, notes, plan (and on retry: the previous SQL
   and the failure reason). Output: same reply contract as today's `SYSTEM_PROMPT` (one SELECT,
   or CANNOT_ANSWER, optional `-- NOT_AVAILABLE`). Parse with `parse_response()`.
3. **Verifier** (code, not a model). Use `run_sql()`. Fail cheaply on: parse error, dry-run or
   query error, refused statement, over byte cap, or zero rows (unless the writer flagged
   NOT_AVAILABLE). Output: pass/fail, reason, row count, `result_preview()`.
4. **Judge** (Claude call, only if the verifier passed). Input: question, plan, SQL, row count and
   result preview. Must reply with JSON only: `{"verdict": "PASS"|"FAIL", "reason": "<one
   specific reason>"}`. Rubric: right filters for the traps named in the plan, no double counting,
   plausible row count and totals, answers exactly what was asked. If the JSON can't be parsed,
   treat it as FAIL with reason "judge reply unparseable".
5. **Retry**: on verifier or judge FAIL, send the reason back to the writer. At most
   `--max-retries` retries; then return the last attempt that passed the verifier (or the last
   attempt if none did) and log `gave_up`.

### Pure functions to write (offline-testable)
- `build_planner_prompt(...)`, `build_writer_prompt(..., previous_sql=None, failure=None)`,
  `build_judge_prompt(...)`
- `parse_plan(text) -> dict` (`{"cannot_answer": bool, "reason": str, "plan": str}`)
- `parse_judge(text) -> dict` (`{"verdict": "PASS"|"FAIL", "reason": str}`; tolerant of code fences;
  anything unparseable -> FAIL)
- `verify(parsed, bq_out) -> tuple[bool, str]` (the code checks in step 3)
- `run_question(q, call_planner, call_writer, call_judge, run_sql_fn, max_retries) -> dict` - the
  loop, with the three model calls and `run_sql` passed in as functions so tests can use fakes
- `summarize(rows) -> dict` (see Monitoring)

## Monitoring (required, from day one)

### 1. Per-step trace log: `text_to_sql/results/agent_<model>_<mode>_<stamp>_trace.jsonl`
One JSON line per step, written as it happens (flush after each line):
`run_id, run_index, question_id, attempt, step (planner|writer|verifier|judge), model,
started_at (UTC ISO), latency_s, input_tokens, output_tokens, cost_usd, outcome
(ok|fail|cannot_answer|error), reason, bq_bytes_processed`. No API keys or credentials in logs.

### 2. Per-question results CSV: `..._results.csv`
Today's `CSV_FIELDS` plus: `run_index, mode, attempts, retries, final_step, gave_up,
judge_verdict, judge_agrees_with_gold (yes|no|n/a), total_cost_usd, total_latency_s,
calls`.
- `judge_agrees_with_gold`: compare the judge's final verdict with `score()`. Judge PASS + gold
  wrong = **false pass**; judge FAIL + gold right = **false fail**.

### 3. Run summary (printed, and saved as `..._summary.json`)
Per run and across runs (mean, min, max): accuracy (x/20 and %), accuracy by difficulty,
avg cost per question, total cost, avg and p95 latency per question, avg retries, error count by
step, judge false-pass rate and false-fail rate, q11 declined (yes/no).

### Cost guard
Before the first call, print an estimate: questions x runs x ~4 calls x model price, and the
number of Claude calls. Abort with a clear message if `ANTHROPIC_API_KEY` or
`GOOGLE_APPLICATION_CREDENTIALS` is missing (True/False check only).

## Tests: `tests/test_agent.py` (offline, no network)
At least these, using fake call functions and a fake `run_sql`:
1. `parse_plan` handles a normal plan and `CANNOT_ANSWER: ...`.
2. `parse_judge` handles clean JSON, fenced JSON, and garbage (-> FAIL).
3. `verify` fails on query error, on zero rows, and passes zero rows when NOT_AVAILABLE is flagged.
4. Loop: first attempt judged FAIL, second PASS -> attempts == 2, retries == 1, gave_up False.
5. Loop: always FAIL -> stops after max_retries, gave_up True, exact call counts.
6. Loop: planner CANNOT_ANSWER -> no writer, verifier or judge calls.
7. Judge prompt never contains the gold SQL or gold answer (check with a sentinel string).
8. `summarize` computes accuracy, false-pass and false-fail rates correctly on a hand-made list.
9. Trace lines contain every required field and no field named like `key`/`token` values from env.

## Build order
1. Pure functions + tests (green, ruff clean). Commit.
2. Wire up the CLI. Smoke test: `--ids q1,q11 --runs 1 --mode full` (a few cents). Show Nick the
   trace file and summary before anything bigger.
3. Only after Nick says go: the 4 experiments from the design doc, 3 runs each:
   Haiku plan mode; Haiku full mode; Sonnet full mode; plus the existing single-shot baseline
   numbers from the README (do not re-run it unless Nick asks).
4. README: add an "Agent (Phase A)" section with the results table **filled only from the actual
   summary files**, the judge false-pass rate, and one line on monitoring. Never type in numbers
   that did not come from a run.

## Out of scope (later phases)
RAG over notes (Phase B), FastAPI endpoint (Phase C), held-out questions (write 5 new ones after
the build), a different judge model experiment (flag exists; run later).
