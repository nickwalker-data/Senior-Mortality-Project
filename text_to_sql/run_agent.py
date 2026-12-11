"""Text-to-SQL agent, Phase A: plan -> write -> verify -> judge -> retry.

Spec: docs/agent_phase_a_spec.md. run_question() takes the three model calls and the SQL
runner as arguments, so tests pass in fakes; only run_agent() connects to Claude and
BigQuery. Each run writes a per-step trace, a results CSV and a summary to results/.

Usage:
    python text_to_sql/run_agent.py --model claude-haiku-4-5 --mode full --runs 3
    python text_to_sql/run_agent.py --mode plan --runs 3
    python text_to_sql/run_agent.py --mode verify --runs 3              # no judge
    python text_to_sql/run_agent.py --mode full --ids q1,q11 --runs 1   # smoke test

The gold answers stay out of the loop by construction: run_question() hands the model
calls the question text, never the eval-set entry. Scoring happens after the loop.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import math
import os
import re
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, TextIO

from run_eval import (
    CSV_FIELDS,
    EVAL_SET_PATH,
    RESULTS_DIR,
    SYSTEM_PROMPT,
    ask_claude,
    build_user_prompt,
    estimate_cost,
    fetch_schema,
    load_env,
    parse_response,
    result_is_empty_or_null,
    result_preview,
    run_sql,
    score,
)

Schema = list[tuple[str, str]]

TRACE_FIELDS = ["run_id", "run_index", "question_id", "attempt", "step", "model", "started_at",
                "latency_s", "input_tokens", "output_tokens", "cost_usd", "outcome", "reason",
                "bq_bytes_processed"]

# Values of these variables are scrubbed from anything written to the trace log.
SECRET_ENV_VARS = ("ANTHROPIC_API_KEY", "GOOGLE_APPLICATION_CREDENTIALS")

# The writer uses run_eval.SYSTEM_PROMPT, so its reply contract matches the baseline's.
PLANNER_SYSTEM_PROMPT = """\
You plan BigQuery queries over a single table. You do not write SQL.

Reply with exactly one of the following, and nothing else:
1. A short plan in this exact form:
COLUMNS: <columns needed>
FILTERS: <filters needed, with exact values where the data notes give them>
TRAPS: <which data notes apply, or none>
STEPS: <how to get from the rows to the answer>
2. CANNOT_ANSWER: <short reason> - if the table does not contain the data needed to \
answer the question."""

JUDGE_SYSTEM_PROMPT = """\
You review a BigQuery query and its result before the answer is released. PASS it only if \
every check holds:
- The SQL has the right filters for every trap named in the plan.
- Nothing is double counted.
- The row count and totals are plausible.
- The result answers exactly what was asked, no more and no less.

Reply with JSON only, no markdown and no other text:
{"verdict": "PASS" or "FAIL", "reason": "<one specific reason>"}"""


# --------------------------------------------------------------------------- prompts

def build_planner_prompt(table: str, schema: Schema, question: str,
                         notes: list[str] | None) -> str:
    return build_user_prompt(table, schema, question, notes)


def build_writer_prompt(table: str, schema: Schema, question: str, notes: list[str] | None,
                        plan: str, previous_sql: str | None = None,
                        failure: str | None = None) -> str:
    parts = [build_user_prompt(table, schema, question, notes), f"Plan:\n{plan}"]
    if previous_sql:
        parts.append(f"Your previous SQL:\n{previous_sql}")
    if failure:
        parts.append(f"The previous attempt was rejected: {failure}\nFix this problem.")
    return "\n\n".join(parts)


def build_judge_prompt(question: str, plan: str, sql: str, row_count: int, preview: str) -> str:
    return "\n\n".join([
        f"Question: {question}",
        f"Plan:\n{plan}",
        f"SQL:\n{sql}",
        f"Result row count: {row_count}",
        f"Result preview (first rows only, may be cut off):\n{preview}",
    ])


# --------------------------------------------------------------------------- parsing

_PLAN_CANNOT_RE = re.compile(r"^[ \t]*CANNOT_ANSWER[ \t]*:?[ \t]*(.*)", re.I | re.M | re.S)
_PLAN_SECTION_RE = re.compile(r"^[ \t]*(COLUMNS|FILTERS|TRAPS|STEPS)[ \t]*:", re.I | re.M)
_FENCED_RE = re.compile(r"```[a-zA-Z]*\s*(.*?)\s*```", re.S)


def parse_plan(text: str) -> dict:
    """Read the planner's reply as a plan or a refusal.

    CANNOT_ANSWER counts only if it comes before any plan section, so a plan that
    mentions it in passing still goes to the writer (which can decline too).
    """
    full = text.strip()
    cannot = _PLAN_CANNOT_RE.search(full)
    section = _PLAN_SECTION_RE.search(full)
    if cannot and (section is None or cannot.start() < section.start()):
        return {"cannot_answer": True, "reason": cannot.group(1).strip(), "plan": ""}
    return {"cannot_answer": False, "reason": "", "plan": full}


def parse_judge(text: str) -> dict:
    """Read the judge's JSON verdict. Anything unclear is a FAIL, never a PASS."""
    unparseable = {"verdict": "FAIL", "reason": "judge reply unparseable"}
    fenced = _FENCED_RE.search(text)
    try:
        data = json.loads(fenced.group(1) if fenced else text)
    except ValueError:
        return unparseable
    if not isinstance(data, dict):
        return unparseable
    verdict = str(data.get("verdict", "")).strip().upper()
    if verdict not in ("PASS", "FAIL"):
        return unparseable
    return {"verdict": verdict, "reason": str(data.get("reason") or "no reason given").strip()}


# --------------------------------------------------------------------------- verifier

def verify(parsed: dict, bq_out: dict) -> tuple[bool, str]:
    """Cheap code checks on one attempt, given run_sql()'s output.

    run_sql() reports dry-run and query errors, refused statements and the byte cap
    through bq_out["error"].
    """
    if parsed["type"] == "cannot_answer":
        return True, "declined"
    if parsed["type"] != "sql" or not parsed["sql"]:
        return False, "parse error: no SQL in the reply"
    if bq_out["error"]:
        return False, bq_out["error"]
    if bq_out["rows"] is None:
        return False, "query returned no result"
    if result_is_empty_or_null(bq_out["rows"]):
        # SUM() over no matching rows gives one NULL row, so it gets the same check.
        found = "only NULL values" if bq_out["rows"] else "zero rows"
        if parsed["not_available"]:
            return True, f"{found}, flagged NOT_AVAILABLE"
        return False, f"query returned {found}"
    return True, "ok"


# --------------------------------------------------------------------------- loop

def _no_result() -> dict:
    return {"rows": None, "error": "", "bytes_processed": None, "bq_latency_s": None}


def _error_parsed() -> dict:
    return {"type": "error", "sql": "", "reason": "", "not_available": False}


def run_question(q: dict, call_planner: Callable[..., dict], call_writer: Callable[..., dict],
                 call_judge: Callable[..., dict] | None, run_sql_fn: Callable[[str], dict],
                 max_retries: int, on_step: Callable[[dict], None] | None = None,
                 use_verifier: bool = True) -> dict:
    """Answer one question. Returns the chosen attempt plus loop statistics.

    Model calls return ask_claude()-shaped dicts (text, input_tokens, output_tokens, error):
        call_planner(question)
        call_writer(question, plan, previous_sql, failure)
        call_judge(question, plan, sql, row_count, preview)
    call_judge=None is verify mode: the first attempt that passes the verifier is final.
    use_verifier=False is plan mode: one attempt, SQL run once, no verifier, judge or retry.
    An empty or all-NULL result the writer flagged NOT_AVAILABLE is a decline: it is final,
    and skips the judge, which would only see an implausible blank.
    on_step receives each step's event as soon as the step ends, for the trace log.
    """
    question = q["question"]  # the only part of q the models may see
    steps: list[dict] = []

    def record(step: str, attempt: int, started_at: str, t0: float, outcome: str, reason: str,
               reply: dict | None = None, bq_bytes: int | None = None) -> None:
        event = {
            "attempt": attempt, "step": step, "started_at": started_at,
            "latency_s": round(time.perf_counter() - t0, 3),
            "input_tokens": reply["input_tokens"] if reply else 0,
            "output_tokens": reply["output_tokens"] if reply else 0,
            "outcome": outcome, "reason": reason, "bq_bytes_processed": bq_bytes,
        }
        steps.append(event)
        if on_step:
            on_step(event)

    def finish(parsed: dict, bq_out: dict, attempts: int, plan: str = "", verdict: str = "",
               judge_reason: str = "", gave_up: bool = False, error: str = "",
               not_available_skip: bool = False) -> dict:
        return {
            "parsed": parsed, "bq_out": bq_out, "plan": plan, "attempts": attempts,
            "retries": max(attempts - 1, 0), "final_step": steps[-1]["step"],
            "gave_up": gave_up, "judge_verdict": verdict, "judge_reason": judge_reason,
            "error": error or bq_out["error"], "not_available_skip": not_available_skip,
            "steps": steps,
        }

    started, t0 = _utc_now(), time.perf_counter()
    reply = call_planner(question)
    if reply["error"]:
        record("planner", 0, started, t0, "error", reply["error"], reply)
        return finish(_error_parsed(), _no_result(), 0, error=reply["error"])
    planned = parse_plan(reply["text"])
    if planned["cannot_answer"]:
        record("planner", 0, started, t0, "cannot_answer", planned["reason"], reply)
        parsed = {"type": "cannot_answer", "sql": "", "reason": planned["reason"],
                  "not_available": False}
        return finish(parsed, _no_result(), 0)
    record("planner", 0, started, t0, "ok", "", reply)
    plan = planned["plan"]

    previous_sql: str | None = None
    failure: str | None = None
    last: dict = {}      # the most recent attempt
    verified: dict = {}  # the most recent attempt that passed the verifier
    max_attempts = max_retries + 1 if use_verifier else 1

    for attempt in range(1, max_attempts + 1):
        started, t0 = _utc_now(), time.perf_counter()
        reply = call_writer(question, plan, previous_sql, failure)
        if reply["error"]:
            # The call failed, not the SQL: keep the earlier feedback for the next attempt.
            record("writer", attempt, started, t0, "error", reply["error"], reply)
            last = {"parsed": _error_parsed(), "bq_out": _no_result(), "error": reply["error"]}
            continue
        parsed = parse_response(reply["text"])
        if parsed["type"] == "cannot_answer":
            record("writer", attempt, started, t0, "cannot_answer", parsed["reason"], reply)
            return finish(parsed, _no_result(), attempt, plan)
        record("writer", attempt, started, t0, "ok", "", reply)

        started, t0 = _utc_now(), time.perf_counter()
        bq_out = run_sql_fn(parsed["sql"]) if parsed["sql"] else _no_result()
        last = {"parsed": parsed, "bq_out": bq_out}
        if not use_verifier:
            return finish(parsed, bq_out, attempt, plan)

        passed, reason = verify(parsed, bq_out)
        record("verifier", attempt, started, t0, "ok" if passed else "fail", reason,
               bq_bytes=bq_out["bytes_processed"])
        if passed and parsed["not_available"] and result_is_empty_or_null(bq_out["rows"]):
            return finish(parsed, bq_out, attempt, plan, not_available_skip=True)
        if passed and call_judge is None:
            return finish(parsed, bq_out, attempt, plan)
        if passed:
            started, t0 = _utc_now(), time.perf_counter()
            reply = call_judge(question, plan, parsed["sql"], len(bq_out["rows"]),
                               result_preview(bq_out["rows"]))
            judged = ({"verdict": "FAIL", "reason": f"judge call failed: {reply['error']}"}
                      if reply["error"] else parse_judge(reply["text"]))
            verdict, reason = judged["verdict"], judged["reason"]
            outcome = "error" if reply["error"] else "ok" if verdict == "PASS" else "fail"
            record("judge", attempt, started, t0, outcome, reason, reply)
            verified = {**last, "verdict": verdict, "judge_reason": reason}
            if verdict == "PASS":
                return finish(**verified, attempts=attempt, plan=plan)
        previous_sql, failure = parsed["sql"], reason

    return finish(**(verified or last), attempts=max_attempts, plan=plan,
                  gave_up=use_verifier)


# --------------------------------------------------------------------------- monitoring

def _utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def redact(text: str) -> str:
    """Remove credential values from text that is about to be logged."""
    for var in SECRET_ENV_VARS:
        value = os.environ.get(var)
        if value:
            text = text.replace(value, f"[{var}]")
    return text


def trace_record(event: dict, run_id: str, run_index: int, question_id: str, model: str) -> dict:
    """One trace-log line. model is "" for the verifier, which is code."""
    cost = estimate_cost(model, event["input_tokens"], event["output_tokens"]) if model else 0.0
    values = {**event, "run_id": run_id, "run_index": run_index, "question_id": question_id,
              "model": model, "cost_usd": cost, "reason": redact(event["reason"])}
    return {field: values[field] for field in TRACE_FIELDS}


def write_trace_line(f: TextIO, record: dict) -> None:
    f.write(json.dumps(record) + "\n")
    f.flush()


def judge_agrees_with_gold(verdict: str, correct: bool) -> str:
    """yes/no, or n/a when the judge never ruled on the returned attempt."""
    if verdict not in ("PASS", "FAIL"):
        return "n/a"
    return "yes" if (verdict == "PASS") == correct else "no"


def _mean(values: list[float]) -> float | None:
    return sum(values) / len(values) if values else None


def _p95(values: list[float]) -> float | None:
    """Nearest-rank 95th percentile."""
    return sorted(values)[math.ceil(0.95 * len(values)) - 1] if values else None


def _summarize_run(run_index: Any, rows: list[dict]) -> dict:
    def is_correct(r: dict) -> bool:
        return r["correct"] == "yes"

    by_difficulty: dict[str, dict] = {}
    errors: dict[str, int] = {}
    for r in rows:
        d = by_difficulty.setdefault(r["difficulty"], {"correct": 0, "total": 0})
        d["correct"] += is_correct(r)
        d["total"] += 1
        for step, count in r.get("errors_by_step", {}).items():
            errors[step] = errors.get(step, 0) + count
    for d in by_difficulty.values():
        d["accuracy"] = d["correct"] / d["total"]

    costs = [r["total_cost_usd"] for r in rows if r["total_cost_usd"] not in ("", None)]
    latencies = [r["total_latency_s"] for r in rows]
    judged = [r for r in rows if r["judge_verdict"] in ("PASS", "FAIL")]
    wrong = [r for r in judged if not is_correct(r)]
    right = [r for r in judged if is_correct(r)]
    false_passes = sum(r["judge_verdict"] == "PASS" for r in wrong)
    false_fails = sum(r["judge_verdict"] == "FAIL" for r in right)
    n_correct = sum(is_correct(r) for r in rows)
    skips = [r for r in rows if r.get("not_available_skip")]
    q11 = [r for r in rows if r["id"] == "q11"]
    return {
        "run_index": run_index, "questions": len(rows), "correct": n_correct,
        "accuracy": n_correct / len(rows), "accuracy_by_difficulty": by_difficulty,
        "avg_cost_usd": _mean(costs), "total_cost_usd": sum(costs) if costs else None,
        "avg_latency_s": _mean(latencies), "p95_latency_s": _p95(latencies),
        "avg_retries": _mean([r["retries"] for r in rows]),
        "gave_up": sum(bool(r["gave_up"]) for r in rows),
        "errors_by_step": errors,
        "judged_wrong": len(wrong), "false_passes": false_passes,
        "false_pass_rate": false_passes / len(wrong) if wrong else None,
        "judged_right": len(right), "false_fails": false_fails,
        "false_fail_rate": false_fails / len(right) if right else None,
        # Flagged empty results accepted without the judge. A wrong one means the writer
        # used the flag on a question the data can answer.
        "not_available_skips": len(skips),
        "not_available_skips_wrong": sum(not is_correct(r) for r in skips),
        # score() marks the trick question correct only if it was declined or flagged.
        "q11_declined": is_correct(q11[0]) if q11 else None,
    }


ACROSS_RUN_METRICS = ("correct", "accuracy", "avg_cost_usd", "total_cost_usd", "avg_latency_s",
                      "p95_latency_s", "avg_retries", "false_pass_rate", "false_fail_rate")


def summarize(rows: list[dict]) -> dict:
    """Per-run metrics, plus mean/min/max of each across runs.

    False-pass rate: of the gold-wrong answers the judge ruled on, the share it passed.
    False-fail rate: of the gold-right answers it ruled on, the share it failed.
    A rate with nothing to divide by is None, and is left out of the across-run figures.
    Rows use the results-CSV fields, plus optional errors_by_step ({step: count}) and
    not_available_skip (bool).
    """
    by_run: dict[Any, list[dict]] = {}
    for r in rows:
        by_run.setdefault(r["run_index"], []).append(r)
    runs = [_summarize_run(i, by_run[i]) for i in sorted(by_run)]

    def spread(values: list) -> dict:
        present = [v for v in values if v is not None]
        return {"mean": _mean(present), "min": min(present, default=None),
                "max": max(present, default=None)}

    errors: dict[str, int] = {}
    for run in runs:
        for step, count in run["errors_by_step"].items():
            errors[step] = errors.get(step, 0) + count
    q11 = [run["q11_declined"] for run in runs if run["q11_declined"] is not None]
    across: dict[str, Any] = {m: spread([run[m] for run in runs]) for m in ACROSS_RUN_METRICS}
    across["accuracy_by_difficulty"] = {
        d: spread([run["accuracy_by_difficulty"][d]["accuracy"] for run in runs
                   if d in run["accuracy_by_difficulty"]])
        for d in sorted({r["difficulty"] for r in rows})}
    across["errors_by_step"] = errors
    for key in ("not_available_skips", "not_available_skips_wrong"):
        across[key] = sum(run[key] for run in runs)
    across["q11_declined_runs"] = f"{sum(q11)}/{len(q11)}" if q11 else None
    return {"runs": runs, "across_runs": across}


# --------------------------------------------------------------------------- live run

RESULT_FIELDS = [*CSV_FIELDS, "run_index", "mode", "attempts", "retries", "final_step", "gave_up",
                 "judge_verdict", "judge_agrees_with_gold", "total_cost_usd", "total_latency_s",
                 "calls"]

# For the up-front estimate only. The single-shot baseline averages about 470 tokens in and
# 125 out per call; planner, retry and judge prompts carry more.
EST_INPUT_TOKENS = 700
EST_OUTPUT_TOKENS = 200


def estimate_run(n_questions: int, runs: int, mode: str, model: str, judge_model: str,
                 max_retries: int) -> dict:
    """Expected calls and cost (plan, write, judge in full mode, plus one spare if the mode
    can retry), and the most calls the settings allow."""
    per_question = {model: 2} if mode == "plan" else {model: 3}
    if mode == "full":
        per_question[judge_model] = per_question.get(judge_model, 0) + 1
    n = n_questions * runs
    costs = [estimate_cost(m, EST_INPUT_TOKENS, EST_OUTPUT_TOKENS) for m in per_question]
    cost = None if None in costs else n * sum(
        c * k for c, k in zip(costs, per_question.values(), strict=True))
    calls_per_attempt = 2 if mode == "full" else 1
    worst = 1 + calls_per_attempt * (1 if mode == "plan" else max_retries + 1)
    return {"calls": n * sum(per_question.values()), "max_calls": n * worst, "cost_usd": cost}


def make_result_row(q: dict, out: dict, run_index: int, mode: str, models: dict[str, str],
                    total_latency_s: float) -> dict:
    """Score a finished question against gold and flatten it to one results-CSV row."""
    parsed, bq_out = out["parsed"], out["bq_out"]
    if parsed["type"] == "error":
        correct, reason = False, "no usable model reply"
    else:
        correct, reason = score(q, parsed, bq_out["rows"])
    calls = [s for s in out["steps"] if s["step"] != "verifier"]
    costs = [estimate_cost(models[s["step"]], s["input_tokens"], s["output_tokens"])
             for s in calls]
    total_cost = "" if None in costs else round(sum(costs), 6)
    errors: dict[str, int] = {}
    for s in out["steps"]:
        if s["outcome"] == "error":
            errors[s["step"]] = errors.get(s["step"], 0) + 1
    return {
        "id": q["id"], "difficulty": q["difficulty"], "question": q["question"],
        "response_type": parsed["type"], "generated_sql": parsed["sql"] or parsed["reason"],
        "correct": "yes" if correct else "no", "score_reason": reason,
        "error": redact(out["error"]), "result_preview": result_preview(bq_out["rows"]),
        "input_tokens": sum(s["input_tokens"] for s in calls),
        "output_tokens": sum(s["output_tokens"] for s in calls),
        "cost_usd": total_cost, "latency_s": round(sum(s["latency_s"] for s in calls), 3),
        "bq_latency_s": bq_out["bq_latency_s"], "bq_bytes_processed": bq_out["bytes_processed"],
        "run_index": run_index, "mode": mode, "attempts": out["attempts"],
        "retries": out["retries"], "final_step": out["final_step"], "gave_up": out["gave_up"],
        "judge_verdict": out["judge_verdict"],
        "judge_agrees_with_gold": judge_agrees_with_gold(out["judge_verdict"], correct),
        "total_cost_usd": total_cost, "total_latency_s": round(total_latency_s, 3),
        "calls": len(calls),
        # For summarize(); not CSV columns.
        "errors_by_step": errors, "not_available_skip": out["not_available_skip"],
    }


def run_batch(questions: list[dict], runs: int, mode: str, models: dict[str, str],
              callers: dict[str, Callable[..., dict]], run_sql_fn: Callable[[str], dict],
              max_retries: int, out_dir: Path, run_id: str) -> dict:
    """Run every question `runs` times, writing the trace, results CSV and summary."""
    trace_path = out_dir / f"{run_id}_trace.jsonl"
    rows = []
    with (trace_path.open("w", encoding="utf-8") as trace,
          (out_dir / f"{run_id}_results.csv").open("w", newline="", encoding="utf-8") as f):
        writer = csv.DictWriter(f, fieldnames=RESULT_FIELDS, extrasaction="ignore")
        writer.writeheader()
        for run_index in range(1, runs + 1):
            print(f"Run {run_index}/{runs}")
            for q in questions:
                def on_step(event: dict, run_index: int = run_index, qid: str = q["id"]) -> None:
                    write_trace_line(trace, trace_record(event, run_id, run_index, qid,
                                                         models.get(event["step"], "")))

                t0 = time.perf_counter()
                out = run_question(q, callers["planner"], callers["writer"],
                                   callers["judge"] if mode == "full" else None,
                                   run_sql_fn, max_retries, on_step,
                                   use_verifier=mode != "plan")
                row = make_result_row(q, out, run_index, mode, models, time.perf_counter() - t0)
                writer.writerow(row)
                f.flush()
                rows.append(row)
                print(f"  {q['id']:>4} [{q['difficulty']:<6}] "
                      f"{'PASS' if row['correct'] == 'yes' else 'FAIL'}  {row['score_reason']} | "
                      f"attempts={row['attempts']} judge={row['judge_verdict'] or 'n/a'}"
                      + (f"  ({row['error']})" if row["error"] else ""))

    costs = [r["total_cost_usd"] for r in rows if r["total_cost_usd"] != ""]
    summary = {"run_id": run_id, "mode": mode, "models": models, "max_retries": max_retries,
               "claude_calls": sum(r["calls"] for r in rows),
               "total_cost_all_runs_usd": round(sum(costs), 6) if costs else None,
               **summarize(rows)}
    (out_dir / f"{run_id}_summary.json").write_text(json.dumps(summary, indent=2) + "\n",
                                                    encoding="utf-8")
    return summary


def print_agent_summary(summary: dict) -> None:
    def fmt(value: float | None, spec: str) -> str:
        return "n/a" if value is None else format(value, spec)

    print()
    for r in summary["runs"]:
        print(f"Run {r['run_index']}: {r['correct']}/{r['questions']} = {r['accuracy']:.1%} | "
              f"cost ${fmt(r['total_cost_usd'], '.4f')} | q11 declined: "
              + {True: "yes", False: "no", None: "n/a"}[r["q11_declined"]])
    across = summary["across_runs"]
    print("Across runs (mean / min / max):")
    for label, key, spec in (
            ("accuracy", "accuracy", ".1%"), ("avg cost per question $", "avg_cost_usd", ".5f"),
            ("total cost per run $", "total_cost_usd", ".4f"),
            ("avg latency s", "avg_latency_s", ".2f"), ("p95 latency s", "p95_latency_s", ".2f"),
            ("avg retries", "avg_retries", ".2f"),
            ("judge false-pass rate", "false_pass_rate", ".1%"),
            ("judge false-fail rate", "false_fail_rate", ".1%")):
        print(f"  {label:<24} " + " / ".join(fmt(across[key][k], spec)
                                             for k in ("mean", "min", "max")))
    for d, v in across["accuracy_by_difficulty"].items():
        print(f"  accuracy, {d:<14} "
              + " / ".join(fmt(v[k], ".1%") for k in ("mean", "min", "max")))
    print(f"  errors by step           {across['errors_by_step'] or 'none'}")
    print(f"  NOT_AVAILABLE skips      {across['not_available_skips']} total, "
          f"{across['not_available_skips_wrong']} scored wrong")
    print(f"  q11 declined (runs)      {across['q11_declined_runs'] or 'n/a'}")
    print(f"Claude calls: {summary['claude_calls']} | total cost, all runs: "
          f"${fmt(summary['total_cost_all_runs_usd'], '.4f')}")


def run_agent(args: argparse.Namespace) -> int:
    load_env()
    present = {v: bool(os.getenv(v)) for v in SECRET_ENV_VARS}
    if not all(present.values()):
        print("Aborting, credentials missing from .env: "
              + ", ".join(f"{name}={ok}" for name, ok in present.items()))
        return 2

    eval_set = json.loads(Path(args.eval_set).read_text(encoding="utf-8"))
    table, notes, questions = eval_set["table"], eval_set["notes"], eval_set["questions"]
    if args.ids:
        wanted = set(args.ids.split(","))
        unknown = wanted - {q["id"] for q in questions}
        if unknown:
            print(f"Unknown question ids: {', '.join(sorted(unknown))}")
            return 2
        questions = [q for q in questions if q["id"] in wanted]
    if args.limit:
        questions = questions[: args.limit]

    judge_model = args.judge_model or args.model
    models = {"planner": args.model, "writer": args.model}
    if args.mode == "full":
        models["judge"] = judge_model
    est = estimate_run(len(questions), args.runs, args.mode, args.model, judge_model,
                       args.max_retries)
    cost = "unknown (no price for a model)" if est["cost_usd"] is None else \
        f"~${est['cost_usd']:.4f}"
    print(f"{args.mode} mode | {args.model}"
          + (f" | judge {judge_model}" if args.mode == "full" else "")
          + f" | {len(questions)} questions x {args.runs} runs\n"
          f"Estimate: ~{est['calls']} Claude calls (at most {est['max_calls']}), {cost}",
          flush=True)

    import anthropic
    from google.cloud import bigquery

    bq = bigquery.Client(project=table.split(".")[0])
    claude = anthropic.Anthropic()
    schema = fetch_schema(bq, table)

    def ask(step: str, prompt: str, system: str) -> dict:
        return ask_claude(claude, models[step], prompt, None, args.max_tokens, system)

    callers = {
        "planner": lambda question: ask(
            "planner", build_planner_prompt(table, schema, question, notes),
            PLANNER_SYSTEM_PROMPT),
        "writer": lambda question, plan, previous_sql, failure: ask(
            "writer", build_writer_prompt(table, schema, question, notes, plan, previous_sql,
                                          failure), SYSTEM_PROMPT),
        "judge": lambda *judge_args: ask(
            "judge", build_judge_prompt(*judge_args), JUDGE_SYSTEM_PROMPT),
    }
    stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    safe_model = re.sub(r"[^A-Za-z0-9._-]", "_", args.model)
    run_id = f"agent_{safe_model}_{args.mode}_{stamp}"
    RESULTS_DIR.mkdir(exist_ok=True)
    try:
        summary = run_batch(questions, args.runs, args.mode, models, callers,
                            lambda sql: run_sql(bq, sql), args.max_retries, RESULTS_DIR, run_id)
    except anthropic.APIStatusError as e:  # bad key or model name, raised by ask_claude()
        print(f"Stopped: API error {e.status_code}. Steps so far are in {run_id}_trace.jsonl")
        return 1
    print_agent_summary(summary)
    print(f"Files: {RESULTS_DIR / run_id}_(trace.jsonl, results.csv, summary.json)")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--model", default="claude-haiku-4-5", help="planner and writer model")
    ap.add_argument("--judge-model", help="default: same as --model")
    ap.add_argument("--mode", choices=["plan", "verify", "full"], default="full",
                    help="plan = planner + writer, one attempt; verify = adds the code "
                         "verifier and retries, no judge; full = the whole loop")
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--max-retries", type=int, default=2)
    ap.add_argument("--ids", help="comma-separated question ids, e.g. q1,q11")
    ap.add_argument("--limit", type=int, help="only run the first N questions")
    ap.add_argument("--max-tokens", type=int, default=4000)
    ap.add_argument("--eval-set", default=str(EVAL_SET_PATH))
    args = ap.parse_args()
    if args.runs < 1 or args.max_retries < 0:
        ap.error("--runs must be at least 1 and --max-retries at least 0")
    return run_agent(args)


if __name__ == "__main__":
    sys.exit(main())
