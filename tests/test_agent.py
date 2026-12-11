"""Offline tests of the Phase A agent: prompts, parsers, verifier, loop and monitoring.

Fake model calls and a fake SQL runner stand in for Claude and BigQuery, so nothing
here touches the network.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
from pathlib import Path
from typing import Any

import pytest
from run_agent import (
    RESULT_FIELDS,
    TRACE_FIELDS,
    build_judge_prompt,
    build_planner_prompt,
    build_writer_prompt,
    estimate_run,
    judge_agrees_with_gold,
    parse_judge,
    parse_plan,
    print_agent_summary,
    run_agent,
    run_batch,
    run_question,
    summarize,
    trace_record,
    verify,
    write_trace_line,
)
from run_eval import parse_response, score

TABLE = "proj.ds.deaths"
SCHEMA = [("year", "INT64"), ("deaths", "INT64")]
NOTES = ["Every week appears twice."]
PLAN = "COLUMNS: deaths\nFILTERS: year = 2021\nTRAPS: none\nSTEPS: sum deaths"
GOLD_SENTINEL = "GOLD_SENTINEL_918273"
QUESTION = {
    "id": "q1", "difficulty": "easy", "question": "How many deaths in 2021?",
    "traps": [GOLD_SENTINEL], "gold_sql": f"SELECT {GOLD_SENTINEL}", "gold_answer": GOLD_SENTINEL,
}
PASS = '{"verdict": "PASS", "reason": "looks right"}'
FAIL = '{"verdict": "FAIL", "reason": "missing type filter"}'


def reply(text: str = "", error: str = "") -> dict:
    return {"text": text, "input_tokens": 100, "output_tokens": 10, "latency_s": 0.1,
            "error": error}


def bq(rows: list[tuple] | None = None, error: str = "") -> dict:
    return {"rows": rows, "error": error, "bytes_processed": 1_000, "bq_latency_s": 0.1}


class Fake:
    """Returns the given outputs in order (repeating the last) and records its arguments."""

    def __init__(self, *outputs: dict) -> None:
        self.outputs = outputs
        self.calls: list[tuple[Any, ...]] = []

    def __call__(self, *args: Any) -> dict:
        self.calls.append(args)
        return self.outputs[min(len(self.calls), len(self.outputs)) - 1]


# --------------------------------------------------------------------------- prompts

def test_planner_prompt_has_question_schema_and_notes() -> None:
    prompt = build_planner_prompt(TABLE, SCHEMA, QUESTION["question"], NOTES)
    for expected in (TABLE, "- year INT64", NOTES[0], QUESTION["question"]):
        assert expected in prompt


def test_writer_prompt_adds_failure_context_only_on_retry() -> None:
    args = (TABLE, SCHEMA, QUESTION["question"], NOTES, PLAN)
    first = build_writer_prompt(*args)
    assert PLAN in first
    assert "previous" not in first.lower()
    retry = build_writer_prompt(*args, previous_sql="SELECT 41", failure="zero rows")
    assert "SELECT 41" in retry and "zero rows" in retry


# --------------------------------------------------------------------------- parsers

def test_parse_plan_normal() -> None:
    assert parse_plan(f"\n{PLAN}\n") == {"cannot_answer": False, "reason": "", "plan": PLAN}


@pytest.mark.parametrize("text", [
    "CANNOT_ANSWER: no cause-of-death column",
    "The table lacks this.\nCANNOT_ANSWER: no cause-of-death column",
])
def test_parse_plan_cannot_answer(text: str) -> None:
    assert parse_plan(text) == {"cannot_answer": True, "reason": "no cause-of-death column",
                                "plan": ""}


def test_parse_plan_ignores_cannot_answer_after_a_plan() -> None:
    assert parse_plan(f"{PLAN}\nCANNOT_ANSWER: not applicable")["cannot_answer"] is False


@pytest.mark.parametrize("text", [FAIL, f"```json\n{FAIL}\n```", f"```\n{FAIL}\n```"])
def test_parse_judge_clean_and_fenced(text: str) -> None:
    assert parse_judge(text) == {"verdict": "FAIL", "reason": "missing type filter"}


def test_parse_judge_pass() -> None:
    assert parse_judge(PASS) == {"verdict": "PASS", "reason": "looks right"}


@pytest.mark.parametrize("text", [
    "", "PASS", "looks good to me", "[]", "null", '{"verdict": "MAYBE", "reason": "x"}',
    '{"reason": "x"}', '{"verdict": "PASS"',
])
def test_parse_judge_garbage_is_fail(text: str) -> None:
    assert parse_judge(text) == {"verdict": "FAIL", "reason": "judge reply unparseable"}


# --------------------------------------------------------------------------- verifier

def test_verify_passes_rows() -> None:
    assert verify(parse_response("SELECT 1"), bq([(1,)]))[0] is True


def test_verify_fails_on_errors_and_empty_sql() -> None:
    ok, reason = verify(parse_response("SELECT x"), bq(error="dry run failed: no column x"))
    assert not ok and "no column x" in reason
    ok, reason = verify(parse_response(""), bq())
    assert not ok and "parse error" in reason


def test_verify_zero_rows_needs_the_not_available_flag() -> None:
    ok, reason = verify(parse_response("SELECT 1"), bq([]))
    assert not ok and "zero rows" in reason
    assert verify(parse_response("SELECT 1\n-- NOT_AVAILABLE: no 2030 data"), bq([]))[0] is True


def test_verify_all_null_result_needs_the_not_available_flag() -> None:
    for rows in ([(None,)], [(None, None), (None, None)]):
        ok, reason = verify(parse_response("SELECT SUM(x) FROM t"), bq(rows))
        assert not ok and "NULL" in reason
        flagged = parse_response("SELECT SUM(x) FROM t\n-- NOT_AVAILABLE: no 2030 data")
        assert verify(flagged, bq(rows))[0] is True
    assert verify(parse_response("SELECT 1"), bq([(2021, None)]))[0] is True  # partly NULL is fine


# --------------------------------------------------------------------------- loop

def test_loop_retries_after_judge_fail_then_passes() -> None:
    writer = Fake(reply("SELECT 1"), reply("SELECT 2"))
    judge = Fake(reply(FAIL), reply(PASS))
    out = run_question(QUESTION, Fake(reply(PLAN)), writer, judge, Fake(bq([(5,)])), 2)
    assert (out["attempts"], out["retries"], out["gave_up"]) == (2, 1, False)
    assert out["parsed"]["sql"] == "SELECT 2"
    assert out["judge_verdict"] == "PASS" and out["final_step"] == "judge"
    assert writer.calls[0][2:] == (None, None)
    assert writer.calls[1][2:] == ("SELECT 1", "missing type filter")


def test_loop_always_fail_stops_after_max_retries() -> None:
    planner, writer = Fake(reply(PLAN)), Fake(reply("SELECT 1"))
    judge, sql = Fake(reply(FAIL)), Fake(bq([(5,)]))
    out = run_question(QUESTION, planner, writer, judge, sql, 2)
    assert (out["attempts"], out["retries"], out["gave_up"]) == (3, 2, True)
    assert [len(f.calls) for f in (planner, writer, sql, judge)] == [1, 3, 3, 3]
    assert out["judge_verdict"] == "FAIL"


def test_loop_gives_up_with_the_last_attempt_that_passed_the_verifier() -> None:
    writer = Fake(reply("SELECT 1"), reply("SELECT 2"), reply("SELECT 3"))
    sql = Fake(bq([(1,)]), bq([(2,)]), bq(error="query failed"))
    judge = Fake(reply(FAIL))
    out = run_question(QUESTION, Fake(reply(PLAN)), writer, judge, sql, 2)
    assert out["gave_up"] and out["attempts"] == 3
    assert out["parsed"]["sql"] == "SELECT 2" and out["bq_out"]["rows"] == [(2,)]
    assert len(judge.calls) == 2  # never judged the attempt that failed the verifier


def test_loop_gives_up_with_the_last_attempt_if_none_verified() -> None:
    writer = Fake(reply("SELECT 1"), reply("SELECT 2"))
    judge = Fake(reply(PASS))
    out = run_question(QUESTION, Fake(reply(PLAN)), writer, judge, Fake(bq(error="bad")), 1)
    assert out["gave_up"] and out["parsed"]["sql"] == "SELECT 2" and out["error"] == "bad"
    assert judge.calls == [] and out["judge_verdict"] == ""


def test_loop_planner_cannot_answer_stops_immediately() -> None:
    writer, judge, sql = Fake(reply("SELECT 1")), Fake(reply(PASS)), Fake(bq([(1,)]))
    out = run_question(QUESTION, Fake(reply("CANNOT_ANSWER: no data")), writer, judge, sql, 2)
    assert writer.calls == judge.calls == sql.calls == []
    assert out["parsed"]["type"] == "cannot_answer" and out["parsed"]["reason"] == "no data"
    assert out["final_step"] == "planner" and not out["gave_up"]


def test_loop_writer_cannot_answer_is_final() -> None:
    judge, sql = Fake(reply(PASS)), Fake(bq([(1,)]))
    out = run_question(QUESTION, Fake(reply(PLAN)), Fake(reply("CANNOT_ANSWER: no")), judge, sql, 2)
    assert out["parsed"]["type"] == "cannot_answer" and out["final_step"] == "writer"
    assert judge.calls == sql.calls == []


@pytest.mark.parametrize("rows", [[], [(None,)]])
def test_loop_flagged_empty_result_is_final_and_skips_the_judge(rows: list[tuple]) -> None:
    writer = Fake(reply("SELECT 1"), reply("```sql\nSELECT 2\n```\n-- NOT_AVAILABLE: no 2014"))
    judge = Fake(reply(FAIL))
    out = run_question(QUESTION, Fake(reply(PLAN)), writer, judge, Fake(bq(rows)), 2)
    assert out["not_available_skip"] and not out["gave_up"] and out["attempts"] == 2
    assert judge.calls == [] and out["judge_verdict"] == "" and out["final_step"] == "verifier"
    assert score({"id": "q11", "gold_answer": None}, out["parsed"], rows)[0] is True
    assert score({"id": "q1", "gold_answer": 5}, out["parsed"], rows)[0] is False


def test_loop_flag_on_a_result_with_data_still_goes_to_the_judge() -> None:
    writer = Fake(reply("SELECT 1\n-- NOT_AVAILABLE: maybe"))
    judge = Fake(reply(PASS))
    out = run_question(QUESTION, Fake(reply(PLAN)), writer, judge, Fake(bq([(5,)])), 2)
    assert len(judge.calls) == 1 and not out["not_available_skip"]


def test_loop_planner_call_error_stops_with_the_error() -> None:
    writer = Fake(reply("SELECT 1"))
    out = run_question(QUESTION, Fake(reply(error="network error")), writer, Fake(), Fake(), 2)
    assert out["parsed"]["type"] == "error" and out["error"] == "network error"
    assert writer.calls == []


def test_loop_writer_call_error_uses_up_an_attempt() -> None:
    writer = Fake(reply(error="network error"), reply("SELECT 1"))
    out = run_question(QUESTION, Fake(reply(PLAN)), writer, Fake(reply(PASS)), Fake(bq([(1,)])), 2)
    assert out["attempts"] == 2 and out["error"] == "" and out["judge_verdict"] == "PASS"


def test_loop_judge_call_error_is_never_a_pass() -> None:
    judge = Fake(reply(error="network error"))
    out = run_question(QUESTION, Fake(reply(PLAN)), Fake(reply("SELECT 1")), judge,
                       Fake(bq([(1,)])), 0)
    assert out["gave_up"] and out["judge_verdict"] == "FAIL"
    assert out["steps"][-1]["outcome"] == "error"


def test_loop_plan_mode_runs_sql_once_without_verifier_or_judge() -> None:
    writer, sql = Fake(reply("SELECT 1")), Fake(bq([]))
    out = run_question(QUESTION, Fake(reply(PLAN)), writer, None, sql, 2, use_verifier=False)
    assert len(writer.calls) == len(sql.calls) == 1
    assert [s["step"] for s in out["steps"]] == ["planner", "writer"]
    assert not out["gave_up"] and out["judge_verdict"] == ""


def test_loop_verify_mode_retries_until_the_verifier_passes() -> None:
    writer = Fake(reply("SELECT 1"), reply("SELECT 2"))
    sql = Fake(bq(error="bad column"), bq([(5,)]))
    out = run_question(QUESTION, Fake(reply(PLAN)), writer, None, sql, 2)
    assert writer.calls[1][2:] == ("SELECT 1", "bad column")
    assert (out["attempts"], out["gave_up"], out["final_step"]) == (2, False, "verifier")
    assert out["bq_out"]["rows"] == [(5,)] and out["judge_verdict"] == ""

    writer = Fake(reply("SELECT 1"))
    out = run_question(QUESTION, Fake(reply(PLAN)), writer, None, Fake(bq([])), 2)
    assert out["gave_up"] and len(writer.calls) == 3


def test_run_batch_uses_the_judge_only_in_full_mode(tmp_path: Path) -> None:
    models = dict.fromkeys(("planner", "writer", "judge"), "claude-haiku-4-5")
    for mode, steps in (("plan", 2), ("verify", 3), ("full", 4)):
        judge = Fake(reply(PASS))
        callers = {"planner": Fake(reply(PLAN)), "writer": Fake(reply("SELECT 1")), "judge": judge}
        run_batch([{**QUESTION, "gold_answer": 5}], 1, mode, models, callers, Fake(bq([(5,)])),
                  2, tmp_path, mode)
        trace = (tmp_path / f"{mode}_trace.jsonl").read_text(encoding="utf-8").splitlines()
        assert len(trace) == steps and len(judge.calls) == (mode == "full")


def test_no_prompt_ever_contains_the_gold_sql_or_answer() -> None:
    """Builds the real prompts from exactly what the loop passes to each model call."""
    prompts: dict[str, list[str]] = {"planner": [], "writer": [], "judge": []}

    def planner(question: str) -> dict:
        prompts["planner"].append(build_planner_prompt(TABLE, SCHEMA, question, NOTES))
        return reply(PLAN)

    def writer(question: str, plan: str, previous_sql: str | None, failure: str | None) -> dict:
        prompts["writer"].append(build_writer_prompt(TABLE, SCHEMA, question, NOTES, plan,
                                                     previous_sql, failure))
        return reply("SELECT 1")

    def judge(*args: Any) -> dict:
        prompts["judge"].append(build_judge_prompt(*args))
        return reply(FAIL)

    run_question(QUESTION, planner, writer, judge, Fake(bq([(5,), (6,)])), 1)
    assert [len(p) for p in prompts.values()] == [1, 2, 2]
    for expected in (QUESTION["question"], PLAN, "SELECT 1", "row count: 2", "5; 6"):
        assert expected in prompts["judge"][0]
    assert GOLD_SENTINEL not in json.dumps(prompts)


# --------------------------------------------------------------------------- monitoring

def row(run: int, qid: str, correct: bool, verdict: str = "", **extra: Any) -> dict:
    return {"run_index": run, "id": qid, "difficulty": "easy", "judge_verdict": verdict,
            "correct": "yes" if correct else "no", "total_cost_usd": 0.01, "total_latency_s": 1.0,
            "retries": 0, "gave_up": False, **extra}


def test_judge_agrees_with_gold() -> None:
    assert judge_agrees_with_gold("PASS", True) == judge_agrees_with_gold("FAIL", False) == "yes"
    assert judge_agrees_with_gold("PASS", False) == judge_agrees_with_gold("FAIL", True) == "no"
    assert judge_agrees_with_gold("", True) == "n/a"


def test_summarize_accuracy_and_judge_rates() -> None:
    rows = [
        row(1, "q1", True, "PASS"),
        row(1, "q2", True, "PASS"),
        row(1, "q3", True, "FAIL", retries=2, gave_up=True),  # false fail
        row(1, "q4", False, "PASS", total_latency_s=9.0),     # false pass
        row(1, "q5", False, "FAIL", total_cost_usd=0.06),
        row(1, "q11", True, difficulty="trick"),              # declined, never judged
        row(2, "q1", True, "PASS"),
        row(2, "q11", False, difficulty="trick", errors_by_step={"writer": 2}),
    ]
    out = summarize(rows)
    first, second = out["runs"]
    assert (first["correct"], first["questions"]) == (4, 6)
    assert first["accuracy"] == pytest.approx(4 / 6)
    assert first["accuracy_by_difficulty"]["easy"] == {"correct": 3, "total": 5, "accuracy": 0.6}
    assert first["false_pass_rate"] == pytest.approx(1 / 2)  # 2 judged answers were wrong
    assert first["false_fail_rate"] == pytest.approx(1 / 3)  # 3 judged answers were right
    assert first["total_cost_usd"] == pytest.approx(0.11)
    assert first["avg_retries"] == pytest.approx(2 / 6)
    assert first["p95_latency_s"] == 9.0
    assert first["q11_declined"] is True and second["q11_declined"] is False
    assert second["false_pass_rate"] is None  # no wrong answer was judged
    assert second["errors_by_step"] == {"writer": 2}

    across = out["across_runs"]
    assert across["accuracy"]["mean"] == pytest.approx((4 / 6 + 0.5) / 2)
    assert across["accuracy"]["min"] == 0.5
    assert across["accuracy"]["max"] == pytest.approx(4 / 6)
    assert across["false_pass_rate"]["mean"] == pytest.approx(1 / 2)
    assert across["q11_declined_runs"] == "1/2"
    assert across["errors_by_step"] == {"writer": 2}


def test_summarize_counts_not_available_skips() -> None:
    out = summarize([row(1, "q11", True, not_available_skip=True),
                     row(1, "q2", False, not_available_skip=True), row(1, "q3", True),
                     row(2, "q11", True, not_available_skip=True)])
    assert [r["not_available_skips"] for r in out["runs"]] == [2, 1]
    assert out["across_runs"]["not_available_skips"] == 3
    assert out["across_runs"]["not_available_skips_wrong"] == 1


def test_summarize_handles_unpriced_models_and_no_rows() -> None:
    assert summarize([row(1, "q1", True, total_cost_usd="")])["runs"][0]["avg_cost_usd"] is None
    assert summarize([])["runs"] == []


def test_trace_lines_have_every_field_and_no_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    secrets = {"ANTHROPIC_API_KEY": "fake-key-123",
               "GOOGLE_APPLICATION_CREDENTIALS": r"C:\fake\creds.json"}
    for name, value in secrets.items():
        monkeypatch.setenv(name, value)
    log = io.StringIO()

    def on_step(event: dict) -> None:
        model = "" if event["step"] == "verifier" else "claude-haiku-4-5"
        write_trace_line(log, trace_record(event, "run-a", 1, "q1", model))

    leaky = bq(error=f"query failed: {' '.join(secrets.values())}")
    run_question(QUESTION, Fake(reply(PLAN)), Fake(reply("SELECT 1")), Fake(reply(PASS)),
                 Fake(leaky, bq([(1,)])), 1, on_step)

    records = [json.loads(line) for line in log.getvalue().splitlines()]
    assert [(r["step"], r["attempt"], r["outcome"]) for r in records] == [
        ("planner", 0, "ok"), ("writer", 1, "ok"), ("verifier", 1, "fail"),
        ("writer", 2, "ok"), ("verifier", 2, "ok"), ("judge", 2, "ok")]
    for r in records:
        assert list(r) == TRACE_FIELDS
        assert r["started_at"].endswith("+00:00")
        for value in secrets.values():
            assert all(value not in str(v) for v in r.values())
    assert "query failed" in records[2]["reason"]
    assert records[0]["cost_usd"] == pytest.approx((100 * 1 + 10 * 5) / 1e6)
    assert records[2]["cost_usd"] == 0 and records[2]["bq_bytes_processed"] == 1_000


# --------------------------------------------------------------------------- CLI plumbing

def test_estimate_run_counts_calls_and_cost() -> None:
    model = "claude-haiku-4-5"
    full = estimate_run(20, 3, "full", model, model, 2)
    assert (full["calls"], full["max_calls"]) == (240, 420)
    plan = estimate_run(20, 3, "plan", model, model, 2)
    assert (plan["calls"], plan["max_calls"]) == (120, 120)
    verify_only = estimate_run(20, 3, "verify", model, model, 2)
    assert (verify_only["calls"], verify_only["max_calls"]) == (180, 240)
    assert full["cost_usd"] == pytest.approx(2 * plan["cost_usd"])
    assert estimate_run(1, 1, "full", model, "unpriced-model", 2)["cost_usd"] is None


def test_run_batch_writes_trace_results_and_summary(tmp_path: Path) -> None:
    trick = {"id": "q11", "difficulty": "trick", "question": "Cancer deaths?", "gold_answer": None}
    easy = {**QUESTION, "gold_answer": 5}
    models = dict.fromkeys(("planner", "writer", "judge"), "claude-haiku-4-5")
    callers = {"planner": Fake(reply(PLAN), reply("CANNOT_ANSWER: no cause column")),
               "writer": Fake(reply("SELECT 1")), "judge": Fake(reply(FAIL), reply(PASS))}
    summary = run_batch([easy, trick], 1, "full", models, callers, Fake(bq([(5,)])), 2,
                        tmp_path, "agent_x")

    trace = (tmp_path / "agent_x_trace.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(trace) == 8  # q1: planner + 2 x (writer, verifier, judge); q11: planner
    with (tmp_path / "agent_x_results.csv").open(encoding="utf-8") as f:
        first, second = csv.DictReader(f)
    assert list(first) == RESULT_FIELDS
    assert (first["correct"], first["attempts"], first["calls"]) == ("yes", "2", "5")
    assert first["judge_agrees_with_gold"] == "yes"
    assert (second["correct"], second["final_step"], second["calls"]) == ("yes", "planner", "1")
    assert second["judge_agrees_with_gold"] == "n/a"
    # The CSV, the trace and the summary must agree on cost.
    total = sum(json.loads(line)["cost_usd"] for line in trace)
    assert float(first["total_cost_usd"]) + float(second["total_cost_usd"]) == pytest.approx(total)
    assert summary["total_cost_all_runs_usd"] == pytest.approx(total)
    assert json.loads((tmp_path / "agent_x_summary.json").read_text(encoding="utf-8")) == summary
    print_agent_summary(summary)


def test_run_agent_aborts_without_credentials(monkeypatch: pytest.MonkeyPatch,
                                              capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr("run_agent.load_env", lambda: None)  # never touch the real .env
    monkeypatch.setenv("ANTHROPIC_API_KEY", "fake-key-123")
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    assert run_agent(argparse.Namespace()) == 2
    printed = capsys.readouterr().out
    assert "GOOGLE_APPLICATION_CREDENTIALS=False" in printed and "fake-key-123" not in printed
