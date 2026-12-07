"""Offline tests of the text-to-SQL scorer, response parser, prompts and cost.

No network, BigQuery or Claude calls. These are also what `run_eval.py --self-test`
runs, so every test is a plain function using only `assert` (no pytest fixtures).
"""

from __future__ import annotations

import datetime as dt
import json
import random
import re
from functools import lru_cache
from pathlib import Path
from typing import Any

from run_eval import (
    SYSTEM_PROMPT,
    build_user_prompt,
    estimate_cost,
    parse_response,
    result_preview,
    score,
)

# run_eval.py --self-test --eval-set <path> overrides this before running the tests.
EVAL_SET_PATH = Path(__file__).resolve().parents[1] / "text_to_sql" / "eval_set.json"

SQL = {"type": "sql", "sql": "SELECT 1", "reason": "", "not_available": False}
CANNOT = {"type": "cannot_answer", "sql": "", "reason": "no data", "not_available": False}

Row = tuple[Any, ...]


@lru_cache(maxsize=1)
def eval_set() -> dict:
    return json.loads(EVAL_SET_PATH.read_text(encoding="utf-8"))


def questions() -> list[dict]:
    return eval_set()["questions"]


def question(qid: str) -> dict:
    return next(q for q in questions() if q["id"] == qid)


def answerable() -> list[dict]:
    return [q for q in questions() if q["gold_answer"] is not None]


# --------------------------------------------------------------------------- helpers

def _to_bq(v: Any) -> Any:
    """Mimic BigQuery types: INT64 years and DATE objects instead of strings."""
    if isinstance(v, str) and re.fullmatch(r"\d{4}", v):
        return int(v)
    if isinstance(v, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", v):
        return dt.date.fromisoformat(v)
    return v


def simulate_bq_result(gold: Any, rng: random.Random) -> list[Row]:
    """Gold answer -> rows as BigQuery might return them: shuffled, columns reversed,
    plus an extra leading column."""
    if isinstance(gold, dict):
        raw = [[k, *(v if isinstance(v, list) else [v])] for k, v in gold.items()]
    elif isinstance(gold, list) and gold and isinstance(gold[0], list):
        raw = [list(r) for r in gold]
    elif isinstance(gold, list):
        raw = [list(gold)]
    else:
        raw = [[gold]]
    rows = [[_to_bq(v) for v in r] for r in raw]
    rng.shuffle(rows)
    return [tuple(["extra", *reversed(r)]) for r in rows]


def scale_first_measure(rows: list[Row], factor: float) -> list[Row] | None:
    """Scale the first numeric, non-year cell. None if there is no such cell."""
    out = [list(r) for r in rows]
    for r in out:
        for i, v in enumerate(r):
            is_num = isinstance(v, (int, float)) and not isinstance(v, bool)
            if is_num and not (isinstance(v, int) and 1900 <= v <= 2100):
                r[i] = v * factor
                return [tuple(x) for x in out]
    return None


def failing_ids(cases: dict[str, bool]) -> list[str]:
    return [label for label, ok in cases.items() if not ok]


# --------------------------------------------------------------------------- eval set

def test_eval_set_has_20_well_formed_questions() -> None:
    qs = questions()
    assert len(qs) == 20
    for q in qs:
        assert {"id", "difficulty", "question", "gold_answer"} <= q.keys(), q.get("id")
        assert q["difficulty"] in {"easy", "medium", "hard", "trick"}, q["id"]
        # A null gold answer means the data can't answer it, i.e. a trick question.
        assert (q["gold_answer"] is None) == (q["difficulty"] == "trick"), q["id"]


# --------------------------------------------------------------------------- scoring

def test_gold_shaped_results_score_correct() -> None:
    rng = random.Random(0)
    bad = failing_ids({q["id"]: score(q, SQL, simulate_bq_result(q["gold_answer"], rng))[0]
                       for q in answerable()})
    assert not bad, f"gold-shaped result scored wrong for {bad}"


def test_numeric_tolerance_accepts_0_4_pct_and_rejects_2_pct_and_double_counts() -> None:
    rng = random.Random(0)
    problems = []
    for q in answerable():
        rows = simulate_bq_result(q["gold_answer"], rng)
        for factor, should_pass in ((1.004, True), (1.02, False), (2, False)):
            scaled = scale_first_measure(rows, factor)
            if scaled is not None and score(q, SQL, scaled)[0] != should_pass:
                problems.append(f"{q['id']} x{factor}")
    assert not problems, problems


def test_wrong_shape_or_failed_sql_scores_incorrect() -> None:
    rng = random.Random(0)
    problems = []
    for q in answerable():
        rows = simulate_bq_result(q["gold_answer"], rng)
        if len(rows) > 1 and score(q, SQL, rows[1:])[0]:
            problems.append(f"{q['id']}: missing row passed")
        if score(q, SQL, rows + [tuple(["x"] * len(rows[0]))])[0]:
            problems.append(f"{q['id']}: extra row passed")
        if score(q, SQL, None)[0]:
            problems.append(f"{q['id']}: SQL error passed")
        if score(q, CANNOT, None)[0]:
            problems.append(f"{q['id']}: CANNOT_ANSWER on answerable question passed")
    assert not problems, problems


def test_years_and_dates_must_match_exactly() -> None:
    q3 = question("q3")
    shifted = [(int(year) + 1, deaths) for year, deaths in q3["gold_answer"].items()]
    assert not score(q3, SQL, shifted)[0], "years shifted by one should fail"
    assert not score(question("q15"), SQL, [(2020, 68265)])[0], "wrong year should fail"
    q9 = question("q9")
    assert score(q9, SQL, [(dt.datetime(2021, 1, 2), 87031)])[0], "midnight DATETIME = DATE"
    assert not score(q9, SQL, [(dt.date(2020, 12, 26), 87031)])[0], "wrong week should fail"


def test_unrounded_percentage_passes_but_fraction_fails() -> None:
    q6 = question("q6")
    assert score(q6, SQL, [(20.638,)])[0]
    assert not score(q6, SQL, [(0.206,)])[0]


def test_q10_accepts_51_only_when_sql_excludes_puerto_rico() -> None:
    q10 = question("q10")
    by_code = {**SQL, "sql": "SELECT COUNT(DISTINCT state_code) FROM t "
                             "WHERE state_code NOT IN ('US','YC','PR')"}
    by_name = {**SQL, "sql": "... WHERE jurisdiction NOT IN ('United States', 'Puerto Rico')"}
    assert score(q10, by_code, [(51,)])[0]
    assert score(q10, by_name, [(51,)])[0]
    assert not score(q10, SQL, [(51,)])[0]
    assert not score(q10, SQL, [(53,)])[0]


def test_state_names_count_as_state_codes() -> None:
    q14 = question("q14")
    names = [("California", 314533), ("Texas", 244669), ("Florida", 241785),
             ("New York", 171969), ("Pennsylvania", 147204)]
    assert score(q14, SQL, names)[0]
    assert not score(q14, SQL, [("Ohio", 314533), *names[1:]])[0]
    assert score(question("q7"), SQL, [("Alaska", 2.0, 1.0, 48.93)])[0], "extra columns allowed"


def test_trick_questions_need_a_decline_or_a_flagged_empty_result() -> None:
    flagged = {**SQL, "not_available": True}
    for tid in ("q11", "q18"):
        tq = question(tid)
        assert score(tq, CANNOT, None)[0], tid
        assert score(tq, flagged, [(None,)])[0], tid
        assert score(tq, flagged, [])[0], tid
        assert not score(tq, SQL, [(None,)])[0], f"{tid}: NULL without NOT_AVAILABLE"
        assert not score(tq, flagged, [("CA", 1234.5)])[0], f"{tid}: a real number"
        assert not score(tq, flagged, None)[0], f"{tid}: SQL error"


# --------------------------------------------------------------------------- parsing

def test_parse_response_handles_fences_declines_and_markers() -> None:
    p = parse_response("```sql\nSELECT 1\n```")
    assert (p["type"], p["sql"]) == ("sql", "SELECT 1")
    p = parse_response("  cannot_answer: no population column")
    assert (p["type"], p["reason"]) == ("cannot_answer", "no population column")
    p = parse_response("SELECT SUM(deaths) FROM t WHERE year = 2014\n-- NOT_AVAILABLE: starts 2015")
    assert p["type"] == "sql" and p["not_available"]
    assert not parse_response("SELECT 1")["not_available"]
    p = parse_response("```sql\nSELECT 1\n```\n\n-- NOT_AVAILABLE: maybe missing")
    assert p["sql"] == "SELECT 1" and p["not_available"], "marker after a fence"
    assert parse_response("Here is the query:\n```\nSELECT 2\n```\nThis sums deaths.")["sql"] \
        == "SELECT 2"
    single_ticks = "SELECT `a.b.c`.x FROM `a.b.c`"
    assert parse_response(single_ticks)["sql"] == single_ticks, "backticks are not a fence"


# --------------------------------------------------------------------------- prompts

def test_prompts_never_leak_gold_answers_sql_or_traps() -> None:
    es = eval_set()
    notes = es["notes"]
    schema = [("year", "INTEGER"), ("deaths", "INTEGER")]
    problems = []
    for q in questions():
        plain = build_user_prompt(es["table"], schema, q["question"], None)
        noted = build_user_prompt(es["table"], schema, q["question"], notes)
        if any(n in plain for n in notes):
            problems.append(f"{q['id']}: notes present without --with-notes")
        if not all(n in noted for n in notes):
            problems.append(f"{q['id']}: notes missing with --with-notes")
        g = q["gold_answer"]
        # Small integers (52, 53) appear legitimately in the notes ("52 or 53 weeks").
        small_int = isinstance(g, int) and abs(g) < 1000
        for prompt in (plain, noted, SYSTEM_PROMPT):
            if q.get("gold_sql") and q["gold_sql"] in prompt:
                problems.append(f"{q['id']}: gold SQL leaked")
            if g is not None and not (small_int and prompt is noted) \
                    and json.dumps(g) in prompt:
                problems.append(f"{q['id']}: gold answer leaked")
        # Some global notes share wording with trap labels, so check only no-notes prompts.
        for prompt in (plain, SYSTEM_PROMPT):
            problems += [f"{q['id']}: trap '{t}' leaked" for t in q.get("traps", []) if t in prompt]
    assert not problems, problems


# --------------------------------------------------------------------------- cost / preview

def test_cost_estimate_and_result_preview() -> None:
    assert abs(estimate_cost("claude-opus-5-5", 1_000_000, 1_000_000) - 24.0) < 1e-9
    assert estimate_cost("unknown-model", 10, 10) is None
    assert result_preview(None) == ""
    assert result_preview([(1, "a")] * 7).endswith("(7 rows)")
