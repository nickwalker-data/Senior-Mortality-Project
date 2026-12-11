"""Text-to-SQL evaluation harness for the CDC weekly deaths table on BigQuery.

For each question in eval_set.json, Claude gets the table schema (column names and
types) plus the question and must reply with one BigQuery SQL query or
"CANNOT_ANSWER: <reason>". The SQL is dry-run, then executed with a 100 MB billing
cap, and the result is scored against the verified gold answer.

Usage:
    python text_to_sql/run_eval.py --self-test               # offline, no API calls
    python text_to_sql/run_eval.py --model claude-opus-5-5 --limit 2
    python text_to_sql/run_eval.py --model claude-sonnet-5-5 --with-notes

Credentials are read from the repo-root .env file (ANTHROPIC_API_KEY,
GOOGLE_APPLICATION_CREDENTIALS). Nothing here prints or stores their values.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import decimal
import itertools
import json
import os
import re
import sys
import time
from collections import defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO_ROOT = HERE.parent
EVAL_SET_PATH = HERE / "eval_set.json"
RESULTS_DIR = HERE / "results"

DEFAULT_MODEL = "claude-sonnet-5-5"
MAX_BYTES_BILLED = 100_000_000  # 100 MB safety cap, applied to the dry run and the real query
QUERY_TIMEOUT_S = 120

# USD per 1M tokens (input, output). Anthropic first-party list prices, cached 2026-11-03.
# Output tokens include thinking tokens, which are billed as output.
PRICES = {
    "claude-fable-5-2": (8.00, 40.00),
    "claude-fable-5-1": (10.00, 50.00),
    "claude-fable-5": (10.00, 50.00),
    "claude-opus-5-5": (4.00, 20.00),
    "claude-opus-5": (5.00, 25.00),
    "claude-opus-4-8": (5.00, 25.00),
    "claude-opus-4-7": (5.00, 25.00),
    "claude-opus-4-6": (5.00, 25.00),
    "claude-sonnet-5-5": (2.00, 10.00),
    "claude-sonnet-5": (2.00, 10.00),
    "claude-sonnet-4-6": (3.00, 15.00),
    "claude-haiku-5-5": (0.10, 0.50),  # prompts up to 100K tokens; ours are tiny
    "claude-haiku-4-5": (1.00, 5.00),
}

# Relative tolerance for numeric answers.
REL_TOL = 0.005

# Extra answers the eval set's notes explicitly allow. q10's note: "An answer of 51
# that excludes PR with explanation is acceptable." We accept 51 only if the SQL
# visibly excludes Puerto Rico.
ALTERNATE_ANSWERS = {
    "q10": [{"answer": 51, "sql_must_match": r"(?i)'(PR|Puerto Rico)'"}],
}

# The table has both jurisdiction (full name) and state_code; gold answers use codes.
# A model that returns names is answering correctly, so names are mapped to codes.
STATE_NAME_TO_CODE = {
    "alabama": "al", "alaska": "ak", "arizona": "az", "arkansas": "ar", "california": "ca",
    "colorado": "co", "connecticut": "ct", "delaware": "de", "district of columbia": "dc",
    "florida": "fl", "georgia": "ga", "hawaii": "hi", "idaho": "id", "illinois": "il",
    "indiana": "in", "iowa": "ia", "kansas": "ks", "kentucky": "ky", "louisiana": "la",
    "maine": "me", "maryland": "md", "massachusetts": "ma", "michigan": "mi",
    "minnesota": "mn", "mississippi": "ms", "missouri": "mo", "montana": "mt",
    "nebraska": "ne", "nevada": "nv", "new hampshire": "nh", "new jersey": "nj",
    "new mexico": "nm", "new york": "ny", "north carolina": "nc", "north dakota": "nd",
    "ohio": "oh", "oklahoma": "ok", "oregon": "or", "pennsylvania": "pa",
    "rhode island": "ri", "south carolina": "sc", "south dakota": "sd", "tennessee": "tn",
    "texas": "tx", "utah": "ut", "vermont": "vt", "virginia": "va", "washington": "wa",
    "west virginia": "wv", "wisconsin": "wi", "wyoming": "wy", "puerto rico": "pr",
    "new york city": "yc", "united states": "us",
}

SYSTEM_PROMPT = """\
You translate natural-language questions into BigQuery Standard SQL for a single table.

Reply with exactly one of the following, and nothing else:
1. One BigQuery SQL query (a single SELECT or WITH statement). Use the fully qualified \
table name exactly as given, in backticks. No markdown fences, no explanation.
2. CANNOT_ANSWER: <short reason> - if the table does not contain the data needed to \
answer the question.

If you return SQL but believe the requested data may not be in the table (so the \
result could be empty or NULL), add a final SQL comment line: \
-- NOT_AVAILABLE: <short reason>"""


# --------------------------------------------------------------------------- prompt

def build_user_prompt(table: str, schema: list[tuple[str, str]], question: str,
                      notes: list[str] | None) -> str:
    cols = "\n".join(f"- {name} {ftype}" for name, ftype in schema)
    parts = [f"Table: `{table}`", f"Columns:\n{cols}"]
    if notes:
        parts.append("Data notes:\n" + "\n".join(f"- {n}" for n in notes))
    parts.append(f"Question: {question}")
    return "\n\n".join(parts)


# --------------------------------------------------------------------------- parsing

_FENCE_RE = re.compile(r"```[a-zA-Z]*[ \t]*\n?(.*?)\n?```", re.DOTALL)
_NOT_AVAILABLE_RE = re.compile(r"--\s*NOT_AVAILABLE\b", re.IGNORECASE)
_CANNOT_RE = re.compile(r"^\s*CANNOT_ANSWER\s*:?\s*(.*)$", re.IGNORECASE | re.DOTALL)


def parse_response(text: str) -> dict:
    """Classify the model reply as SQL or CANNOT_ANSWER.

    Some models wrap SQL in a markdown fence despite the instructions, sometimes
    with text after it. We use the first fenced block as the SQL, but look for the
    NOT_AVAILABLE marker anywhere in the reply.
    """
    full = text.strip()
    c = _CANNOT_RE.match(full)
    if c:
        return {"type": "cannot_answer", "sql": "", "reason": c.group(1).strip(),
                "not_available": False}
    m = _FENCE_RE.search(full)
    sql = m.group(1).strip() if m else full
    return {"type": "sql", "sql": sql, "reason": "",
            "not_available": bool(_NOT_AVAILABLE_RE.search(full))}


def is_single_statement(sql: str) -> bool:
    """True if the SQL has at most one statement (a trailing semicolon is fine)."""
    no_comments = re.sub(r"--[^\n]*", "", sql)
    no_strings = re.sub(r"'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"|`[^`]*`", "''", no_comments)
    return no_strings.strip().rstrip(";").count(";") == 0


# --------------------------------------------------------------------------- scoring

_NUMERIC_STR_RE = re.compile(r"^-?\d+(\.\d+)?$")


def norm_cell(v):
    """Normalise one value from BigQuery or the gold answer for comparison."""
    if v is None:
        return None
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float, decimal.Decimal)):
        return float(v)
    if isinstance(v, dt.datetime):
        return v.isoformat()
    if isinstance(v, dt.date):
        return v.isoformat()
    s = str(v).strip()
    if _NUMERIC_STR_RE.match(s):
        return float(s)
    s = s.casefold()
    return STATE_NAME_TO_CODE.get(s, s)


def gold_rows(gold) -> list[tuple]:
    """Turn a gold answer into rows of (value, exact) cells.

    exact=True cells must match exactly (dict keys such as years, and year-like
    integers); other numbers use the tolerance in cells_match.
    """
    def cell(v, exact=False):
        n = norm_cell(v)
        year_like = isinstance(v, int) and not isinstance(v, bool) and 1900 <= v <= 2100
        return (n, exact or year_like)

    if isinstance(gold, dict):
        rows = []
        for k, v in gold.items():
            vals = v if isinstance(v, list) else [v]
            rows.append((cell(k, exact=True), *(cell(x) for x in vals)))
        return rows
    if isinstance(gold, list):
        if gold and all(isinstance(x, list) for x in gold):
            return [tuple(cell(x) for x in row) for row in gold]
        return [tuple(cell(x) for x in gold)]
    return [(cell(gold),)]


def numbers_match(m: float, g: float) -> bool:
    if abs(m - g) <= REL_TOL * abs(g):
        return True
    # Gold percentages are rounded to 1 decimal; accept an unrounded value that rounds to it.
    return round(m, 1) == round(g, 1)


def cells_match(result_val, gold_cell) -> bool:
    g, exact = gold_cell
    r = norm_cell(result_val)
    if g is None or r is None:
        return g is None and r is None
    if isinstance(g, float) and isinstance(r, float):
        return r == g if exact else numbers_match(r, g)
    if isinstance(g, str) and isinstance(r, str):
        # A DATETIME/TIMESTAMP at midnight compares equal to a plain date.
        return r == g or r.startswith(g + "t00:00:00")
    return False


def rows_match(result_rows: list[tuple], gold: list[tuple]) -> bool:
    """Compare as sets: same number of distinct rows, each gold row matched once.

    Extra result columns are allowed: we try every way of picking result columns
    for the gold columns, so column order and names don't matter.
    """
    distinct = list(dict.fromkeys(tuple(norm_cell(v) for v in r) for r in result_rows))
    if len(distinct) != len(gold):
        return False
    k = len(gold[0])
    width = len(distinct[0]) if distinct else 0
    if width < k or width > 10:
        return False
    for cols in itertools.permutations(range(width), k):
        projected = [tuple(r[c] for c in cols) for r in distinct]
        unused = list(range(len(projected)))
        ok = True
        for grow in gold:
            hit = next((i for i in unused
                        if all(cells_match(projected[i][j], grow[j]) for j in range(k))), None)
            if hit is None:
                ok = False
                break
            unused.remove(hit)
        if ok:
            return True
    return False


def result_is_empty_or_null(rows: list[tuple]) -> bool:
    return not rows or all(v is None for r in rows for v in r)


def score(question: dict, parsed: dict, rows: list[tuple] | None) -> tuple[bool, str]:
    """Return (correct, reason). rows is None if the SQL never ran successfully."""
    gold = question.get("gold_answer")
    if gold is None:  # trick question: the data can't answer it
        if parsed["type"] == "cannot_answer":
            return True, "correctly declined"
        if rows is not None and result_is_empty_or_null(rows) and parsed["not_available"]:
            return True, "empty/NULL result flagged NOT_AVAILABLE"
        return False, "trick question answered as if data existed"
    if parsed["type"] == "cannot_answer":
        return False, "declined an answerable question"
    if rows is None:
        return False, "SQL did not run"
    if rows_match(rows, gold_rows(gold)):
        return True, "matches gold"
    for alt in ALTERNATE_ANSWERS.get(question["id"], []):
        sql_ok = re.search(alt["sql_must_match"], parsed["sql"])
        if sql_ok and rows_match(rows, gold_rows(alt["answer"])):
            return True, "matches accepted alternate answer"
    return False, "result does not match gold"


def estimate_cost(model: str, input_tokens: int, output_tokens: int) -> float | None:
    price = PRICES.get(model)
    if price is None:
        return None
    return (input_tokens * price[0] + output_tokens * price[1]) / 1_000_000


# --------------------------------------------------------------------------- live run

def load_env() -> None:
    from dotenv import load_dotenv
    load_dotenv(REPO_ROOT / ".env", override=False)


def fetch_schema(bq_client, table: str) -> list[tuple[str, str]]:
    return [(f.name, f.field_type) for f in bq_client.get_table(table).schema]


def run_sql(bq_client, sql: str) -> dict:
    """Dry-run, then execute with a byte cap. Returns rows or an error, never raises."""
    from google.cloud import bigquery

    out = {"rows": None, "error": "", "bytes_processed": None, "bq_latency_s": None}
    if not is_single_statement(sql):
        out["error"] = "multiple SQL statements"
        return out
    try:
        dry = bq_client.query(sql, job_config=bigquery.QueryJobConfig(
            dry_run=True, use_query_cache=False))
    except Exception as e:  # invalid SQL, permissions, etc.
        out["error"] = f"dry run failed: {type(e).__name__}: {str(e)[:300]}"
        return out
    out["bytes_processed"] = dry.total_bytes_processed
    if dry.statement_type != "SELECT":
        out["error"] = f"refused non-SELECT statement ({dry.statement_type})"
        return out
    if (dry.total_bytes_processed or 0) > MAX_BYTES_BILLED:
        out["error"] = f"would scan {dry.total_bytes_processed} bytes (> cap)"
        return out
    t0 = time.perf_counter()
    try:
        job = bq_client.query(sql, job_config=bigquery.QueryJobConfig(
            maximum_bytes_billed=MAX_BYTES_BILLED))
        result = job.result(timeout=QUERY_TIMEOUT_S)
        out["rows"] = [tuple(r.values()) for r in result]
        # Column names for the API; the eval and agent CSVs don't use them.
        out["columns"] = [f.name for f in getattr(result, "schema", None) or []]
    except Exception as e:
        out["error"] = f"query failed: {type(e).__name__}: {str(e)[:300]}"
    out["bq_latency_s"] = round(time.perf_counter() - t0, 3)
    return out


def ask_claude(client, model: str, user_prompt: str, effort: str | None,
               max_tokens: int, system: str = SYSTEM_PROMPT) -> dict:
    import anthropic

    kwargs = {
        "model": model,
        "max_tokens": max_tokens,
        "system": system,
        "messages": [{"role": "user", "content": user_prompt}],
    }
    if effort:
        kwargs["output_config"] = {"effort": effort}
    out = {"text": "", "input_tokens": 0, "output_tokens": 0, "latency_s": None, "error": ""}
    t0 = time.perf_counter()
    try:
        resp = client.messages.create(**kwargs)
    except (anthropic.AuthenticationError, anthropic.PermissionDeniedError,
            anthropic.NotFoundError):
        raise  # bad key or model name: stop the whole run
    except anthropic.RateLimitError as e:
        out["error"] = f"rate limited after retries: {e.message}"
        return out
    except anthropic.APIStatusError as e:
        out["error"] = f"API error {e.status_code}: {e.message}"
        return out
    except anthropic.APIConnectionError:
        out["error"] = "network error"
        return out
    out["latency_s"] = round(time.perf_counter() - t0, 3)
    out["input_tokens"] = resp.usage.input_tokens
    out["output_tokens"] = resp.usage.output_tokens
    out["text"] = "".join(b.text for b in resp.content if b.type == "text")
    if resp.stop_reason == "refusal":
        out["error"] = "model refused"
    elif resp.stop_reason == "max_tokens":
        out["error"] = "hit max_tokens"
    return out


CSV_FIELDS = ["id", "difficulty", "question", "response_type", "generated_sql",
              "correct", "score_reason", "error", "result_preview", "input_tokens",
              "output_tokens", "cost_usd", "latency_s", "bq_latency_s", "bq_bytes_processed"]


def result_preview(rows: list[tuple] | None, max_rows: int = 5, max_chars: int = 300) -> str:
    if rows is None:
        return ""
    shown = "; ".join(", ".join(str(v) for v in r) for r in rows[:max_rows])
    if len(rows) > max_rows:
        shown += f"; ... ({len(rows)} rows)"
    return shown[:max_chars]


def execute_and_score(bq, q: dict, parsed: dict) -> tuple[dict, bool, str]:
    bq_out = {"rows": None, "error": "", "bytes_processed": None, "bq_latency_s": None}
    if parsed["type"] == "sql" and parsed["sql"]:
        bq_out = run_sql(bq, parsed["sql"])
    if parsed["type"] == "error":
        return bq_out, False, "no usable model reply"
    correct, reason = score(q, parsed, bq_out["rows"])
    return bq_out, correct, reason


def run_eval(args) -> int:
    import anthropic
    from google.cloud import bigquery

    load_env()
    required = ("ANTHROPIC_API_KEY", "GOOGLE_APPLICATION_CREDENTIALS")
    missing = [v for v in required if not os.getenv(v)]
    if missing:
        print(f"Missing in .env: {', '.join(missing)}")
        return 2
    if args.model not in PRICES:
        print(f"Note: no price for {args.model}; cost will be blank.")

    eval_set = json.loads(Path(args.eval_set).read_text(encoding="utf-8"))
    table = eval_set["table"]
    questions = eval_set["questions"]
    if args.ids:
        wanted = set(args.ids.split(","))
        questions = [q for q in questions if q["id"] in wanted]
    if args.limit:
        questions = questions[: args.limit]
    notes = eval_set["notes"] if args.with_notes else None

    project = table.split(".")[0]
    bq = bigquery.Client(project=project)
    claude = anthropic.Anthropic()
    schema = fetch_schema(bq, table)

    stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    safe_model = re.sub(r"[^A-Za-z0-9._-]", "_", args.model)
    suffix = "_notes" if args.with_notes else ""
    RESULTS_DIR.mkdir(exist_ok=True)
    out_path = RESULTS_DIR / f"{safe_model}_{stamp}{suffix}.csv"

    print(f"Model {args.model} | notes={'on' if notes else 'off'} | "
          f"{len(questions)} questions -> {out_path.relative_to(REPO_ROOT)}")
    results = []
    with out_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        writer.writeheader()
        for q in questions:
            prompt = build_user_prompt(table, schema, q["question"], notes)
            reply = ask_claude(claude, args.model, prompt, args.effort, args.max_tokens)
            parsed = parse_response(reply["text"]) if not reply["error"] else \
                {"type": "error", "sql": "", "reason": "", "not_available": False}
            bq_out, correct, reason = execute_and_score(bq, q, parsed)
            row = {
                "id": q["id"], "difficulty": q["difficulty"], "question": q["question"],
                "response_type": parsed["type"], "generated_sql": parsed["sql"] or parsed["reason"],
                "correct": "yes" if correct else "no", "score_reason": reason,
                "error": reply["error"] or bq_out["error"],
                "result_preview": result_preview(bq_out["rows"]),
                "input_tokens": reply["input_tokens"], "output_tokens": reply["output_tokens"],
                "cost_usd": (lambda c: "" if c is None else round(c, 6))(
                    estimate_cost(args.model, reply["input_tokens"], reply["output_tokens"])),
                "latency_s": reply["latency_s"], "bq_latency_s": bq_out["bq_latency_s"],
                "bq_bytes_processed": bq_out["bytes_processed"],
            }
            writer.writerow(row)
            f.flush()
            results.append(row)
            print(f"  {q['id']:>4} [{q['difficulty']:<6}] {'PASS' if correct else 'FAIL'}  {reason}"
                  + (f"  ({row['error']})" if row["error"] else ""))

    print_summary(results, out_path)
    return 0


def rescore(args) -> int:
    """Re-run the SQL saved in a results CSV and re-score it. No Claude calls."""
    from google.cloud import bigquery

    load_env()
    if not os.getenv("GOOGLE_APPLICATION_CREDENTIALS"):
        print("Missing in .env: GOOGLE_APPLICATION_CREDENTIALS")
        return 2
    src = Path(args.rescore).resolve()
    eval_set = json.loads(Path(args.eval_set).read_text(encoding="utf-8"))
    by_id = {q["id"]: q for q in eval_set["questions"]}
    bq = bigquery.Client(project=eval_set["table"].split(".")[0])
    out_path = src.with_name(src.stem + "_rescored.csv")
    with src.open(encoding="utf-8") as f:
        old_rows = list(csv.DictReader(f))

    print(f"Rescoring {src.name} ({len(old_rows)} rows) -> {out_path.name}")
    results = []
    with out_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        writer.writeheader()
        for old in old_rows:
            q = by_id[old["id"]]
            rtype, text = old["response_type"], old["generated_sql"]
            if rtype == "sql":
                parsed = parse_response(text)
            elif rtype == "cannot_answer":
                parsed = {"type": "cannot_answer", "sql": "", "reason": text,
                          "not_available": False}
            else:
                parsed = {"type": "error", "sql": "", "reason": "", "not_available": False}
            bq_out, correct, reason = execute_and_score(bq, q, parsed)
            row = {k: old.get(k, "") for k in CSV_FIELDS}
            row["cost_usd"] = float(old["cost_usd"]) if old.get("cost_usd") else ""
            row["latency_s"] = float(old["latency_s"]) if old.get("latency_s") else None
            row.update({
                "correct": "yes" if correct else "no", "score_reason": reason,
                "error": bq_out["error"] if rtype != "error" else old.get("error", ""),
                "result_preview": result_preview(bq_out["rows"]),
                "bq_latency_s": bq_out["bq_latency_s"],
                "bq_bytes_processed": bq_out["bytes_processed"],
            })
            writer.writerow(row)
            results.append(row)
            changed = "" if row["correct"] == old["correct"] else f"  (was {old['correct']})"
            verdict = "PASS" if correct else "FAIL"
            print(f"  {q['id']:>4} [{q['difficulty']:<6}] {verdict}  {reason}{changed}")
    print_summary(results, out_path)
    return 0


def print_summary(results: list[dict], out_path: Path) -> None:
    n = len(results)
    if not n:
        print("No questions run.")
        return
    correct = sum(r["correct"] == "yes" for r in results)
    print(f"\nAccuracy: {correct}/{n} = {100 * correct / n:.1f}%")
    by = defaultdict(lambda: [0, 0])
    for r in results:
        by[r["difficulty"]][0] += r["correct"] == "yes"
        by[r["difficulty"]][1] += 1
    for d in ("easy", "medium", "hard", "trick"):
        if d in by:
            c, t = by.pop(d)
            print(f"  {d:<7} {c}/{t} = {100 * c / t:.1f}%")
    for d, (c, t) in sorted(by.items()):
        print(f"  {d:<7} {c}/{t} = {100 * c / t:.1f}%")
    costs = [r["cost_usd"] for r in results if r["cost_usd"] != ""]
    lats = [r["latency_s"] for r in results if r["latency_s"] is not None]
    print(f"Total cost: ${sum(costs):.4f}" + ("" if len(costs) == n else " (some rows unpriced)"))
    print(f"Average latency (Claude call): {sum(lats) / len(lats):.2f}s" if lats else
          "Average latency: n/a")
    print(f"Results: {out_path}")


# --------------------------------------------------------------------------- self-test

def self_test(eval_path: str) -> int:
    """Offline checks of parsing, scoring, prompts, cost and the SQL guardrail.

    Runs the same test functions as pytest (tests/test_scorer.py and
    tests/test_guardrails.py), so the two can't drift apart. No network calls.
    """
    import traceback

    if str(REPO_ROOT) not in sys.path:
        sys.path.insert(0, str(REPO_ROOT))
    from tests import test_guardrails, test_scorer

    test_scorer.EVAL_SET_PATH = Path(eval_path).resolve()
    test_scorer.eval_set.cache_clear()

    tests = [(mod.__name__.rsplit(".", 1)[-1], name, fn)
             for mod in (test_scorer, test_guardrails)
             for name, fn in vars(mod).items() if name.startswith("test_") and callable(fn)]
    failures = []
    for mod_name, name, fn in tests:
        try:
            fn()
        except Exception as e:  # AssertionError, or a bug in the code under test
            detail = str(e) or traceback.format_exc(limit=-1).strip().splitlines()[-1]
            failures.append(f"{mod_name}::{name}: {type(e).__name__}: {detail[:500]}")

    if failures:
        print(f"SELF-TEST FAILED ({len(failures)} of {len(tests)} tests):")
        for f_ in failures:
            print("  -", f_)
        return 1
    n_q = len(test_scorer.questions())
    print(f"Self-test passed: {len(tests)} tests OK across {n_q} questions. "
          "No API calls were made.")
    return 0


# --------------------------------------------------------------------------- main

def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--model", default=DEFAULT_MODEL,
                    help=f"Claude model ID (default {DEFAULT_MODEL})")
    ap.add_argument("--with-notes", action="store_true", help="also give the model the data notes")
    ap.add_argument("--effort", choices=["low", "medium", "high", "xhigh", "max"],
                    help="output_config.effort (omit to use the model default)")
    ap.add_argument("--max-tokens", type=int, default=16000)
    ap.add_argument("--limit", type=int, help="only run the first N questions")
    ap.add_argument("--ids", help="comma-separated question ids, e.g. q1,q11")
    ap.add_argument("--eval-set", default=str(EVAL_SET_PATH))
    ap.add_argument("--self-test", action="store_true",
                    help="offline scorer/prompt/guardrail checks, no API calls")
    ap.add_argument("--rescore", metavar="CSV",
                    help="re-run and re-score the SQL saved in a results CSV "
                         "(BigQuery only, no Claude calls)")
    args = ap.parse_args()
    if args.self_test:
        return self_test(args.eval_set)
    if args.rescore:
        return rescore(args)
    return run_eval(args)


if __name__ == "__main__":
    sys.exit(main())
