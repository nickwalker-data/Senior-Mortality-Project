"""Text-to-SQL agent as a web API (Phase C), with monitoring on every request.

Spec: docs/api_docker_spec.md. POST /ask runs one question through the Phase A agent in
verify mode (planner, writer, code verifier, up to 2 retries, no judge). GET /health and
GET /metrics make no external calls.

Run locally:
    pip install -r requirements-api.txt
    uvicorn text_to_sql.api:app --reload

Keys come only from environment variables (ANTHROPIC_API_KEY, GOOGLE_APPLICATION_CREDENTIALS),
loaded from .env if present. Every HTTP request writes one JSON line to API_LOG_PATH
(default text_to_sql/logs/api_requests.jsonl); per-step agent trace lines go to
API_TRACE_PATH (default: api_trace.jsonl next to the request log).
"""

from __future__ import annotations

import datetime as dt
import decimal
import json
import os
import sys
import threading
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Annotated, Any, Literal, Protocol

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, StringConstraints

# run_agent and run_eval import each other as top-level modules, so put their folder on the
# path when the app is loaded as text_to_sql.api (uvicorn, Docker).
HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from run_agent import (  # noqa: E402
    PLANNER_SYSTEM_PROMPT,
    SECRET_ENV_VARS,
    _p95,
    build_planner_prompt,
    build_writer_prompt,
    redact,
    run_question,
    trace_record,
)
from run_eval import (  # noqa: E402
    EVAL_SET_PATH,
    SYSTEM_PROMPT,
    ask_claude,
    estimate_cost,
    fetch_schema,
    load_env,
    run_sql,
)

ALLOWED_MODELS = ("claude-haiku-4-5", "claude-sonnet-5-5")
DEFAULT_MODEL = "claude-haiku-4-5"
MAX_RETRIES = 2
MAX_TOKENS = 4000
MAX_ROWS = 50
DEFAULT_LOG_PATH = HERE / "logs" / "api_requests.jsonl"
LOG_FIELDS = ["request_id", "started_at", "method", "path", "status_code", "latency_s", "model",
              "outcome", "attempts", "cost_usd", "bq_bytes_processed", "error"]


class UpstreamError(Exception):
    """Claude or BigQuery failed, or could not be reached. The message is safe to return."""

    def __init__(self, message: str, status_code: int = 502, detail: str = "") -> None:
        super().__init__(message)
        self.message, self.status_code, self.detail = message, status_code, detail


# --------------------------------------------------------------------------- backend

class Backend(Protocol):
    """What /ask needs from the outside world. Tests pass a fake."""

    def plan(self, model: str, question: str) -> dict: ...
    def write(self, model: str, question: str, plan: str, previous_sql: str | None,
              failure: str | None) -> dict: ...
    def run_sql(self, sql: str) -> dict: ...


class LiveBackend:
    """Claude + BigQuery, set up the same way as run_agent.run_agent()."""

    def __init__(self) -> None:
        load_env()
        missing = [v for v in SECRET_ENV_VARS if not os.getenv(v)]
        if missing:
            raise UpstreamError("agent not configured: credentials missing", 503,
                                "missing env: " + ", ".join(missing))
        import anthropic
        from google.cloud import bigquery

        eval_set = json.loads(EVAL_SET_PATH.read_text(encoding="utf-8"))
        self.table, self.notes = eval_set["table"], eval_set["notes"]
        try:
            self.claude = anthropic.Anthropic()
            self.bq = bigquery.Client(project=self.table.split(".")[0])
            self.schema = fetch_schema(self.bq, self.table)
        except Exception as e:
            raise UpstreamError("could not connect to Claude or BigQuery",
                                detail=f"{type(e).__name__}: {e}") from e

    def plan(self, model: str, question: str) -> dict:
        prompt = build_planner_prompt(self.table, self.schema, question, self.notes)
        return ask_claude(self.claude, model, prompt, None, MAX_TOKENS, PLANNER_SYSTEM_PROMPT)

    def write(self, model: str, question: str, plan: str, previous_sql: str | None,
              failure: str | None) -> dict:
        prompt = build_writer_prompt(self.table, self.schema, question, self.notes, plan,
                                     previous_sql, failure)
        return ask_claude(self.claude, model, prompt, None, MAX_TOKENS, SYSTEM_PROMPT)

    def run_sql(self, sql: str) -> dict:
        return run_sql(self.bq, sql)  # SELECT only, dry run, 100 MB cap


_backend: Backend | None = None
_backend_lock = threading.Lock()


def live_backend() -> Backend:
    """Build the live backend on first use; a failed build is retried on the next request."""
    global _backend
    with _backend_lock:
        if _backend is None:
            _backend = LiveBackend()
        return _backend


# --------------------------------------------------------------------------- monitoring

def _utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def log_path() -> Path:
    return Path(os.environ.get("API_LOG_PATH") or DEFAULT_LOG_PATH)


def trace_path() -> Path:
    return Path(os.environ.get("API_TRACE_PATH") or log_path().with_name("api_trace.jsonl"))


_write_lock = threading.Lock()


def append_jsonl(path: Path, record: dict) -> None:
    line = redact(json.dumps(record, default=str))
    with _write_lock:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as f:
            f.write(line + "\n")


class Metrics:
    """In-memory summary of /ask requests since the app started."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.reset()

    def reset(self) -> None:
        self.by_status: dict[str, int] = {}
        self.latencies: list[float] = []
        self.costs: list[float] = []
        self.attempts: list[int] = []
        self.errors = 0

    def record(self, entry: dict) -> None:
        with self._lock:
            outcome = entry["outcome"] or "unknown"
            self.by_status[outcome] = self.by_status.get(outcome, 0) + 1
            self.latencies.append(entry["latency_s"])
            if entry["cost_usd"] is not None:
                self.costs.append(entry["cost_usd"])
            if entry["attempts"] is not None:
                self.attempts.append(entry["attempts"])
            if entry["status_code"] >= 500:
                self.errors += 1

    def summary(self) -> dict:
        def avg(values: list) -> float | None:
            return round(sum(values) / len(values), 6) if values else None

        with self._lock:
            return {
                "total_requests": sum(self.by_status.values()),
                "by_status": dict(self.by_status),
                "error_count": self.errors,
                "avg_latency_s": avg(self.latencies),
                "p95_latency_s": _p95(self.latencies),
                "total_cost_usd": round(sum(self.costs), 6),
                "avg_cost_usd": avg(self.costs),
                "avg_attempts": avg(self.attempts),
            }


metrics = Metrics()

# /ask gets its backend from here; tests replace it with a fake.
backend_factory: Callable[[], Backend] = live_backend


# --------------------------------------------------------------------------- app

app = FastAPI(title="Text-to-SQL agent", version=os.environ.get("GIT_SHA") or "dev")


@app.middleware("http")
async def monitor(request: Request, call_next):
    """One JSON log line per HTTP request; /ask requests also feed /metrics."""
    request_id = uuid.uuid4().hex
    request.state.request_id = request_id
    request.state.log = {}  # filled in by the endpoint
    started_at, t0 = _utc_now(), time.perf_counter()
    try:
        response = await call_next(request)
        status_code = response.status_code
    except Exception as e:  # never send a traceback to the client
        request.state.log.setdefault("error", f"internal error: {type(e).__name__}")
        request.state.log.setdefault("outcome", "error")
        response = JSONResponse({"detail": "internal error", "request_id": request_id}, 500)
        status_code = 500
    response.headers["X-Request-ID"] = request_id
    extra = request.state.log
    if status_code == 422:
        extra.setdefault("outcome", "invalid")
    entry = {
        "request_id": request_id, "started_at": started_at, "method": request.method,
        "path": request.url.path, "status_code": status_code,
        "latency_s": round(time.perf_counter() - t0, 3), "model": extra.get("model"),
        "outcome": extra.get("outcome"), "attempts": extra.get("attempts"),
        "cost_usd": extra.get("cost_usd"), "bq_bytes_processed": extra.get("bq_bytes_processed"),
        "error": redact(extra.get("error") or "")[:300],
    }
    append_jsonl(log_path(), entry)
    if request.url.path == "/ask" and request.method == "POST":
        metrics.record(entry)
    return response


class AskRequest(BaseModel):
    question: Annotated[str, StringConstraints(strip_whitespace=True, min_length=3,
                                               max_length=500)]
    model: Literal["claude-haiku-4-5", "claude-sonnet-5-5"] = DEFAULT_MODEL


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "version": app.version}


@app.get("/metrics")
def get_metrics() -> dict:
    return metrics.summary()


def _json_cell(v: Any) -> Any:
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, dt.date | dt.datetime | dt.time):
        return v.isoformat()
    if v is None or isinstance(v, bool | int | float | str):
        return v
    return str(v)


def _status(out: dict) -> str:
    parsed = out["parsed"]
    if parsed["type"] == "cannot_answer" or out["not_available_skip"]:
        return "declined"
    if out["gave_up"] or parsed["type"] != "sql":
        return "failed"
    return "answered"


def _error_response(request: Request, e: UpstreamError) -> JSONResponse:
    request.state.log.update(outcome="error", error=e.detail or e.message)
    return JSONResponse({"detail": e.message, "request_id": request.state.request_id},
                        e.status_code)


@app.post("/ask")
def ask(body: AskRequest, request: Request):
    request_id: str = request.state.request_id
    log = request.state.log
    log["model"] = body.model
    t0 = time.perf_counter()
    try:
        backend: Backend = backend_factory()
    except UpstreamError as e:
        return _error_response(request, e)
    except Exception as e:
        return _error_response(request, UpstreamError(
            "could not connect to Claude or BigQuery", detail=f"{type(e).__name__}: {e}"))

    def on_step(event: dict) -> None:
        model = "" if event["step"] == "verifier" else body.model
        record = trace_record(event, request_id, 1, request_id, model)
        append_jsonl(trace_path(), {"request_id": request_id, **record})

    try:
        out = run_question(
            {"question": body.question},
            lambda question: backend.plan(body.model, question),
            lambda question, plan, previous_sql, failure: backend.write(
                body.model, question, plan, previous_sql, failure),
            None, backend.run_sql, MAX_RETRIES, on_step)
    except Exception as e:  # e.g. bad key or model name, raised by ask_claude()
        return _error_response(request, UpstreamError(
            "Claude or BigQuery request failed", detail=f"{type(e).__name__}: {e}"))

    calls = [s for s in out["steps"] if s["step"] != "verifier"]
    costs = [estimate_cost(body.model, s["input_tokens"], s["output_tokens"]) for s in calls]
    cost = None if None in costs else round(sum(costs), 6)
    bq_bytes = [s["bq_bytes_processed"] for s in out["steps"]
                if s["bq_bytes_processed"] is not None]
    log.update(attempts=out["attempts"], cost_usd=cost,
               bq_bytes_processed=sum(bq_bytes) if bq_bytes else None)

    if out["parsed"]["type"] == "error":  # every Claude call that mattered failed
        return _error_response(request, UpstreamError("Claude request failed",
                                                      detail=out["error"]))

    status = _status(out)
    parsed, bq_out = out["parsed"], out["bq_out"]
    rows = bq_out["rows"] or []
    log.update(outcome=status, error=out["error"] if status == "failed" else "")
    return {
        "request_id": request_id, "question": body.question, "status": status,
        "sql": parsed["sql"] or None,
        "columns": bq_out.get("columns") or [],
        "rows": [[_json_cell(v) for v in row] for row in rows[:MAX_ROWS]],
        "row_count": len(rows), "not_available": bool(parsed["not_available"]),
        "attempts": out["attempts"], "cost_usd": cost,
        "latency_s": round(time.perf_counter() - t0, 3),
    }
