"""Offline tests of the agent API (text_to_sql/api.py).

A fake backend stands in for Claude and BigQuery; the real agent loop (run_question, the
verifier and retries) runs on top of it. Nothing here touches the network.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from text_to_sql import api

FAKE_KEY = "sk-ant-FAKE-test-key-0123456789"
FAKE_CRED_PATH = "/secret/keys/fake-bq-key.json"

PLAN = "COLUMNS: year, deaths\nFILTERS: none\nTRAPS: none\nSTEPS: sum deaths by year"
SQL = "SELECT year, SUM(deaths) AS deaths FROM t GROUP BY year"


def reply(text: str = "", error: str = "", tokens: tuple[int, int] = (500, 100)) -> dict:
    """An ask_claude()-shaped reply."""
    return {"text": text, "input_tokens": tokens[0], "output_tokens": tokens[1],
            "latency_s": 0.01, "error": error}


def bq_result(rows=None, error: str = "", columns=("year", "deaths")) -> dict:
    """A run_sql()-shaped result."""
    return {"rows": rows, "error": error, "bytes_processed": 1024, "bq_latency_s": 0.01,
            "columns": list(columns)}


class FakeBackend:
    def __init__(self, plan=None, writes=None, sql_results=None, raises=None):
        self.plan_reply = plan or reply(PLAN)
        self.writes = list(writes or [reply(f"```sql\n{SQL}\n```")])
        self.sql_results = list(sql_results or [bq_result([(2020, 100), (2021, 120)])])
        self.raises = raises
        self.calls: list[str] = []

    def plan(self, model, question):
        self.calls.append("plan")
        if self.raises:
            raise self.raises
        return self.plan_reply

    def write(self, model, question, plan, previous_sql, failure):
        self.calls.append("write")
        return self.writes.pop(0) if len(self.writes) > 1 else self.writes[0]

    def run_sql(self, sql):
        self.calls.append("sql")
        return self.sql_results.pop(0) if len(self.sql_results) > 1 else self.sql_results[0]


@pytest.fixture
def log_file(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "logs" / "api_requests.jsonl"
    monkeypatch.setenv("API_LOG_PATH", str(path))
    monkeypatch.setenv("ANTHROPIC_API_KEY", FAKE_KEY)
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", FAKE_CRED_PATH)
    return path


@pytest.fixture
def make_client(log_file, monkeypatch):
    """make_client(backend) -> TestClient whose /ask uses the fake backend."""
    api.metrics.reset()

    def make(backend: FakeBackend | None = None) -> TestClient:
        monkeypatch.setattr(api, "backend_factory", lambda: backend or FakeBackend())
        return TestClient(api.app)

    yield make
    api.metrics.reset()


def read_log(path: Path) -> list[dict]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def ask(client: TestClient, question: str = "How many deaths per year?", **extra):
    return client.post("/ask", json={"question": question, **extra})


# --------------------------------------------------------------------------- 1. health

def test_health(make_client):
    r = make_client().get("/health")
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "ok"
    assert isinstance(body["version"], str) and body["version"]


def test_health_makes_no_backend_call(make_client, monkeypatch):
    def boom():
        raise AssertionError("health must not build the backend")

    client = make_client()
    monkeypatch.setattr(api, "backend_factory", boom)
    assert client.get("/health").status_code == 200


# --------------------------------------------------------------------------- 2. happy path

def test_ask_answered_caps_rows_at_50(make_client):
    rows = [(1900 + i, i) for i in range(80)]
    backend = FakeBackend(sql_results=[bq_result(rows)])
    r = ask(make_client(backend))
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "answered"
    assert body["sql"] == SQL
    assert body["columns"] == ["year", "deaths"]
    assert len(body["rows"]) == 50 and body["rows"][0] == [1900, 0]
    assert body["row_count"] == 80
    assert body["not_available"] is False
    assert body["attempts"] == 1
    # Haiku 4.5: 2 calls x (500 in, 100 out) at $1 / $5 per 1M tokens.
    assert body["cost_usd"] == pytest.approx(2 * (500 * 1 + 100 * 5) / 1_000_000)
    assert body["latency_s"] >= 0
    assert body["request_id"] == r.headers["X-Request-ID"]
    assert backend.calls == ["plan", "write", "sql"]


def test_ask_retries_after_verifier_failure(make_client):
    backend = FakeBackend(sql_results=[bq_result(error="dry run failed: bad column"),
                                       bq_result([(2020, 5)])])
    body = ask(make_client(backend)).json()
    assert body["status"] == "answered" and body["attempts"] == 2


def test_ask_gives_up_after_retries(make_client):
    backend = FakeBackend(sql_results=[bq_result(error="dry run failed: bad column")])
    r = ask(make_client(backend))
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "failed" and body["attempts"] == 3  # 1 + MAX_RETRIES


def test_ask_converts_bigquery_types(make_client):
    import datetime as dt
    import decimal

    backend = FakeBackend(sql_results=[bq_result([(dt.date(2020, 1, 4), decimal.Decimal("1.5"))],
                                                 columns=("week", "rate"))])
    assert ask(make_client(backend)).json()["rows"] == [["2020-01-04", 1.5]]


# --------------------------------------------------------------------------- 3. declined

def test_planner_cannot_answer_is_declined(make_client):
    backend = FakeBackend(plan=reply("CANNOT_ANSWER: no cause-of-death column"))
    r = ask(make_client(backend), "How many deaths were caused by flu?")
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "declined"
    assert body["sql"] is None and body["rows"] == []
    assert backend.calls == ["plan"]


def test_not_available_flag_is_declined(make_client):
    backend = FakeBackend(
        writes=[reply("```sql\n-- NOT_AVAILABLE\nSELECT SUM(deaths) FROM t WHERE 1=0\n```")],
        sql_results=[bq_result([(None,)], columns=("deaths",))])
    r = ask(make_client(backend))
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "declined" and body["not_available"] is True


# --------------------------------------------------------------------------- 4. validation

@pytest.mark.parametrize("payload", [
    {"question": ""},
    {"question": "  "},
    {"question": "x" * 501},
    {"question": "How many deaths per year?", "model": "claude-opus-5-5"},
    {},
])
def test_validation_returns_422(make_client, payload):
    backend = FakeBackend()
    r = make_client(backend).post("/ask", json=payload)
    assert r.status_code == 422
    assert backend.calls == []


def test_allowed_models_accepted(make_client):
    for model in api.ALLOWED_MODELS:
        assert ask(make_client(), model=model).status_code == 200


# --------------------------------------------------------------------------- 5. upstream errors

def assert_clean_error(r, status: int = 502) -> dict:
    assert r.status_code == status
    body = r.json()
    assert body["request_id"] == r.headers["X-Request-ID"]
    assert "Traceback" not in r.text and "File \"" not in r.text
    return body


def test_claude_error_reply_returns_502(make_client):
    backend = FakeBackend(plan=reply(error="API error 529: overloaded"))
    body = assert_clean_error(ask(make_client(backend)))
    assert body["detail"] == "Claude request failed"


def test_backend_exception_returns_502(make_client):
    backend = FakeBackend(raises=RuntimeError(f"auth failed for key {FAKE_KEY}"))
    body = assert_clean_error(ask(make_client(backend)))
    assert FAKE_KEY not in json.dumps(body)


def test_backend_setup_failure_returns_502(make_client, monkeypatch):
    client = make_client()

    def broken():
        raise OSError(f"could not open {FAKE_CRED_PATH}")

    monkeypatch.setattr(api, "backend_factory", broken)
    body = assert_clean_error(ask(client))
    assert FAKE_CRED_PATH not in json.dumps(body)


def test_missing_credentials_returns_503(make_client, monkeypatch):
    client = make_client()
    monkeypatch.setattr(api, "load_env", lambda: None)  # don't read the real .env
    monkeypatch.delenv("ANTHROPIC_API_KEY")
    monkeypatch.setattr(api, "backend_factory", api.LiveBackend)
    body = assert_clean_error(ask(client), 503)
    assert "credentials" in body["detail"]


# --------------------------------------------------------------------------- 6. request log

def test_every_request_writes_one_log_line(make_client, log_file):
    client = make_client(FakeBackend(sql_results=[bq_result([(2020, 1)])]))
    requests = [
        lambda: client.get("/health"),
        lambda: ask(client),
        lambda: client.post("/ask", json={"question": ""}),
        lambda: client.get("/metrics"),
    ]
    for i, send in enumerate(requests, start=1):
        r = send()
        lines = read_log(log_file)
        assert len(lines) == i
        assert set(lines[-1]) == set(api.LOG_FIELDS)
        assert lines[-1]["request_id"] == r.headers["X-Request-ID"]
        assert lines[-1]["status_code"] == r.status_code

    health, answered, invalid, _ = read_log(log_file)
    assert health["path"] == "/health" and health["method"] == "GET"
    assert answered["outcome"] == "answered" and answered["model"] == "claude-haiku-4-5"
    assert answered["attempts"] == 1 and answered["cost_usd"] > 0
    assert answered["bq_bytes_processed"] == 1024
    assert answered["started_at"].endswith("+00:00")
    assert invalid["outcome"] == "invalid" and invalid["status_code"] == 422


def test_trace_lines_tagged_with_request_id(make_client, log_file):
    r = ask(make_client())
    trace = read_log(log_file.with_name("api_trace.jsonl"))
    assert [t["step"] for t in trace] == ["planner", "writer", "verifier"]
    assert all(t["request_id"] == r.headers["X-Request-ID"] for t in trace)
    assert {"step", "attempt", "latency_s", "cost_usd", "outcome", "bq_bytes_processed"} <= set(
        trace[0])


# --------------------------------------------------------------------------- 7. no secrets

def test_no_secrets_in_logs_or_responses(make_client, log_file):
    leaky = f"key {FAKE_KEY} at {FAKE_CRED_PATH}"
    responses = [
        ask(make_client(FakeBackend(raises=RuntimeError(leaky)))),
        ask(make_client(FakeBackend(plan=reply(error=leaky)))),
        ask(make_client(FakeBackend(sql_results=[bq_result(error=leaky)]))),
        ask(make_client(FakeBackend(plan=reply(f"CANNOT_ANSWER: {leaky}")))),
    ]
    texts = [r.text for r in responses]
    texts.append(log_file.read_text(encoding="utf-8"))
    texts.append(log_file.with_name("api_trace.jsonl").read_text(encoding="utf-8"))
    for text in texts:
        assert FAKE_KEY not in text
        assert FAKE_CRED_PATH not in text
    # The redacted errors still reach the log, under the variable's name.
    assert "[ANTHROPIC_API_KEY]" in texts[-2]


# --------------------------------------------------------------------------- 8. metrics

def test_metrics_update(make_client):
    client = make_client(FakeBackend())
    assert client.get("/metrics").json()["total_requests"] == 0

    ask(client)                                          # answered, 1 attempt
    ask(client)                                          # answered, 1 attempt
    client.post("/ask", json={"question": ""})           # invalid
    ask(make_client(FakeBackend(plan=reply("CANNOT_ANSWER: no"))))  # declined, 0 attempts
    ask(make_client(FakeBackend(plan=reply(error="API error 500: x"))))  # error

    m = client.get("/metrics").json()
    assert m["total_requests"] == 5
    assert m["by_status"] == {"answered": 2, "invalid": 1, "declined": 1, "error": 1}
    assert m["error_count"] == 1
    per_answer = (500 * 1 + 100 * 5) / 1_000_000
    # 2 answered (2 calls each), 1 declined (1 call), 1 error (1 call); invalid has no cost.
    assert m["total_cost_usd"] == pytest.approx(6 * per_answer, abs=1e-6)
    assert m["avg_cost_usd"] == pytest.approx(6 * per_answer / 4, abs=1e-6)
    assert m["avg_attempts"] == pytest.approx((1 + 1 + 0 + 0) / 4)
    assert 0 <= m["avg_latency_s"] <= m["p95_latency_s"] or m["p95_latency_s"] == 0
