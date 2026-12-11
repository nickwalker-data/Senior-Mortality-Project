# Spec: Text-to-SQL Agent as a FastAPI app in Docker (Phase C), with request monitoring

Goal: serve the Phase A agent (best setup: `--mode verify`) as a small web API, with monitoring
on every request, packaged in Docker and checked automatically in GitHub Actions. Nick's laptop
does not need Docker installed: CI builds and smoke-tests the image.

## Ground rules
- Do NOT read, print, or edit `.env`. Check variables only with python-dotenv, printing True/False.
- Reuse `text_to_sql/run_agent.py` and `run_eval.py`; don't change their behavior or CSV formats.
  If a small refactor is needed (e.g. a function that runs ONE question in verify mode and returns
  a dict), add it without changing existing outputs; all existing tests must still pass.
- Keys only come from environment variables at runtime. Never bake keys or the BigQuery key file
  into the image, the repo, logs, or responses. Add a `.dockerignore` that excludes `.env`,
  `*.json` key files, `.venv*`, `results/`, `.git`.
- Same SQL safety as today: SELECT only, dry run, 100 MB byte cap.
- ruff + pytest green. Tests are offline (no Claude or BigQuery calls).
- Keep it small: no auth system, no database, no frontend. One file for the app if possible.

## New file: `text_to_sql/api.py` (FastAPI)

### Endpoints
- `GET /health` -> `{"status": "ok", "version": "<git sha or 'dev'>"}`. No external calls.
- `POST /ask` with JSON `{"question": "<text>", "model": "claude-haiku-4-5" (optional)}`
  - Validates: question 3-500 chars; model must be in an allow-list
    (`claude-haiku-4-5`, `claude-sonnet-5-5`). Otherwise 422.
  - Runs ONE question through the agent in verify mode (planner, writer, code verifier,
    up to 2 retries; no judge).
  - Returns: `request_id, question, status (answered|declined|failed), sql, columns, rows
    (max 50), row_count, not_available (bool), attempts, cost_usd, latency_s`.
  - Errors from Claude or BigQuery -> HTTP 502 with a short message and the request_id.
    Never return stack traces, keys, or credential paths.
- `GET /metrics` -> summary of requests since the app started: total requests, by status,
  error count, avg and p95 latency, total and avg cost, avg attempts. (In memory is fine.)

### Monitoring (required)
- Middleware (or equivalent) logs one JSON line per HTTP request to
  `text_to_sql/logs/api_requests.jsonl` (path configurable by env var `API_LOG_PATH`):
  `request_id, started_at (UTC ISO), method, path, status_code, latency_s, model, outcome,
  attempts, cost_usd, bq_bytes_processed, error (short, redacted)`.
- Reuse the existing `redact()` so no secret ever lands in a log line.
- Also log per-step trace lines with the same fields as Phase A's trace, tagged with request_id.
- `logs/` is git-ignored.

### Running locally (README)
```
pip install -r requirements-api.txt
uvicorn text_to_sql.api:app --reload
# then: curl -X POST localhost:8000/ask -H "Content-Type: application/json" -d '{"question":"..."}'
```
Add `requirements-api.txt` with pinned `fastapi`, `uvicorn[standard]`, `httpx` (for tests)
and whatever the agent already needs (anthropic, google-cloud-bigquery, python-dotenv).

## Docker
- `Dockerfile` at repo root: `python:3.11-slim`, non-root user, install `requirements-api.txt`,
  copy only the code the app needs, expose 8000, `HEALTHCHECK` hitting `/health`,
  `CMD ["uvicorn", "text_to_sql.api:app", "--host", "0.0.0.0", "--port", "8000"]`.
- Runtime config by env vars only: `ANTHROPIC_API_KEY`, `GOOGLE_APPLICATION_CREDENTIALS`
  (path to a key file mounted at run time), `API_LOG_PATH`. Document the `docker run` command
  with `-e` and a read-only volume mount for the key file. Never `COPY` a key.

## CI: `.github/workflows/api-docker.yml`
On push/PR that touches `text_to_sql/**`, `Dockerfile`, `requirements-api.txt` or this workflow:
1. Build the image.
2. Run the container with NO keys and check `GET /health` returns 200 (curl with retries).
3. Check `POST /ask` without keys fails cleanly (HTTP 502/503 with a JSON error, no stack trace).
4. Run ruff + pytest (or rely on python-ci.yml if it already covers the new files).
Add a README badge for this workflow.

## Tests: `tests/test_api.py` (offline, FastAPI TestClient, fakes for agent + BigQuery)
1. `/health` returns 200 and the expected shape.
2. `/ask` happy path with a fake agent: answered, rows capped at 50, cost and latency present.
3. Declined question (CANNOT_ANSWER / NOT_AVAILABLE) -> status declined, 200.
4. Validation: empty, too long, and unknown model -> 422.
5. Upstream error from the fake agent -> 502, response has request_id, no traceback text.
6. Every request writes exactly one JSONL log line with all required fields (use tmp path).
7. No secret values appear in log lines or responses (set fake env values, assert absent).
8. `/metrics` counts and averages update correctly after a few fake requests.

## Build order
1. `api.py` + `tests/test_api.py` + requirements file; ruff + pytest green. Commit.
2. Dockerfile, `.dockerignore`, CI workflow, README section ("Agent API (Phase C)") with the run
   commands and one example request/response. Commit and push; confirm the new workflow passes.
3. Stop. Only if Nick says go: one real local call to `/ask` (a few cents), show the response,
   the request log line and `/metrics`.

## Out of scope
Auth, rate limiting, cloud deployment (Cloud Run is a possible later step), a web UI.
