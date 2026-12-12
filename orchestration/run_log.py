"""JSONL run log: one line per asset per run, with credential values removed.

Path: env var PIPELINE_LOG_PATH, default orchestration/logs/pipeline_runs.jsonl (git-ignored).
"""

from __future__ import annotations

import json
import os
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path

DEFAULT_LOG_PATH = Path(__file__).resolve().parent / "logs" / "pipeline_runs.jsonl"

# Mirrors text_to_sql/run_agent.py's redact(), plus the CI key variables.
SECRET_ENV_VARS = (
    "ANTHROPIC_API_KEY",
    "GOOGLE_APPLICATION_CREDENTIALS",
    "DBT_KEYFILE",
    "GCP_SA_KEY",
)
MAX_ERROR_CHARS = 300

RUN_LOG_FIELDS = (
    "run_id", "asset", "started_at", "duration_s", "status",
    "rows", "bytes_processed", "check_results", "error",
)


def redact(text: str) -> str:
    """Remove credential values from text that is about to be logged.

    Longest values first, so a secret that contains another one is still removed whole.
    """
    secrets = [(os.environ[var], var) for var in SECRET_ENV_VARS if os.environ.get(var)]
    for value, var in sorted(secrets, key=lambda s: len(s[0]), reverse=True):
        text = text.replace(value, f"[{var}]")
    return text


def short_error(exc: BaseException) -> str:
    """One redacted line, at most MAX_ERROR_CHARS long."""
    text = redact(f"{type(exc).__name__}: {exc}").replace("\n", " ")
    return text[:MAX_ERROR_CHARS]


def log_path() -> Path:
    return Path(os.environ.get("PIPELINE_LOG_PATH") or DEFAULT_LOG_PATH)


def utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


@dataclass
class RunRecord:
    run_id: str
    asset: str
    started_at: str = field(default_factory=utc_now_iso)
    duration_s: float = 0.0
    status: str = "success"          # success | failed | skipped
    rows: int | None = None
    bytes_processed: int | None = None
    check_results: dict[str, str] = field(default_factory=dict)
    error: str = ""


def write_record(record: RunRecord, path: Path | None = None) -> None:
    """Append one JSON line. The error text is redacted again here, as a last guard."""
    path = path or log_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    values = asdict(record)
    values["error"] = redact(values["error"])[:MAX_ERROR_CHARS]
    line = json.dumps({k: values[k] for k in RUN_LOG_FIELDS})
    with path.open("a", encoding="utf-8") as f:
        f.write(redact(line) + "\n")


@contextmanager
def track(run_id: str, asset: str, path: Path | None = None) -> Iterator[RunRecord]:
    """Time a block and write its RunRecord when it ends, marking it failed on an exception.

    The block fills in rows, bytes_processed and check_results on the yielded record.
    """
    record = RunRecord(run_id=run_id, asset=asset)
    start = time.perf_counter()
    try:
        yield record
    except BaseException as exc:
        record.status = "failed"
        record.error = short_error(exc)
        raise
    finally:
        record.duration_s = round(time.perf_counter() - start, 3)
        write_record(record, path)
