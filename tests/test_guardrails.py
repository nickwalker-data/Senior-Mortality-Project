"""Offline tests of the single-SELECT guardrail on model-written SQL.

Two layers protect BigQuery: is_single_statement() rejects stacked statements before
anything is sent, and run_sql() dry-runs the query and refuses anything that isn't a
SELECT or would scan more than the byte cap. A fake client stands in for BigQuery,
so nothing here touches the network.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

from run_eval import MAX_BYTES_BILLED, is_single_statement, run_sql


class FakeBigQuery:
    """Records each query and answers dry runs with a chosen statement type and size."""

    def __init__(self, statement_type: str = "SELECT", bytes_processed: int = 1_000,
                 rows: list[dict[str, Any]] | None = None) -> None:
        self.statement_type = statement_type
        self.bytes_processed = bytes_processed
        self.rows = rows or []
        self.calls: list[tuple[str, Any]] = []  # (sql, job_config)

    def query(self, sql: str, job_config: Any) -> SimpleNamespace:
        self.calls.append((sql, job_config))
        if job_config.dry_run:
            return SimpleNamespace(statement_type=self.statement_type,
                                   total_bytes_processed=self.bytes_processed)
        rows = [SimpleNamespace(values=lambda r=r: list(r.values())) for r in self.rows]
        return SimpleNamespace(result=lambda timeout: rows)

    @property
    def executed(self) -> list[tuple[str, Any]]:
        """Real (non-dry-run) queries."""
        return [c for c in self.calls if not c[1].dry_run]


def test_single_statement_allows_trailing_semicolon_comments_and_ctes() -> None:
    assert is_single_statement("SELECT 1")
    assert is_single_statement("SELECT 1;")
    assert is_single_statement("SELECT 1 -- done; really\n;")
    assert is_single_statement("WITH t AS (SELECT 1 AS x)\nSELECT x FROM t;")


def test_semicolons_inside_strings_and_identifiers_are_ignored() -> None:
    assert is_single_statement("SELECT ';' AS x;")
    assert is_single_statement('SELECT "a;b" AS x')
    assert is_single_statement("SELECT 'it\\'s; fine' AS x")
    assert is_single_statement("SELECT * FROM `proj.ds.odd;name`")


def test_stacked_statements_are_detected() -> None:
    assert not is_single_statement("SELECT 1; DROP TABLE t")
    assert not is_single_statement("SELECT 1;\nDELETE FROM t WHERE TRUE;")
    assert not is_single_statement("SELECT ';'; TRUNCATE TABLE t")


def test_run_sql_rejects_stacked_statements_before_calling_bigquery() -> None:
    bq = FakeBigQuery()
    out = run_sql(bq, "SELECT 1; DROP TABLE t")
    assert out["error"] == "multiple SQL statements"
    assert out["rows"] is None
    assert bq.calls == []


def test_run_sql_refuses_non_select_statements_after_dry_run() -> None:
    for stmt in ("DELETE", "DROP_TABLE", "INSERT", "CREATE_TABLE_AS_SELECT", "SCRIPT"):
        bq = FakeBigQuery(statement_type=stmt)
        out = run_sql(bq, "DELETE FROM t WHERE TRUE")
        assert out["error"] == f"refused non-SELECT statement ({stmt})"
        assert out["rows"] is None
        assert len(bq.calls) == 1 and bq.executed == [], f"{stmt} must never execute"


def test_run_sql_refuses_queries_over_the_byte_cap() -> None:
    bq = FakeBigQuery(bytes_processed=MAX_BYTES_BILLED + 1)
    out = run_sql(bq, "SELECT * FROM big")
    assert "(> cap)" in out["error"]
    assert bq.executed == []


def test_run_sql_executes_a_select_with_the_byte_cap_set() -> None:
    bq = FakeBigQuery(rows=[{"year": 2020, "deaths": 10}, {"year": 2021, "deaths": 12}])
    out = run_sql(bq, "SELECT year, deaths FROM t")
    assert out["error"] == ""
    assert out["rows"] == [(2020, 10), (2021, 12)]
    assert bq.calls[0][1].dry_run is True
    assert len(bq.executed) == 1
    assert bq.executed[0][1].maximum_bytes_billed == MAX_BYTES_BILLED
