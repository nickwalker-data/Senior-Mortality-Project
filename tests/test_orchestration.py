"""Offline tests for the Dagster orchestration package: no CDC API, no BigQuery, no credentials.

The dbt manifest is built with `dbt parse` against cdc_dbt/ci/profiles.yml and a dummy key path,
which needs no connection.
"""

import json
import os
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

pytest.importorskip("dagster")
pytest.importorskip("dagster_dbt")

REPO_ROOT = Path(__file__).resolve().parent.parent
os.environ.setdefault("DBT_PROFILES_DIR", str(REPO_ROOT / "cdc_dbt" / "ci"))
os.environ.setdefault("DBT_KEYFILE", str(REPO_ROOT / "no-such-key.json"))

import yaml  # noqa: E402  (installed with dagster)
from dagster import (  # noqa: E402
    AssetCheckSeverity,
    AssetKey,
    Definitions,
    materialize,
)

from orchestration import assets as orch_assets  # noqa: E402
from orchestration.assets import (  # noqa: E402
    FRESHNESS_CHECK,
    BigQueryClient,
    cdc_extract,
    check_result,
    load_assets,
    run_extract,
)
from orchestration.bq_load import TABLES, LoadCheckError, load_with_checks  # noqa: E402
from orchestration.checks import (  # noqa: E402
    extract_checks,
    freshness_check,
    load_checks,
    schema_check,
)
from orchestration.dbt_project import write_dbt_run_records  # noqa: E402
from orchestration.definitions import defs  # noqa: E402
from orchestration.run_log import RUN_LOG_FIELDS, RunRecord, track, write_record  # noqa: E402

AGE_GROUPS = ["25-44", "45-64", "65-74", "75-84", "85 and older", "Under 25"]
YEARS = range(2015, 2023)
STATES = [f"S{i:02d}" for i in range(51)]
SECRET = "SENTINEL-not-a-real-key-7f3a"


@pytest.fixture(autouse=True)
def run_log_path(tmp_path, monkeypatch) -> Path:
    path = tmp_path / "pipeline_runs.jsonl"
    monkeypatch.setenv("PIPELINE_LOG_PATH", str(path))
    return path


def read_log(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


# --- Hand-made frames -------------------------------------------------------------------------

def good_national() -> pd.DataFrame:
    rows = [{"Year": y, "AgeGroup": a, "Deaths": 100_000} for y in YEARS for a in AGE_GROUPS]
    df = pd.DataFrame(rows)
    df.loc[(df["Year"] == 2015) & (df["AgeGroup"] == "25-44"), "Deaths"] = 124_889
    return df


def good_states() -> pd.DataFrame:
    return pd.DataFrame([{"State": s, "StateName": s, "Year": y, "Deaths65Plus": 1000}
                         for s in STATES for y in YEARS])


def raw_api_frames(newest_week: str = "2023-09-16T00:00:00.000"):
    """A fake soql(): API-shaped text frames, keyed by the query's $select."""
    national = good_national()
    states = good_states()
    weeks = pd.DataFrame([{"year": str(y), "week_ending_date": f"{y}-W{w}"}
                          for y in YEARS for w in range(53 if y == 2020 else 52)])
    by_select = {
        "max(week_ending_date) AS newest_week": pd.DataFrame([{"newest_week": newest_week}]),
        orch_assets.NATIONAL_QUERY["$select"]: pd.DataFrame({
            "year": national["Year"].astype(str),
            "age_group": national["AgeGroup"].map(
                lambda a: "85 years and older" if a.startswith("85") else f"{a} years"),
            "deaths": national["Deaths"].astype(str)}),
        orch_assets.STATES_QUERY["$select"]: pd.DataFrame({
            "state_abbreviation": states["State"], "jurisdiction": states["StateName"],
            "year": states["Year"].astype(str), "deaths": states["Deaths65Plus"].astype(str)}),
        orch_assets.WEEK_DATES_QUERY["$select"]: weeks,
    }
    return lambda params: by_select[params["$select"]].copy()


# --- Fake BigQuery ----------------------------------------------------------------------------

class FakeJob:
    def __init__(self, job_id: str, rows=None, output_bytes=None, total_bytes_processed=None):
        self.job_id = job_id
        self._rows = rows or []
        self.output_bytes = output_bytes
        self.total_bytes_processed = total_bytes_processed

    def result(self):
        return iter(self._rows)


class FakeBigQuery:
    """Records calls. Staging row counts come from the loaded file unless overridden."""

    def __init__(self, staging_rows_delta: int = 0, null_deaths: int = 0,
                 target_schema: list[tuple[str, str]] | None | str = "same"):
        """target_schema: "same" = real table matches staging (with legacy INTEGER names),
        None = real table doesn't exist, or an explicit [(name, type), ...]."""
        self.calls: list[tuple] = []
        self.loaded_rows: dict[str, int] = {}
        self.schemas: dict[str, list] = {}
        self.staging_rows_delta = staging_rows_delta
        self.null_deaths = null_deaths
        self.target_schema = target_schema

    def get_table(self, table_id):
        from google.api_core.exceptions import NotFound
        from google.cloud import bigquery

        if table_id.endswith("_staging"):
            schema = self.schemas[table_id]
        elif self.target_schema is None:
            raise NotFound(table_id)
        elif self.target_schema == "same":
            schema = [(n, "INTEGER" if t == "INT64" else t) for n, t in self.last_schema]
        else:
            schema = self.target_schema
        return SimpleNamespace(schema=[bigquery.SchemaField(n, t) for n, t in schema])

    def load_table_from_file(self, f, table_id, job_config):
        rows = len(f.read().decode().strip().splitlines()) - job_config.skip_leading_rows
        self.loaded_rows[table_id] = rows
        self.schemas[table_id] = [(f.name, f.field_type) for f in job_config.schema]
        self.last_schema = self.schemas[table_id]   # the real table checked next is this one's
        self.calls.append(("load", table_id))
        return FakeJob(f"load-{len(self.calls)}", output_bytes=rows * 10)

    def query(self, sql):
        table_id = sql.split("`")[1]
        self.calls.append(("query", table_id))
        n = self.loaded_rows[table_id] + self.staging_rows_delta
        return FakeJob(f"query-{len(self.calls)}", rows=[{"n": n, "null_deaths": self.null_deaths}],
                       total_bytes_processed=1234)

    def copy_table(self, source, destination, job_config):
        self.calls.append(("copy", source, destination))
        return FakeJob(f"copy-{len(self.calls)}")


def fake_bq_resource(client: FakeBigQuery) -> BigQueryClient:
    class _Fake(BigQueryClient):
        def get_client(self):
            return client
    return _Fake()


@pytest.fixture
def tmp_outputs(tmp_path, monkeypatch) -> dict[str, Path]:
    """Point the extract's CSV outputs (and the loads' inputs) at tmp_path."""
    for key in list(orch_assets.OUTPUT_FILES):
        monkeypatch.setitem(orch_assets.OUTPUT_FILES, key, tmp_path / f"{key}.csv")
    return orch_assets.OUTPUT_FILES


# --- 1. Definitions load ----------------------------------------------------------------------

def test_defs_load_and_validate():
    Definitions.validate_loadable(defs)
    assert defs.resolve_job_def("cdc_pipeline_job") is not None
    schedule = defs.resolve_schedule_def("cdc_pipeline_daily")
    assert schedule.job_name == "cdc_pipeline_job"
    assert schedule.default_status.value == "STOPPED"


# --- 2. Asset graph order ---------------------------------------------------------------------

def parents(graph, name: str) -> set[str]:
    return {k.to_user_string() for k in graph.get(AssetKey(name)).parent_keys}


def test_asset_graph_order_extract_then_loads_then_dbt():
    graph = defs.resolve_asset_graph()
    assert parents(graph, "cdc_extract") == set()
    assert parents(graph, "bq_us_deaths_by_age_year") == {"cdc_extract"}
    assert parents(graph, "bq_state_deaths_65plus") == {"cdc_extract"}
    assert parents(graph, "stg_us_deaths_by_age_year") == {"bq_us_deaths_by_age_year"}
    assert parents(graph, "stg_state_deaths_65plus") == {"bq_state_deaths_65plus"}
    assert parents(graph, "cdc_weeks_per_year") == {"cdc_extract"}
    assert "stg_us_deaths_by_age_year" in parents(graph, "fct_excess_deaths_by_age")
    assert parents(graph, "mart_senior_dashboard") == {
        "fct_excess_deaths_by_age", "fct_state_65plus_excess"}
    # weekly_deaths_plain stays an external source: nothing in the pipeline writes it.
    assert parents(graph, "stg_weekly_deaths") == {"cdc/weekly_deaths_plain"}
    assert not graph.get(AssetKey(["cdc", "weekly_deaths_plain"])).is_materializable


def test_load_targets_match_dbt_source_identifiers():
    sources = yaml.safe_load((REPO_ROOT / "cdc_dbt/models/staging/_sources.yml").read_text())
    tables = {t["name"]: t.get("identifier", t["name"]) for t in sources["sources"][0]["tables"]}
    for source, table in TABLES.items():
        assert table.target == tables[source]
        assert table.staging == f"{source}_staging"


# --- 3. Extract checks ------------------------------------------------------------------------

def test_extract_checks_pass_on_good_frames():
    outcomes = extract_checks(good_national(), good_states())
    assert [o.name for o in outcomes] == [
        "national_row_count", "state_row_count", "deaths_2015_ages_25_44"]
    assert all(o.passed for o in outcomes)


def test_extract_checks_fail_on_wrong_row_counts():
    outcomes = {o.name: o for o in extract_checks(good_national().iloc[:-1],
                                                  good_states().iloc[:-2])}
    assert not outcomes["national_row_count"].passed
    assert outcomes["national_row_count"].metadata == {"rows": 47, "expected": 48}
    assert not outcomes["state_row_count"].passed
    assert outcomes["deaths_2015_ages_25_44"].passed


def test_extract_checks_fail_on_wrong_2015_total():
    national = good_national()
    national.loc[(national["Year"] == 2015) & (national["AgeGroup"] == "25-44"), "Deaths"] = 1
    outcomes = {o.name: o for o in extract_checks(national, good_states())}
    assert not outcomes["deaths_2015_ages_25_44"].passed
    assert outcomes["deaths_2015_ages_25_44"].metadata["value"] == 1
    national = good_national().query("not (Year == 2015 and AgeGroup == '25-44')")
    assert not {o.name: o for o in extract_checks(national, good_states())}[
        "deaths_2015_ages_25_44"].passed


def test_run_extract_cleans_api_frames_with_the_pull_functions():
    frames = run_extract(fetch=raw_api_frames())
    assert len(frames.national) == 48 and len(frames.states) == 408
    assert set(frames.national["AgeGroup"]) == set(AGE_GROUPS)
    assert dict(zip(frames.weeks["death_year"], frames.weeks["weeks_in_year"], strict=True))[
        2020] == 53
    assert frames.newest_week == date(2023, 9, 16)


def test_failed_extract_check_blocks_loads_and_keeps_csvs(monkeypatch, tmp_outputs,
                                                          run_log_path):
    bad = raw_api_frames()
    monkeypatch.setattr(orch_assets, "run_extract",
                        lambda: run_extract(fetch=lambda p: bad(p).iloc[:-1]
                                            if p is orch_assets.STATES_QUERY else bad(p)))
    client = FakeBigQuery()
    result = materialize([cdc_extract, *load_assets],
                         resources={"bigquery": fake_bq_resource(client)}, raise_on_error=False)
    assert not result.success
    assert client.calls == []                          # no load ran
    assert not any(p.exists() for p in tmp_outputs.values())   # last good CSVs untouched
    checks = {e.check_name: e.passed for e in result.get_asset_check_evaluations()}
    assert checks["state_row_count"] is False and checks["national_row_count"] is True
    lines = read_log(run_log_path)
    assert [line["asset"] for line in lines] == ["cdc_extract"]
    assert lines[0]["status"] == "failed"
    assert lines[0]["check_results"]["state_row_count"] == "failed"


# --- 4. Load helper with a fake BigQuery client -----------------------------------------------

@pytest.fixture
def csv_file(tmp_path) -> Path:
    path = tmp_path / "us.csv"
    good_national().head(3).to_csv(path, index=False)
    return path


def test_load_writes_staging_first_then_replaces_real_table(csv_file):
    client = FakeBigQuery()
    table = TABLES["us_deaths_by_age_year"]
    result = load_with_checks(client, table, project="p", csv_path=csv_file)
    staging, target = "p.CDC.us_deaths_by_age_year_staging", "p.CDC.us deaths by age year"
    assert client.calls == [("load", staging), ("query", staging), ("copy", staging, target)]
    assert result.rows == 3
    assert result.bytes_processed == 30 + 1234
    assert set(result.job_ids) == {"load", "check", "copy"}
    assert [o.name for o in result.outcomes] == [
        "staging_row_count_matches_csv", "staging_no_null_deaths", "staging_schema_matches_target"]
    assert all(o.passed for o in result.outcomes)    # INTEGER and INT64 count as the same type


STATE_SCHEMA = [("State", "STRING"), ("StateName", "STRING"), ("Year", "INTEGER"),
                ("Deaths65Plus", "INTEGER")]


@pytest.mark.parametrize("client, failed", [
    (FakeBigQuery(staging_rows_delta=-1), "staging_row_count_matches_csv"),
    (FakeBigQuery(null_deaths=2), "staging_no_null_deaths"),
    (FakeBigQuery(target_schema=[*STATE_SCHEMA[:3], ("Deaths65Plus", "FLOAT")]),
     "staging_schema_matches_target"),                       # type changed
    (FakeBigQuery(target_schema=[*STATE_SCHEMA[:3], ("Deaths_65_Plus", "INTEGER")]),
     "staging_schema_matches_target"),                       # column renamed
    (FakeBigQuery(target_schema=STATE_SCHEMA[:3]), "staging_schema_matches_target"),  # dropped
])
def test_load_leaves_real_table_untouched_when_checks_fail(csv_file, client, failed):
    with pytest.raises(LoadCheckError) as err:
        load_with_checks(client, TABLES["state_deaths_65plus"], project="p", csv_path=csv_file)
    assert not any(call[0] == "copy" for call in client.calls)
    assert failed in str(err.value) and "left unchanged" in str(err.value)
    assert [o.name for o in err.value.outcomes if not o.passed] == [failed]


def test_load_creates_real_table_when_it_does_not_exist(csv_file):
    client = FakeBigQuery(target_schema=None)
    result = load_with_checks(client, TABLES["us_deaths_by_age_year"], project="p",
                              csv_path=csv_file)
    schema = next(o for o in result.outcomes if o.name == "staging_schema_matches_target")
    assert schema.passed and schema.metadata["target_exists"] is False
    assert client.calls[-1][0] == "copy"


def test_schema_mismatch_message_shows_both_schemas():
    outcome = schema_check([("Year", "INT64"), ("Deaths", "STRING")],
                           [("Year", "INTEGER"), ("Deaths", "INTEGER")])
    assert not outcome.passed
    assert outcome.metadata == {"target_exists": True, "staging": "Year INT64, Deaths STRING",
                                "target": "Year INT64, Deaths INT64"}


def test_load_checks_values():
    assert all(o.passed for o in load_checks(staging_rows=48, csv_rows=48, null_deaths=0))
    assert not load_checks(staging_rows=47, csv_rows=48, null_deaths=0)[0].passed
    assert not load_checks(staging_rows=48, csv_rows=48, null_deaths=1)[1].passed


# --- 5. Freshness warns but does not block ----------------------------------------------------

def test_freshness_check_warns_when_stale():
    fresh = freshness_check(date(2026, 12, 1), today=date(2026, 12, 11))
    stale = freshness_check(date(2023, 9, 16), today=date(2026, 12, 11))
    assert fresh.passed and not stale.passed
    assert stale.metadata["age_days"] > 21
    assert check_result(stale, "cdc_extract", warn_only=True).severity == AssetCheckSeverity.WARN
    spec = next(s for s in cdc_extract.check_specs if s.name == FRESHNESS_CHECK)
    assert spec.blocking is False
    assert all(s.blocking for s in cdc_extract.check_specs if s.name != FRESHNESS_CHECK)


def test_stale_data_does_not_block_the_loads(monkeypatch, tmp_outputs, run_log_path):
    fetch = raw_api_frames(newest_week="2023-09-16T00:00:00.000")
    monkeypatch.setattr(orch_assets, "run_extract", lambda: run_extract(fetch=fetch))
    client = FakeBigQuery()
    result = materialize([cdc_extract, *load_assets],
                         resources={"bigquery": fake_bq_resource(client)})
    assert result.success
    freshness = next(e for e in result.get_asset_check_evaluations()
                     if e.check_name == FRESHNESS_CHECK)
    assert freshness.passed is False and freshness.severity == AssetCheckSeverity.WARN
    assert sum(call[0] == "copy" for call in client.calls) == 2     # both real tables replaced
    assert len(pd.read_csv(tmp_outputs["us_deaths_by_age_year"])) == 48

    lines = read_log(run_log_path)
    assert sorted(line["asset"] for line in lines) == [
        "bq_state_deaths_65plus", "bq_us_deaths_by_age_year", "cdc_extract"]
    assert {line["run_id"] for line in lines} == {result.run_id}
    extract = next(line for line in lines if line["asset"] == "cdc_extract")
    assert extract["status"] == "success" and extract["rows"] == 48 + 408
    assert extract["check_results"][FRESHNESS_CHECK] == "warn"
    load = next(line for line in lines if line["asset"] == "bq_state_deaths_65plus")
    assert load["rows"] == 408 and load["bytes_processed"] == 4080 + 1234
    assert load["check_results"] == {"staging_row_count_matches_csv": "passed",
                                     "staging_no_null_deaths": "passed",
                                     "staging_schema_matches_target": "passed"}


# --- 6. JSONL run log -------------------------------------------------------------------------

def test_run_log_writes_one_line_with_all_fields(run_log_path):
    with track("run-1", "cdc_extract") as record:
        record.rows = 456
        record.check_results = {"national_row_count": "passed"}
    (line,) = read_log(run_log_path)
    assert tuple(line) == RUN_LOG_FIELDS
    assert line["run_id"] == "run-1" and line["status"] == "success" and line["rows"] == 456
    assert line["started_at"].endswith("+00:00")
    assert isinstance(line["duration_s"], float) and line["error"] == ""


def test_run_log_redacts_secrets_on_failure(run_log_path, monkeypatch):
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", SECRET)
    monkeypatch.setenv("DBT_KEYFILE", SECRET + "-dbt")
    with pytest.raises(RuntimeError), track("run-2", "bq_state_deaths_65plus"):
        raise RuntimeError(f"could not open {SECRET}\n" + "x" * 1000)
    write_record(RunRecord(run_id="run-2", asset="other", error=f"key at {SECRET}-dbt"))
    text = run_log_path.read_text(encoding="utf-8")
    assert SECRET not in text
    first, second = read_log(run_log_path)
    assert first["status"] == "failed"
    assert "[GOOGLE_APPLICATION_CREDENTIALS]" in first["error"]
    assert len(first["error"]) <= 300 and "\n" not in first["error"]
    assert "[DBT_KEYFILE]" in second["error"]


def test_dbt_run_results_become_one_line_per_model(run_log_path, monkeypatch):
    monkeypatch.setenv("GCP_SA_KEY", SECRET)
    manifest = {"nodes": {
        "model.cdc_dbt.stg_a": {"resource_type": "model", "name": "stg_a"},
        "model.cdc_dbt.fct_b": {"resource_type": "model", "name": "fct_b"},
        "seed.cdc_dbt.weeks": {"resource_type": "seed", "name": "weeks"},
        "test.cdc_dbt.not_null_a": {"resource_type": "test", "name": "not_null_a",
                                    "attached_node": "model.cdc_dbt.stg_a"},
        "test.cdc_dbt.assert_b": {"resource_type": "test", "name": "assert_b",
                                  "depends_on": {"nodes": ["model.cdc_dbt.fct_b"]}},
    }}
    run_results = {"results": [
        {"unique_id": "seed.cdc_dbt.weeks", "status": "success", "execution_time": 1.2,
         "adapter_response": {"rows_affected": 9}},
        {"unique_id": "model.cdc_dbt.stg_a", "status": "success", "execution_time": 0.5,
         "adapter_response": {"bytes_processed": 100},
         "timing": [{"name": "execute", "started_at": "2026-12-11T10:00:00.000000Z"}]},
        {"unique_id": "test.cdc_dbt.not_null_a", "status": "pass"},
        {"unique_id": "model.cdc_dbt.fct_b", "status": "error", "execution_time": 0.1,
         "message": f"Access denied for key {SECRET}"},
        {"unique_id": "test.cdc_dbt.assert_b", "status": "skipped"},
    ]}
    write_dbt_run_records("run-3", run_results, manifest)
    lines = {line["asset"]: line for line in read_log(run_log_path)}
    assert set(lines) == {"weeks", "stg_a", "fct_b"}
    assert all(tuple(line) == RUN_LOG_FIELDS for line in lines.values())
    assert lines["weeks"]["rows"] == 9
    assert lines["stg_a"]["check_results"] == {"not_null_a": "pass"}
    assert lines["stg_a"]["started_at"] == "2026-12-11T10:00:00.000000Z"
    assert lines["fct_b"]["status"] == "failed"
    assert lines["fct_b"]["check_results"] == {"assert_b": "skipped"}
    assert SECRET not in run_log_path.read_text(encoding="utf-8")


# --- dbt profile fallback ---------------------------------------------------------------------

def test_profiles_dir_prefers_env_then_home_then_repo_ci_profile(tmp_path):
    from orchestration.dbt_project import CI_PROFILES_DIR, resolve_profiles_dir

    assert resolve_profiles_dir({"DBT_PROFILES_DIR": str(tmp_path)}, tmp_path) == tmp_path
    assert resolve_profiles_dir({}, tmp_path) == CI_PROFILES_DIR          # no ~/.dbt
    (tmp_path / ".dbt").mkdir()
    (tmp_path / ".dbt" / "profiles.yml").write_text("cdc_dbt: {}\n")
    assert resolve_profiles_dir({}, tmp_path) == tmp_path / ".dbt"


def test_ci_profile_reuses_google_credentials_path_as_dbt_keyfile(tmp_path):
    from orchestration.dbt_project import CI_PROFILES_DIR, configure_dbt_env

    env = {"GOOGLE_APPLICATION_CREDENTIALS": "/keys/bq.json"}
    configure_dbt_env(CI_PROFILES_DIR, env)
    assert env["DBT_KEYFILE"] == "/keys/bq.json"

    env = {"GOOGLE_APPLICATION_CREDENTIALS": "/keys/bq.json", "DBT_KEYFILE": "/ci/key.json"}
    configure_dbt_env(CI_PROFILES_DIR, env)                               # explicit value wins
    assert env["DBT_KEYFILE"] == "/ci/key.json"

    env = {"GOOGLE_APPLICATION_CREDENTIALS": "/keys/bq.json"}
    configure_dbt_env(tmp_path, env)                                      # a user's own profile
    assert "DBT_KEYFILE" not in env
