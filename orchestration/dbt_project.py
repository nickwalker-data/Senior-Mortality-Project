"""The existing cdc_dbt project as Dagster assets: manifest, source mapping, run-log lines."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from dagster import AssetKey, AssetSpec
from dagster_dbt import DagsterDbtTranslator, DbtProject

from orchestration.bq_load import REPO_ROOT, TABLES
from orchestration.run_log import RunRecord, write_record

DBT_DIR = REPO_ROOT / "cdc_dbt"
CI_PROFILES_DIR = DBT_DIR / "ci"


def resolve_profiles_dir(env: Mapping[str, str], home: Path) -> Path:
    """DBT_PROFILES_DIR if set; else ~/.dbt if it has a profiles.yml; else the repo's CI profile.

    The CI profile reads the key path from DBT_KEYFILE (see configure_dbt_env).
    """
    if env.get("DBT_PROFILES_DIR"):
        return Path(env["DBT_PROFILES_DIR"]).resolve()
    if (home / ".dbt" / "profiles.yml").exists():
        return home / ".dbt"
    return CI_PROFILES_DIR


def configure_dbt_env(profiles_dir: Path, env: dict[str, str] = os.environ) -> None:
    """With the CI profile, reuse GOOGLE_APPLICATION_CREDENTIALS (env or .env) as DBT_KEYFILE.

    Only the path is copied, never printed; run_log.redact() removes both variables' values.
    """
    if profiles_dir.resolve() != CI_PROFILES_DIR.resolve() or env.get("DBT_KEYFILE"):
        return
    if not env.get("GOOGLE_APPLICATION_CREDENTIALS") and env is os.environ:
        from dotenv import load_dotenv

        load_dotenv(REPO_ROOT / ".env", override=False)
    if env.get("GOOGLE_APPLICATION_CREDENTIALS"):
        env["DBT_KEYFILE"] = env["GOOGLE_APPLICATION_CREDENTIALS"]


PROFILES_DIR = resolve_profiles_dir(os.environ, Path.home())
configure_dbt_env(PROFILES_DIR)

# dbt from PATH, else next to this Python (a venv that was not activated).
DBT_EXECUTABLE = (shutil.which("dbt") or shutil.which("dbt", path=str(Path(sys.executable).parent))
                  or "dbt")

dbt_project = DbtProject(project_dir=DBT_DIR, profiles_dir=PROFILES_DIR,
                         dbt_executable=DBT_EXECUTABLE)


def _newest_source_mtime() -> float:
    files = [DBT_DIR / "dbt_project.yml"]
    for folder in ("models", "seeds", "tests", "macros", "snapshots"):
        files += [p for p in (DBT_DIR / folder).rglob("*") if p.is_file()]
    return max(p.stat().st_mtime for p in files)


def ensure_manifest() -> Path:
    """Run `dbt parse` (offline) if the manifest is missing or older than the project files."""
    manifest = dbt_project.manifest_path
    if not manifest.exists() or manifest.stat().st_mtime < _newest_source_mtime():
        env = {**os.environ, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}
        subprocess.run(
            [DBT_EXECUTABLE, "parse", "--quiet", "--profiles-dir", str(PROFILES_DIR)],
            cwd=DBT_DIR, env=env, check=True,
        )
    return manifest


class CdcTranslator(DagsterDbtTranslator):
    """Map source('cdc', <table>) to the Dagster load asset that writes that table."""

    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> AssetKey:
        if (dbt_resource_props["resource_type"] == "source"
                and dbt_resource_props["source_name"] == "cdc"
                and dbt_resource_props["name"] in TABLES):
            return AssetKey(TABLES[dbt_resource_props["name"]].asset)
        return super().get_asset_key(dbt_resource_props)

    def get_asset_spec(self, manifest: Mapping[str, Any], unique_id: str,
                       project: DbtProject | None) -> AssetSpec:
        """The seed cdc_weeks_per_year is a CSV written by cdc_extract, so it depends on it."""
        spec = super().get_asset_spec(manifest, unique_id, project)
        if unique_id.startswith("seed."):
            spec = spec.merge_attributes(deps=[AssetKey("cdc_extract")])
        return spec


_STATUS = {"success": "success", "pass": "success", "skipped": "skipped"}


def write_dbt_run_records(run_id: str, run_results: Mapping[str, Any],
                          manifest: Mapping[str, Any], path: Path | None = None) -> list[RunRecord]:
    """One run-log line per dbt model/seed in run_results.json, with its tests as check_results."""
    nodes = manifest["nodes"]
    tests_by_node: dict[str, dict[str, str]] = {}
    for result in run_results["results"]:
        node = nodes.get(result["unique_id"], {})
        if node.get("resource_type") != "test":
            continue
        targets = ([node["attached_node"]] if node.get("attached_node")
                   else node.get("depends_on", {}).get("nodes", []))
        for target in targets:
            tests_by_node.setdefault(target, {})[node["name"]] = result["status"]

    records = []
    for result in run_results["results"]:
        node = nodes.get(result["unique_id"], {})
        if node.get("resource_type") not in ("model", "seed", "snapshot"):
            continue
        adapter = result.get("adapter_response") or {}
        started = next((t.get("started_at") for t in result.get("timing", [])
                        if t.get("name") == "execute"), None)
        record = RunRecord(
            run_id=run_id,
            asset=node["name"],
            duration_s=round(float(result.get("execution_time") or 0.0), 3),
            status=_STATUS.get(result["status"], "failed"),
            rows=adapter.get("rows_affected"),
            bytes_processed=adapter.get("bytes_processed"),
            check_results=tests_by_node.get(result["unique_id"], {}),
            error="" if result["status"] in _STATUS else str(result.get("message") or ""),
        )
        if started:
            record.started_at = started if started.endswith(("Z", "+00:00")) else started + "Z"
        write_record(record, path)
        records.append(record)
    return records
