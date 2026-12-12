"""Dagster orchestration of the CDC pipeline: extract -> load -> dbt build -> checks.

Run the UI with `dagster dev -m orchestration.definitions`. Spec: docs/dagster_spec.md.
"""
