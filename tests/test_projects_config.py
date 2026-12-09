from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from pipelines.config.projects import get_project_config, list_project_configs

REPO_ROOT = Path(__file__).resolve().parents[1]


def _dbt_selector_names() -> set[str]:
    selectors = yaml.safe_load(
        (REPO_ROOT / "dbt" / "selectors.yml").read_text(encoding="utf-8")
    )
    return {selector["name"] for selector in selectors["selectors"]}


def test_get_project_config_respira_gold():
    project = get_project_config("respira_gold")

    assert project.project_code == "respira_gold"
    assert project.dbt_selector == "project_respira_gold"
    assert project.dbt_tests_selector == "project_respira_gold_tests"
    # The project has no seeds since station_status_seed.csv was replaced by the
    # backoffice's station_overrides table, so the seed stage is skipped.
    assert project.dbt_seed_selector is None
    assert project.dbt_seed_tests_selector is None
    assert project.schema_name == "respira_gold"
    assert project.downstream_projects == ("respira_private",)


def test_get_project_config_respira_private_has_no_inference():
    project = get_project_config("respira_private")

    assert project.project_code == "respira_private"
    assert project.schema_name == "respira_private"
    assert project.dbt_selector == "project_respira_private"
    assert project.dbt_tests_selector == "project_respira_private_tests"
    assert project.dbt_seed_selector is None
    assert project.dbt_seed_tests_selector is None
    # Institutional serving only: no ML tables may be provisioned for it.
    assert project.inference_enabled is False
    assert project.inference_source_table is None
    assert project.inference_runs_table is None
    assert project.inference_results_table is None
    assert project.downstream_projects == ()
    # Gold's inventory sync already registers every air-quality station; the
    # run must not repeat it for private.
    assert project.dbt_station_inventory_selector is None


def test_get_project_config_rejects_unknown_project():
    with pytest.raises(ValueError):
        get_project_config("unknown_project")


def test_list_project_configs_returns_registered_projects():
    project_codes = {project.project_code for project in list_project_configs()}
    assert {"respira_gold", "respira_private"} <= project_codes


def test_list_project_configs_orders_upstream_before_downstream():
    # canonical_measurement_backfill rebuilds every project in this order, and
    # respira_private reads gold's int_station_id_map.
    order = [project.project_code for project in list_project_configs()]
    for project in list_project_configs():
        for downstream in project.downstream_projects:
            assert order.index(project.project_code) < order.index(downstream)


def test_registered_projects_point_at_existing_dbt_selectors():
    selector_names = _dbt_selector_names()
    for project in list_project_configs():
        for selector in (
            project.dbt_selector,
            project.dbt_tests_selector,
            project.dbt_seed_selector,
            project.dbt_seed_tests_selector,
            project.dbt_station_inventory_selector,
        ):
            if selector is not None:
                assert selector in selector_names, (project.project_code, selector)
        for downstream in project.downstream_projects:
            get_project_config(downstream)


def test_project_config_accepts_valid_sql_identifiers():
    from pipelines.config.projects import ProjectConfig

    config = ProjectConfig(
        project_code="test_project",
        dbt_selector="project_test",
        dbt_tests_selector="project_test_tests",
        schema_name="test_schema",
        inference_enabled=False,
        inference_source_table="test_schema.source_table",
        inference_runs_table="test_schema.inference_runs",
        inference_results_table="test_schema.inference_results",
    )
    assert config.schema_name == "test_schema"


def test_project_config_without_inference_needs_no_inference_tables():
    from pipelines.config.projects import ProjectConfig

    config = ProjectConfig(
        project_code="test_project",
        dbt_selector="project_test",
        dbt_tests_selector="project_test_tests",
        schema_name="test_schema",
        inference_enabled=False,
    )
    assert config.inference_runs_table is None


def test_ensure_project_inference_tables_skips_projects_without_inference(
    monkeypatch,
):
    # warehouse_bootstrap calls this for every registered project; for
    # respira_private it must not create inference tables (nor the schema).
    from pipelines.tasks import db

    executed: list[list[str]] = []
    monkeypatch.setattr(
        db, "execute_statements", lambda _engine, stmts: executed.append(stmts)
    )

    db.ensure_project_inference_tables(object(), get_project_config("respira_private"))
    assert executed == []

    db.ensure_project_inference_tables(object(), get_project_config("respira_gold"))
    assert len(executed) == 1
    assert any("respira_gold.inference_runs" in stmt for stmt in executed[0])


def test_project_config_with_inference_requires_inference_tables():
    from pipelines.config.projects import ProjectConfig

    with pytest.raises(ValueError, match="inference_runs_table"):
        ProjectConfig(
            project_code="test_project",
            dbt_selector="project_test",
            dbt_tests_selector="project_test_tests",
            schema_name="test_schema",
            inference_enabled=True,
            inference_source_table="test_schema.source_table",
            inference_results_table="test_schema.inference_results",
        )


def test_project_config_rejects_itself_as_downstream():
    from pipelines.config.projects import ProjectConfig

    with pytest.raises(ValueError, match="downstream"):
        ProjectConfig(
            project_code="test_project",
            dbt_selector="project_test",
            dbt_tests_selector="project_test_tests",
            schema_name="test_schema",
            inference_enabled=False,
            downstream_projects=("test_project",),
        )


@pytest.mark.parametrize(
    "field_name,bad_value",
    [
        ("schema_name", "respira_gold; DROP TABLE--"),
        ("inference_source_table", "schema.table; DELETE FROM"),
        ("inference_runs_table", "UPPER_CASE_TABLE"),
        ("inference_results_table", "table with spaces"),
    ],
)
def test_project_config_rejects_unsafe_sql_identifiers(field_name, bad_value):
    from pipelines.config.projects import ProjectConfig

    defaults = {
        "project_code": "test",
        "dbt_selector": "sel",
        "dbt_tests_selector": "sel_tests",
        "schema_name": "safe_schema",
        "inference_enabled": False,
        "inference_source_table": "safe_schema.source",
        "inference_runs_table": "safe_schema.runs",
        "inference_results_table": "safe_schema.results",
    }
    defaults[field_name] = bad_value

    with pytest.raises(ValueError, match="unsafe SQL identifier"):
        ProjectConfig(**defaults)
