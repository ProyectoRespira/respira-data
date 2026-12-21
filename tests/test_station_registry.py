"""Unit and contract tests for the station registry, catalog and policy view.

The behaviour against a real PostgreSQL (concurrency, retirement, the policy
precedence) is in test_station_registry_postgres.py; these run without one.
"""

from __future__ import annotations

import logging
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from pipelines.config.projects import ProjectConfig, get_project_config
from pipelines.flows import dbt_build as dbt_build_module
from pipelines.flows import project_pipeline as pipeline_module
from pipelines.flows import warehouse_bootstrap as warehouse_bootstrap_flow
from pipelines.tasks import db
from pipelines.tasks.station_registry import (
    CatalogSyncResult,
    InventorySyncResult,
    RegistrySyncResult,
    _relation,
    plan_initial_load,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
VIEWS_SQL = REPO_ROOT / "pipelines/sql/06_respira_control_views.sql"
SEED_SQL = REPO_ROOT / "pipelines/sql/07_station_registry_seed.sql"


def _read(relative_path: str) -> str:
    return (REPO_ROOT / relative_path).read_text(encoding="utf-8")


# --------------------------------------------------------------------------
# plan_initial_load
# --------------------------------------------------------------------------


def test_initial_load_plan_inserts_every_gold_pair_into_an_empty_registry():
    plan = plan_initial_load([("B", 2), ("A", 1)], [])

    assert not plan.blocked
    assert plan.to_insert == (("A", 1), ("B", 2))
    assert plan.already_registered == ()


def test_initial_load_plan_is_a_noop_once_loaded_and_reports_registry_only_rows():
    plan = plan_initial_load([("A", 1)], [("A", 1), ("RETIRED", 7)])

    assert not plan.blocked
    assert plan.to_insert == ()
    assert plan.already_registered == ("A",)
    assert plan.registry_only == ("RETIRED",)


@pytest.mark.parametrize(
    ("current", "registry", "fragment"),
    [
        ([("A", 1), ("A", 2)], [], "station_code A appears 2 times"),
        ([("A", 1), ("B", 1)], [], "id 1 is used by 2 codes"),
        ([(None, 1)], [], "has no station_code"),
        ([("A", None)], [], "gold station A has no id"),
        ([("A", 1)], [("A", 5)], "has id 1 in gold but 5 in the registry"),
        ([("A", 1)], [("Z", 1)], "id 1 belongs to A in gold but to Z"),
    ],
)
def test_initial_load_plan_blocks_on_every_ambiguity(current, registry, fragment):
    plan = plan_initial_load(current, registry)

    assert plan.blocked
    assert any(fragment in message for message in plan.ambiguities)


def test_initial_load_plan_report_lists_differences():
    plan = plan_initial_load([("A", 1), ("B", 2)], [("A", 1), ("C", 3)])
    report = "\n".join(plan.report_lines())

    assert "to insert: 1" in report
    assert "insert B -> 2" in report
    assert "registry only: C" in report


@pytest.mark.parametrize("schema", ["respira_gold; drop", "Respira", "a.b", ""])
def test_relation_rejects_unsafe_schema_names(schema):
    with pytest.raises(ValueError):
        _relation(schema, "stations")


# --------------------------------------------------------------------------
# 06_respira_control_views.sql
# --------------------------------------------------------------------------


def test_views_sql_contains_no_percent_sign_anywhere():
    # Same psycopg trap as 04_station_overrides_table.sql: the driver rejects a
    # percent sign even inside a comment.
    assert "%" not in VIEWS_SQL.read_text(encoding="utf-8")


def test_views_sql_is_idempotent_qualified_and_grants_select_only():
    sql = VIEWS_SQL.read_text(encoding="utf-8").format(backend_role="backenduser")

    assert "create or replace view respira_control.effective_station_policy" in sql
    assert (
        "grant select on respira_control.effective_station_policy to backenduser" in sql
    )
    assert "from pg_roles where rolname = 'backenduser'" in sql
    assert "Role backenduser not found" in sql
    executable = "\n".join(
        line for line in sql.splitlines() if not line.strip().startswith("--")
    ).lower()
    assert "grant insert" not in executable
    assert "grant create" not in executable


def test_views_sql_splits_with_the_do_block_intact():
    sql = VIEWS_SQL.read_text(encoding="utf-8").format(backend_role="backenduser")
    statements = db._split_sql_statements(sql)

    do_blocks = [stmt for stmt in statements if "do $$" in stmt]
    assert len(do_blocks) == 1
    assert do_blocks[0].rstrip().endswith("$$")


def test_ensure_respira_control_views_renders_role_and_propagates_failures(
    monkeypatch,
):
    captured: dict[str, object] = {}
    monkeypatch.setattr(
        db, "execute_statements", lambda _e, stmts: captured.update(stmts=stmts)
    )
    db.ensure_respira_control_views(object(), backend_role="someotherrole")
    assert any("someotherrole" in stmt for stmt in captured["stmts"])
    assert not any("{backend_role}" in stmt for stmt in captured["stmts"])

    error = db.SQLAlchemyError("boom")

    def _raise(_engine, _statements):
        raise error

    monkeypatch.setattr(db, "execute_statements", _raise)
    with pytest.raises(RuntimeError) as excinfo:
        db.ensure_respira_control_views(object(), backend_role="backenduser")
    assert excinfo.value.__cause__ is error

    with pytest.raises(ValueError):
        db.ensure_respira_control_views(object(), backend_role="x; drop")


def test_warehouse_bootstrap_creates_the_views_after_the_tables(monkeypatch):
    calls: list[str] = []

    class _Engine:
        def dispose(self):
            calls.append("dispose")

    monkeypatch.setattr(
        warehouse_bootstrap_flow, "get_engine", lambda _settings: _Engine()
    )
    monkeypatch.setattr(warehouse_bootstrap_flow, "list_project_configs", lambda: [])
    for name in (
        "ensure_ops_audit_tables",
        "ensure_station_overrides_table",
        "ensure_respira_gold_backend_grants",
    ):
        monkeypatch.setattr(
            warehouse_bootstrap_flow,
            name,
            lambda _engine, _n=name, **_kw: calls.append(_n),
        )
    if hasattr(warehouse_bootstrap_flow, "ensure_respira_control"):
        monkeypatch.setattr(
            warehouse_bootstrap_flow,
            "ensure_respira_control",
            lambda _engine, **_kw: calls.append("ensure_respira_control"),
        )
    monkeypatch.setattr(
        warehouse_bootstrap_flow,
        "ensure_respira_control_views",
        lambda _engine, **kw: calls.append(f"views:{kw['backend_role']}"),
    )
    monkeypatch.setattr(
        warehouse_bootstrap_flow,
        "ensure_station_registry_seed_table",
        lambda _engine: calls.append("seed_table"),
    )
    monkeypatch.setattr(
        warehouse_bootstrap_flow,
        "ensure_backend_migration_reads",
        lambda _engine, **kw: calls.append(f"migration_reads:{kw['migration_role']}"),
    )

    # Called through .fn with a plain logger so the test does not depend on a
    # Prefect run context.
    monkeypatch.setattr(
        warehouse_bootstrap_flow, "get_run_logger", lambda: logging.getLogger("t")
    )
    flow_fn = warehouse_bootstrap_flow.warehouse_bootstrap
    getattr(flow_fn, "fn", flow_fn)()

    views = next(call for call in calls if call.startswith("views:"))
    assert views != "views:"
    if "ensure_respira_control" in calls:
        assert calls.index("ensure_respira_control") < calls.index(views)
        assert calls.index("ensure_respira_control") < calls.index("seed_table")
    assert "seed_table" in calls
    # The migrator's grant on station_id_registry needs respira_control.
    assert calls.index("seed_table") < calls.index("migration_reads:django_migrator")
    assert calls[-1] == "dispose"


# --------------------------------------------------------------------------
# dbt and pipeline wiring
# --------------------------------------------------------------------------


def test_station_id_map_reads_the_registry_instead_of_numbering_rows():
    sql = _read("dbt/models/projects/respira_gold/gold/int_station_id_map.sql")
    executable = "\n".join(
        line for line in sql.splitlines() if not line.strip().startswith("--")
    )

    assert "row_number" not in executable
    assert "source('respira_control', 'station_id_registry')" in executable


def test_unregistered_station_fails_the_project_tests():
    schema = _read("dbt/models/projects/respira_gold/schema.yml")
    sources = _read("dbt/models/projects/respira_gold/sources.yml")

    assert "to: source('respira_control', 'station_id_registry')" in schema
    assert "- name: respira_control" in sources
    assert "schema: respira_control" in sources


def test_respira_gold_runs_the_station_inventory_stage():
    project = get_project_config("respira_gold")
    selectors = _read("dbt/selectors.yml")

    assert project.dbt_station_inventory_selector
    assert f"- name: {project.dbt_station_inventory_selector}" in selectors


def _project(selector: str | None) -> ProjectConfig:
    return ProjectConfig(
        project_code="respira_gold",
        dbt_selector="project_respira_gold",
        dbt_tests_selector="project_respira_gold_tests",
        schema_name="respira_gold",
        inference_enabled=False,
        inference_source_table="respira_gold.station_inference_features",
        inference_runs_table="respira_gold.inference_runs",
        inference_results_table="respira_gold.inference_results",
        dbt_station_inventory_selector=selector,
    )


def _run_pipeline(project: ProjectConfig, *, inventory_status: str = "success"):
    order: list[str] = []
    ok = SimpleNamespace(status="success", command="dbt", run_results_path=None)

    def _run(_settings, selector, vars_payload=None):
        order.append(f"run:{selector}")
        if selector == project.dbt_station_inventory_selector:
            return SimpleNamespace(
                status=inventory_status, command="dbt run", run_results_path=None
            )
        return ok

    registry = SimpleNamespace(
        inventory_count=2, assigned=(), retired=(), reactivated=()
    )
    catalog = SimpleNamespace(station_count=2, removed=())
    patches = {
        "_git_sha": MagicMock(return_value=None),
        "get_flow_context": MagicMock(return_value={}),
        "get_run_logger": MagicMock(return_value=logging.getLogger("t")),
        "ensure_ops_audit_tables": MagicMock(),
        "get_engine": MagicMock(return_value=MagicMock()),
        "get_settings": MagicMock(
            return_value=SimpleNamespace(
                DBT_TARGET="prod",
                SLACK_WEBHOOK_URL=None,
                ROUTING_MODE="report",
                ROUTING_ENFORCE_MIN_PUBLIC_STATIONS=1,
            )
        ),
        "get_project_config": MagicMock(return_value=project),
        "dbt_deps": MagicMock(side_effect=lambda _s: order.append("deps") or ok),
        "dbt_run_selector": MagicMock(side_effect=_run),
        "dbt_test_selector": MagicMock(
            side_effect=lambda _s, selector, vars_payload=None: (
                order.append("test") or ok
            )
        ),
        "_summary_from_result": MagicMock(return_value={"tests_failed": 0}),
        "persist_dbt_audit": MagicMock(),
        "notify_flow_failure": MagicMock(),
        "notify_dbt_tests_failed": MagicMock(),
        "sync_station_inventory": MagicMock(
            side_effect=lambda _e, schema_name: (
                order.append(f"inventory:{schema_name}")
                or InventorySyncResult(registry=registry, catalog=catalog)
            )
        ),
        "snapshot_station_routing": MagicMock(
            side_effect=lambda *_a, **_k: (
                order.append("routing") or MagicMock(dbt_vars=lambda: {})
            )
        ),
    }
    with patch.multiple(pipeline_module, **patches):
        fn = getattr(pipeline_module.project_pipeline, "fn", None)
        (fn or pipeline_module.project_pipeline)(project_code="respira_gold")
    return order


def test_project_pipeline_assigns_ids_and_refreshes_catalog_before_the_project_run():
    order = _run_pipeline(_project("project_respira_gold_station_inventory"))

    # The routing snapshot reads the catalog, so it follows the inventory sync.
    assert order[:5] == [
        "deps",
        "run:project_respira_gold_station_inventory",
        "inventory:respira_gold",
        "routing",
        "run:project_respira_gold",
    ]


def test_project_pipeline_skips_the_stage_when_not_configured():
    order = _run_pipeline(_project(None))

    assert not any(step.startswith("inventory") for step in order)


def test_project_pipeline_stops_when_the_inventory_views_fail_to_build():
    with pytest.raises(RuntimeError):
        _run_pipeline(
            _project("project_respira_gold_station_inventory"),
            inventory_status="failed",
        )


def test_initial_load_deployment_is_manual_and_dry_run_by_default():
    deployment = _read("pipelines/deployments/station_registry_initial_load.yaml")
    script = _read("scripts/prefect_worker_start.sh")

    assert "dry_run: true" in deployment
    assert "cron" not in deployment
    assert (
        "pipelines/flows/station_registry_initial_load.py:"
        "station_registry_initial_load" in script
    )


# --------------------------------------------------------------------------
# Review fixes: seed marker, empty-registry guard, other project paths, logs
# --------------------------------------------------------------------------


def test_seed_sql_has_no_percent_sign_and_requires_confirmation_for_zero_pairs():
    sql = SEED_SQL.read_text(encoding="utf-8")
    assert "%" not in sql
    assert "create table if not exists respira_control.station_id_registry_seed" in sql
    assert "check (pairs_loaded > 0 or empty_gold_confirmed)" in sql
    # Pipeline-internal: no grant to the backend.
    executable = "\n".join(
        line for line in sql.splitlines() if not line.strip().startswith("--")
    ).lower()
    assert "grant" not in executable


def test_ensure_station_registry_seed_table_propagates_failures(monkeypatch):
    captured: dict[str, object] = {}
    monkeypatch.setattr(
        db, "execute_statements", lambda _e, stmts: captured.update(stmts=stmts)
    )
    db.ensure_station_registry_seed_table(object())
    assert any("station_id_registry_seed" in stmt for stmt in captured["stmts"])

    error = db.SQLAlchemyError("boom")

    def _raise(_engine, _statements):
        raise error

    monkeypatch.setattr(db, "execute_statements", _raise)
    with pytest.raises(RuntimeError) as excinfo:
        db.ensure_station_registry_seed_table(object())
    assert excinfo.value.__cause__ is error


def test_gold_stations_refuses_to_rebuild_from_an_empty_registry():
    stations = _read("dbt/models/projects/respira_gold/gold/stations.sql")
    macro = _read("dbt/macros/assert_station_id_registry_not_empty.sql")

    # Gold's stations also carries the routing snapshot guard (DATA 06).
    assert '"{{ assert_station_id_registry_not_empty() }}",' in stations
    # respira_private's stations reads the same int_station_id_map.
    private_stations = _read(
        "dbt/models/projects/respira_private/serving/respira_private__stations.sql"
    )
    assert 'pre_hook="{{ assert_station_id_registry_not_empty() }}"' in private_stations
    assert "from respira_control.station_id_registry" in macro
    assert "raise exception" in macro


def test_respira_display_name_regex_uses_a_single_backslash():
    macro = _read("dbt/macros/station_display_name.sql")
    assert "'^Respira:\\s*'" in macro
    assert "'^Respira:\\\\s*'" not in macro


def test_inventory_log_line_reports_counts_only():
    result = InventorySyncResult(
        registry=RegistrySyncResult(
            inventory_count=3,
            assigned=("respira_SECRET1",),
            retired=("respira_SECRET2",),
            reactivated=("respira_SECRET3",),
        ),
        catalog=CatalogSyncResult(station_count=3, removed=("respira_SECRET4",)),
    )
    line = result.log_line()
    assert "SECRET" not in line
    assert "assigned=1" in line and "retired=1" in line
    assert "reactivated=1" in line and "removed=1" in line


def test_project_pipeline_logs_no_station_codes():
    source = _read("pipelines/flows/project_pipeline.py")
    assert "list(registry." not in source
    assert "list(catalog." not in source
    assert "log_line()" in source


def test_backfill_syncs_the_inventory_before_the_project_models():
    source = _read("pipelines/flows/canonical_measurement_backfill.py")
    block = source[source.index("if run_project_models_after:") :]
    assert block.index("dbt_station_inventory_selector") < block.index(
        "selector=project.dbt_selector"
    )
    assert block.index("sync_station_inventory(") < block.index(
        "selector=project.dbt_selector"
    )


def test_dbt_build_syncs_the_inventory_before_the_project_models(monkeypatch):
    order: list[str] = []
    project = _project("project_respira_gold_station_inventory")

    class _Engine:
        def dispose(self):
            order.append("dispose")

    def _run(cmd, cwd, check, capture_output, text):
        order.append(" ".join(cmd[1:]))
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(dbt_build_module.subprocess, "run", _run)
    monkeypatch.setattr(
        dbt_build_module,
        "get_settings",
        lambda: SimpleNamespace(DBT_PROJECT_DIR=".", ROUTING_MODE="report"),
    )
    monkeypatch.setattr(dbt_build_module, "get_engine", lambda _s: _Engine())
    monkeypatch.setattr(dbt_build_module, "list_project_configs", lambda: [project])
    monkeypatch.setattr(
        dbt_build_module, "get_run_logger", lambda: logging.getLogger("t")
    )
    monkeypatch.setattr(
        dbt_build_module,
        "sync_station_inventory",
        lambda _e, schema_name: (
            order.append(f"inventory:{schema_name}")
            or InventorySyncResult(
                registry=RegistrySyncResult(inventory_count=1),
                catalog=CatalogSyncResult(station_count=1),
            )
        ),
    )
    flow_fn = dbt_build_module.dbt_build
    getattr(flow_fn, "fn", flow_fn)()

    assert order[-4:] == [
        "run --selector project_respira_gold_station_inventory",
        "inventory:respira_gold",
        "run --selector project_respira_gold",
        "dispose",
    ]


def test_initial_load_deployment_never_confirms_an_empty_gold_by_default():
    deployment = _read("pipelines/deployments/station_registry_initial_load.yaml")
    assert "confirm_empty_gold: false" in deployment


def test_dbt_build_builds_respira_private_after_gold(monkeypatch):
    order: list[str] = []

    class _Engine:
        def dispose(self):
            order.append("dispose")

    def _run(cmd, cwd, check, capture_output, text):
        order.append(" ".join(cmd[1:]))
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(dbt_build_module.subprocess, "run", _run)
    monkeypatch.setattr(
        dbt_build_module,
        "get_settings",
        lambda: SimpleNamespace(DBT_PROJECT_DIR=".", ROUTING_MODE="report"),
    )
    monkeypatch.setattr(dbt_build_module, "get_engine", lambda _s: _Engine())
    monkeypatch.setattr(
        dbt_build_module, "get_run_logger", lambda: logging.getLogger("t")
    )
    monkeypatch.setattr(
        dbt_build_module,
        "sync_station_inventory",
        lambda _e, schema_name: (
            order.append(f"inventory:{schema_name}")
            or InventorySyncResult(
                registry=RegistrySyncResult(inventory_count=1),
                catalog=CatalogSyncResult(station_count=1),
            )
        ),
    )
    flow_fn = dbt_build_module.dbt_build
    getattr(flow_fn, "fn", flow_fn)()

    # The registered projects as configured: registry sync, then gold, then
    # respira_private, which reads gold's int_station_id_map.
    assert order[-5:] == [
        "run --selector project_respira_gold_station_inventory",
        "inventory:respira_gold",
        "run --selector project_respira_gold",
        "run --selector project_respira_private",
        "dispose",
    ]
