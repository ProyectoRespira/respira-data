from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock, call, patch

import pytest
from pipelines.config.projects import ProjectConfig
from pipelines.flows import project_pipeline as pipeline_module
from pipelines.tasks.reconciliation import ReconciliationPlan
from pipelines.tasks.routing import RoutingSnapshot, RoutingSnapshotError

ROUTING_VARS = {"routing_run_id": "flow-run-1"}
# Captured before the autouse fixture below replaces it.
_REAL_SYNC_STATION_INVENTORY = pipeline_module._sync_station_inventory


@pytest.fixture(autouse=True)
def mock_run_logger():
    # With real Prefect installed, get_run_logger() raises outside a flow run.
    with patch(
        "pipelines.flows.project_pipeline.get_run_logger", return_value=MagicMock()
    ) as mock:
        yield mock


@pytest.fixture(autouse=True)
def mock_routing_snapshot():
    with patch("pipelines.flows.project_pipeline.snapshot_station_routing") as mock:
        mock.return_value = RoutingSnapshot(
            run_id="flow-run-1",
            mode="report",
            public_count=3,
            private_count=2,
            default_private_count=1,
        )
        yield mock


@pytest.fixture(autouse=True)
def mock_station_inventory_sync():
    # Covered by tests/test_station_registry.py; here it only has to run
    # before the snapshot.
    with patch("pipelines.flows.project_pipeline._sync_station_inventory") as mock:
        yield mock


def _call_flow(flow_or_fn, *args, **kwargs):
    fn = getattr(flow_or_fn, "fn", flow_or_fn)
    return fn(*args, **kwargs)


def _make_project() -> ProjectConfig:
    return ProjectConfig(
        project_code="respira_gold",
        dbt_selector="project_respira_gold",
        dbt_tests_selector="project_respira_gold_tests",
        schema_name="respira_gold",
        inference_enabled=True,
        inference_source_table="respira_gold.station_inference_features",
        inference_runs_table="respira_gold.inference_runs",
        inference_results_table="respira_gold.inference_results",
        dbt_seed_selector="project_respira_gold_seed",
        dbt_seed_tests_selector="project_respira_gold_seed_tests",
        dbt_station_inventory_selector="project_respira_gold_station_inventory",
    )


def _make_settings() -> SimpleNamespace:
    return SimpleNamespace(
        DBT_TARGET="prod",
        SLACK_WEBHOOK_URL="https://example.test/slack",
        ROUTING_MODE="report",
        ROUTING_ENFORCE_MIN_PUBLIC_STATIONS=1,
    )


def _make_result(status: str, command: str) -> SimpleNamespace:
    return SimpleNamespace(
        status=status,
        command=command,
        run_results_path=None,
    )


@patch("pipelines.flows.project_pipeline.notify_flow_failure")
@patch("pipelines.flows.project_pipeline.notify_dbt_tests_failed")
@patch("pipelines.flows.project_pipeline.project_inference")
@patch("pipelines.flows.project_pipeline.persist_dbt_audit")
@patch("pipelines.flows.project_pipeline._summary_from_result")
@patch("pipelines.flows.project_pipeline.dbt_test_selector")
@patch("pipelines.flows.project_pipeline.dbt_run_selector")
@patch("pipelines.flows.project_pipeline.dbt_seed_selector")
@patch("pipelines.flows.project_pipeline.dbt_deps")
@patch("pipelines.flows.project_pipeline.get_project_config")
@patch("pipelines.flows.project_pipeline.get_settings")
@patch("pipelines.flows.project_pipeline.get_engine")
@patch("pipelines.flows.project_pipeline.ensure_ops_audit_tables")
@patch("pipelines.flows.project_pipeline.get_flow_context")
@patch("pipelines.flows.project_pipeline._git_sha")
def test_project_pipeline_runs_seed_and_seed_tests_before_project_run(
    mock_git_sha,
    mock_flow_context,
    mock_ensure_ops,
    mock_get_engine,
    mock_get_settings,
    mock_get_project,
    mock_dbt_deps,
    mock_dbt_seed_selector,
    mock_dbt_run_selector,
    mock_dbt_test_selector,
    mock_summary_from_result,
    mock_persist_dbt_audit,
    mock_project_inference,
    mock_notify_dbt_tests_failed,
    mock_notify_flow_failure,
):
    settings = _make_settings()
    project = _make_project()
    engine = MagicMock()

    mock_git_sha.return_value = "abc123"
    mock_flow_context.return_value = {}
    mock_get_settings.return_value = settings
    mock_get_project.return_value = project
    mock_get_engine.return_value = engine

    deps_result = _make_result("success", "dbt deps")
    seed_result = _make_result("success", "dbt seed")
    seed_tests_result = _make_result(
        "success", "dbt test project_respira_gold_seed_tests"
    )
    project_result = _make_result("success", "dbt run project_respira_gold")
    project_tests_result = _make_result(
        "success", "dbt test project_respira_gold_tests"
    )

    execution_order: list[str] = []

    mock_dbt_deps.side_effect = lambda _settings: (
        execution_order.append("deps") or deps_result
    )
    mock_dbt_seed_selector.side_effect = lambda _settings, selector: (
        execution_order.append(f"seed:{selector}") or seed_result
    )
    mock_dbt_run_selector.side_effect = lambda _settings, selector, vars_payload: (
        execution_order.append(f"run:{selector}:{vars_payload}") or project_result
    )

    def _test_selector_side_effect(_settings, selector, vars_payload=None):
        execution_order.append(f"test:{selector}:{vars_payload}")
        if selector == project.dbt_seed_tests_selector:
            return seed_tests_result
        return project_tests_result

    mock_dbt_test_selector.side_effect = _test_selector_side_effect
    mock_project_inference.side_effect = lambda **kwargs: execution_order.append(
        "inference"
    )
    mock_summary_from_result.side_effect = [
        {"tests_failed": 0, "tests_passed": 0},
        {"tests_failed": 0, "tests_passed": 0},
        {"tests_failed": 0, "tests_passed": 1},
        {"tests_failed": 0, "tests_passed": 0},
        {"tests_failed": 0, "tests_passed": 2},
    ]

    _call_flow(pipeline_module.project_pipeline, project_code="respira_gold")

    # The seeds run before the snapshot exists; every model and test call of
    # the project carries the run's routing snapshot id.
    assert execution_order == [
        "deps",
        "seed:project_respira_gold_seed",
        "test:project_respira_gold_seed_tests:None",
        f"run:project_respira_gold:{ROUTING_VARS}",
        f"test:project_respira_gold_tests:{ROUTING_VARS}",
        "inference",
    ]
    assert mock_persist_dbt_audit.call_count == 5
    mock_notify_dbt_tests_failed.assert_not_called()
    mock_notify_flow_failure.assert_not_called()
    engine.dispose.assert_called_once_with()


@patch("pipelines.flows.project_pipeline.notify_flow_failure")
@patch("pipelines.flows.project_pipeline.notify_dbt_tests_failed")
@patch("pipelines.flows.project_pipeline.project_inference")
@patch("pipelines.flows.project_pipeline.persist_dbt_audit")
@patch("pipelines.flows.project_pipeline._summary_from_result")
@patch("pipelines.flows.project_pipeline.dbt_test_selector")
@patch("pipelines.flows.project_pipeline.dbt_run_selector")
@patch("pipelines.flows.project_pipeline.dbt_seed_selector")
@patch("pipelines.flows.project_pipeline.dbt_deps")
@patch("pipelines.flows.project_pipeline.get_project_config")
@patch("pipelines.flows.project_pipeline.get_settings")
@patch("pipelines.flows.project_pipeline.get_engine")
@patch("pipelines.flows.project_pipeline.ensure_ops_audit_tables")
@patch("pipelines.flows.project_pipeline.get_flow_context")
@patch("pipelines.flows.project_pipeline._git_sha")
def test_project_pipeline_aborts_when_seed_step_fails(
    mock_git_sha,
    mock_flow_context,
    mock_ensure_ops,
    mock_get_engine,
    mock_get_settings,
    mock_get_project,
    mock_dbt_deps,
    mock_dbt_seed_selector,
    mock_dbt_run_selector,
    mock_dbt_test_selector,
    mock_summary_from_result,
    mock_persist_dbt_audit,
    mock_project_inference,
    mock_notify_dbt_tests_failed,
    mock_notify_flow_failure,
):
    settings = _make_settings()
    project = _make_project()
    engine = MagicMock()

    mock_git_sha.return_value = "abc123"
    mock_flow_context.return_value = {}
    mock_get_settings.return_value = settings
    mock_get_project.return_value = project
    mock_get_engine.return_value = engine
    mock_dbt_deps.return_value = _make_result("success", "dbt deps")
    mock_dbt_seed_selector.return_value = _make_result("failed", "dbt seed")
    mock_summary_from_result.side_effect = [
        {"tests_failed": 0, "tests_passed": 0},
        {"tests_failed": 0, "tests_passed": 0},
    ]

    with patch(
        "pipelines.flows.project_pipeline.raise_if_failed",
        side_effect=pipeline_module.raise_if_failed,
    ) as mock_raise_if_failed:
        try:
            _call_flow(pipeline_module.project_pipeline, project_code="respira_gold")
        except RuntimeError as exc:
            assert "dbt project seed stage failed" in str(exc)
        else:
            raise AssertionError("project_pipeline should have raised on seed failure")

    mock_dbt_test_selector.assert_not_called()
    mock_dbt_run_selector.assert_not_called()
    mock_project_inference.assert_not_called()
    mock_notify_dbt_tests_failed.assert_not_called()
    mock_notify_flow_failure.assert_called_once()
    assert mock_raise_if_failed.call_args_list[:2] == [
        call(mock_dbt_deps.return_value, "dbt deps failed"),
        call(
            mock_dbt_seed_selector.return_value,
            "dbt project seed stage failed for respira_gold",
        ),
    ]
    engine.dispose.assert_called_once_with()


@patch("pipelines.flows.project_pipeline.notify_flow_failure")
@patch("pipelines.flows.project_pipeline.notify_dbt_tests_failed")
@patch("pipelines.flows.project_pipeline.project_inference")
@patch("pipelines.flows.project_pipeline.persist_dbt_audit")
@patch("pipelines.flows.project_pipeline._summary_from_result")
@patch("pipelines.flows.project_pipeline.dbt_test_selector")
@patch("pipelines.flows.project_pipeline.dbt_run_selector")
@patch("pipelines.flows.project_pipeline.dbt_seed_selector")
@patch("pipelines.flows.project_pipeline.dbt_deps")
@patch("pipelines.flows.project_pipeline.get_project_config")
@patch("pipelines.flows.project_pipeline.get_settings")
@patch("pipelines.flows.project_pipeline.get_engine")
@patch("pipelines.flows.project_pipeline.ensure_ops_audit_tables")
@patch("pipelines.flows.project_pipeline.get_flow_context")
@patch("pipelines.flows.project_pipeline._git_sha")
def test_project_pipeline_keeps_project_test_alert_behavior_after_seed_validation(
    mock_git_sha,
    mock_flow_context,
    mock_ensure_ops,
    mock_get_engine,
    mock_get_settings,
    mock_get_project,
    mock_dbt_deps,
    mock_dbt_seed_selector,
    mock_dbt_run_selector,
    mock_dbt_test_selector,
    mock_summary_from_result,
    mock_persist_dbt_audit,
    mock_project_inference,
    mock_notify_dbt_tests_failed,
    mock_notify_flow_failure,
):
    settings = _make_settings()
    project = _make_project()
    engine = MagicMock()

    mock_git_sha.return_value = "abc123"
    mock_flow_context.return_value = {}
    mock_get_settings.return_value = settings
    mock_get_project.return_value = project
    mock_get_engine.return_value = engine
    mock_dbt_deps.return_value = _make_result("success", "dbt deps")
    mock_dbt_seed_selector.return_value = _make_result("success", "dbt seed")
    mock_dbt_run_selector.return_value = _make_result(
        "success", "dbt run project_respira_gold"
    )

    seed_tests_result = _make_result(
        "success", "dbt test project_respira_gold_seed_tests"
    )
    project_tests_result = _make_result("failed", "dbt test project_respira_gold_tests")

    mock_dbt_test_selector.side_effect = [
        seed_tests_result,
        project_tests_result,
    ]
    mock_summary_from_result.side_effect = [
        {"tests_failed": 0, "tests_passed": 0},
        {"tests_failed": 0, "tests_passed": 0},
        {"tests_failed": 0, "tests_passed": 1},
        {"tests_failed": 0, "tests_passed": 0},
        {
            "tests_failed": 1,
            "tests_passed": 3,
            "error_summary": "station status override mismatch",
        },
    ]

    _call_flow(pipeline_module.project_pipeline, project_code="respira_gold")

    mock_notify_dbt_tests_failed.assert_called_once()
    mock_project_inference.assert_called_once_with(
        project_code="respira_gold",
        as_of=None,
        engine=engine,
    )
    mock_notify_flow_failure.assert_not_called()
    engine.dispose.assert_called_once_with()


@patch("pipelines.flows.project_pipeline.notify_flow_failure")
@patch("pipelines.flows.project_pipeline.project_inference")
@patch("pipelines.flows.project_pipeline.persist_dbt_audit")
@patch("pipelines.flows.project_pipeline._summary_from_result")
@patch("pipelines.flows.project_pipeline.dbt_test_selector")
@patch("pipelines.flows.project_pipeline.dbt_run_selector")
@patch("pipelines.flows.project_pipeline.dbt_deps")
@patch("pipelines.flows.project_pipeline.get_project_config")
@patch("pipelines.flows.project_pipeline.get_settings")
@patch("pipelines.flows.project_pipeline.get_engine")
@patch("pipelines.flows.project_pipeline.ensure_ops_audit_tables")
@patch("pipelines.flows.project_pipeline.get_flow_context")
@patch("pipelines.flows.project_pipeline._git_sha")
def test_project_pipeline_snapshots_routing_before_the_project_run(
    mock_git_sha,
    mock_flow_context,
    mock_ensure_ops,
    mock_get_engine,
    mock_get_settings,
    mock_get_project,
    mock_dbt_deps,
    mock_dbt_run_selector,
    mock_dbt_test_selector,
    mock_summary_from_result,
    mock_persist_dbt_audit,
    mock_project_inference,
    mock_notify_flow_failure,
    mock_routing_snapshot,
    mock_station_inventory_sync,
):
    settings = _make_settings()
    engine = MagicMock()
    execution_order: list[str] = []

    mock_git_sha.return_value = "abc123"
    mock_flow_context.return_value = {"flow_run_id": "flow-run-1"}
    mock_get_settings.return_value = settings
    mock_get_project.return_value = replace(
        _make_project(), dbt_seed_selector=None, dbt_seed_tests_selector=None
    )
    mock_get_engine.return_value = engine
    snapshot = mock_routing_snapshot.return_value
    mock_station_inventory_sync.side_effect = lambda *_args, **_kwargs: (
        execution_order.append("inventory")
    )
    mock_routing_snapshot.side_effect = lambda *_args, **_kwargs: (
        execution_order.append("routing") or snapshot
    )
    mock_dbt_deps.side_effect = lambda _settings: (
        execution_order.append("deps") or _make_result("success", "dbt deps")
    )
    mock_dbt_run_selector.side_effect = lambda *_args, **_kwargs: (
        execution_order.append("run") or _make_result("success", "dbt run")
    )
    mock_dbt_test_selector.return_value = _make_result("success", "dbt test")
    mock_summary_from_result.return_value = {"tests_failed": 0, "tests_passed": 1}

    _call_flow(pipeline_module.project_pipeline, project_code="respira_gold")

    # The snapshot reads the catalog, so it is taken right after the inventory
    # sync and before the project's models run.
    assert execution_order == ["deps", "inventory", "routing", "run"]
    mock_routing_snapshot.assert_called_once_with(
        engine, flow_run_id="flow-run-1", mode="report", min_public_stations=1
    )
    mock_dbt_run_selector.assert_called_once_with(
        settings, selector="project_respira_gold", vars_payload=ROUTING_VARS
    )
    mock_dbt_test_selector.assert_called_once_with(
        settings, selector="project_respira_gold_tests", vars_payload=ROUTING_VARS
    )
    mock_notify_flow_failure.assert_not_called()


@patch("pipelines.flows.project_pipeline.notify_flow_failure")
@patch("pipelines.flows.project_pipeline.project_inference")
@patch("pipelines.flows.project_pipeline.dbt_test_selector")
@patch("pipelines.flows.project_pipeline.dbt_run_selector")
@patch("pipelines.flows.project_pipeline.dbt_seed_selector")
@patch("pipelines.flows.project_pipeline.dbt_deps")
@patch("pipelines.flows.project_pipeline.get_project_config")
@patch("pipelines.flows.project_pipeline.get_settings")
@patch("pipelines.flows.project_pipeline.get_engine")
@patch("pipelines.flows.project_pipeline.ensure_ops_audit_tables")
@patch("pipelines.flows.project_pipeline.get_flow_context")
@patch("pipelines.flows.project_pipeline._git_sha")
def test_project_pipeline_runs_no_project_when_routing_snapshot_fails(
    mock_git_sha,
    mock_flow_context,
    mock_ensure_ops,
    mock_get_engine,
    mock_get_settings,
    mock_get_project,
    mock_dbt_deps,
    mock_dbt_seed_selector,
    mock_dbt_run_selector,
    mock_dbt_test_selector,
    mock_project_inference,
    mock_notify_flow_failure,
    mock_routing_snapshot,
):
    engine = MagicMock()
    mock_git_sha.return_value = "abc123"
    mock_flow_context.return_value = {"flow_run_id": "flow-run-1"}
    mock_get_settings.return_value = _make_settings()
    mock_get_project.return_value = replace(
        _make_project(), dbt_seed_selector=None, dbt_seed_tests_selector=None
    )
    mock_get_engine.return_value = engine
    mock_dbt_deps.return_value = _make_result("success", "dbt deps")
    mock_routing_snapshot.side_effect = RoutingSnapshotError(
        "Unable to read or write respira_control"
    )

    with (
        patch("pipelines.flows.project_pipeline.persist_dbt_audit"),
        patch(
            "pipelines.flows.project_pipeline._summary_from_result",
            return_value={},
        ),
        pytest.raises(RoutingSnapshotError),
    ):
        _call_flow(pipeline_module.project_pipeline, project_code="respira_gold")

    mock_dbt_deps.assert_called_once()
    mock_dbt_seed_selector.assert_not_called()
    mock_dbt_run_selector.assert_not_called()
    mock_dbt_test_selector.assert_not_called()
    mock_project_inference.assert_not_called()
    mock_notify_flow_failure.assert_called_once()
    engine.dispose.assert_called_once_with()


@pytest.mark.parametrize("mode", ["Enforce", "Report", "shadow"])
@patch("pipelines.flows.project_pipeline.notify_flow_failure")
@patch("pipelines.flows.project_pipeline.dbt_run_selector")
@patch("pipelines.flows.project_pipeline.dbt_deps")
@patch("pipelines.flows.project_pipeline.get_project_config")
@patch("pipelines.flows.project_pipeline.get_settings")
@patch("pipelines.flows.project_pipeline.get_engine")
@patch("pipelines.flows.project_pipeline.ensure_ops_audit_tables")
@patch("pipelines.flows.project_pipeline.get_flow_context")
@patch("pipelines.flows.project_pipeline._git_sha")
def test_project_pipeline_rejects_an_unsupported_routing_mode_before_any_dbt_call(
    mock_git_sha,
    mock_flow_context,
    mock_ensure_ops,
    mock_get_engine,
    mock_get_settings,
    mock_get_project,
    mock_dbt_deps,
    mock_dbt_run_selector,
    mock_notify_flow_failure,
    mode,
    mock_routing_snapshot,
    mock_station_inventory_sync,
):
    settings = _make_settings()
    settings.ROUTING_MODE = mode
    mock_flow_context.return_value = {"flow_run_id": "flow-run-1"}
    mock_get_settings.return_value = settings
    mock_get_project.return_value = _make_project()

    with pytest.raises(ValueError, match="ROUTING_MODE"):
        _call_flow(pipeline_module.project_pipeline, project_code="respira_gold")

    mock_dbt_deps.assert_not_called()
    mock_station_inventory_sync.assert_not_called()
    mock_routing_snapshot.assert_not_called()
    mock_dbt_run_selector.assert_not_called()
    mock_notify_flow_failure.assert_called_once()


@patch("pipelines.flows.project_pipeline.notify_flow_failure")
@patch("pipelines.flows.project_pipeline.persist_dbt_audit")
@patch("pipelines.flows.project_pipeline._summary_from_result")
@patch("pipelines.flows.project_pipeline.dbt_test_selector")
@patch("pipelines.flows.project_pipeline.dbt_run_selector")
@patch("pipelines.flows.project_pipeline.dbt_deps")
@patch("pipelines.flows.project_pipeline.get_project_config")
@patch("pipelines.flows.project_pipeline.get_settings")
@patch("pipelines.flows.project_pipeline.get_engine")
@patch("pipelines.flows.project_pipeline.ensure_ops_audit_tables")
@patch("pipelines.flows.project_pipeline.get_flow_context")
@patch("pipelines.flows.project_pipeline._git_sha")
def test_project_without_station_inventory_takes_no_routing_snapshot(
    mock_git_sha,
    mock_flow_context,
    mock_ensure_ops,
    mock_get_engine,
    mock_get_settings,
    mock_get_project,
    mock_dbt_deps,
    mock_dbt_run_selector,
    mock_dbt_test_selector,
    mock_summary_from_result,
    mock_persist_dbt_audit,
    mock_notify_flow_failure,
    mock_routing_snapshot,
    mock_station_inventory_sync,
):
    settings = _make_settings()
    mock_flow_context.return_value = {"flow_run_id": "flow-run-1"}
    mock_get_settings.return_value = settings
    mock_get_project.return_value = replace(
        _make_project(),
        dbt_seed_selector=None,
        dbt_seed_tests_selector=None,
        dbt_station_inventory_selector=None,
        inference_enabled=False,
    )
    mock_dbt_deps.return_value = _make_result("success", "dbt deps")
    mock_dbt_run_selector.return_value = _make_result("success", "dbt run")
    mock_dbt_test_selector.return_value = _make_result("success", "dbt test")
    mock_summary_from_result.return_value = {"tests_failed": 0, "tests_passed": 1}

    _call_flow(pipeline_module.project_pipeline, project_code="respira_gold")

    # The snapshot reads the station catalog that only the inventory sync keeps
    # current, so a project without one routes nothing.
    mock_station_inventory_sync.assert_not_called()
    mock_routing_snapshot.assert_not_called()
    mock_dbt_run_selector.assert_called_once_with(
        settings, selector="project_respira_gold", vars_payload=None
    )
    mock_dbt_test_selector.assert_called_once_with(
        settings, selector="project_respira_gold_tests", vars_payload=None
    )
    mock_notify_flow_failure.assert_not_called()


def _registered_projects_pipeline_patches(order: list[str], audited: list[str]):
    """Patches for running project_pipeline with the registered project configs.

    get_project_config is left alone on purpose: these tests exercise the real
    respira_gold -> respira_private chaining.
    """
    ok = _make_result("success", "dbt")
    inventory = SimpleNamespace(log_line=lambda: "station inventory: 2 stations")
    return {
        # The autouse mock_station_inventory_sync fixture stubs the whole stage;
        # these tests need the real one, so the inventory dbt run is recorded.
        "_sync_station_inventory": _REAL_SYNC_STATION_INVENTORY,
        "_git_sha": MagicMock(return_value="abc123"),
        "get_flow_context": MagicMock(return_value={"flow_run_id": "flow-run-1"}),
        "ensure_ops_audit_tables": MagicMock(),
        "get_settings": MagicMock(return_value=_make_settings()),
        "dbt_deps": MagicMock(side_effect=lambda _s: order.append("deps") or ok),
        "dbt_seed_selector": MagicMock(
            side_effect=lambda _s, selector: order.append(f"seed:{selector}") or ok
        ),
        "dbt_test_selector": MagicMock(
            side_effect=lambda _s, selector, vars_payload=None: (
                order.append(f"test:{selector}:{vars_payload}") or ok
            )
        ),
        "_summary_from_result": MagicMock(
            return_value={"tests_failed": 0, "tests_passed": 1}
        ),
        "persist_dbt_audit": MagicMock(
            side_effect=lambda _e, _r, _s, audit_ctx: audited.append(
                audit_ctx["project_code"]
            )
        ),
        "sync_station_inventory": MagicMock(
            side_effect=lambda _e, schema_name: (
                order.append(f"inventory:{schema_name}") or inventory
            )
        ),
        "project_inference": MagicMock(
            side_effect=lambda **kwargs: order.append(
                f"inference:{kwargs['project_code']}"
            )
        ),
        "notify_dbt_tests_failed": MagicMock(),
        "notify_flow_failure": MagicMock(),
    }


def test_project_pipeline_runs_respira_private_after_gold_in_the_same_run(
    mock_routing_snapshot,
):
    order: list[str] = []
    audited: list[str] = []
    engine = MagicMock()
    patches = _registered_projects_pipeline_patches(order, audited)
    mock_routing_snapshot.side_effect = lambda *_a, **_k: (
        order.append("routing") or mock_routing_snapshot.return_value
    )

    def _run(_settings, selector, vars_payload=None):
        order.append(f"run:{selector}:{vars_payload}")
        return _make_result("success", f"dbt run {selector}")

    with patch.multiple(
        pipeline_module,
        get_engine=MagicMock(return_value=engine),
        dbt_run_selector=MagicMock(side_effect=_run),
        **patches,
    ):
        _call_flow(pipeline_module.project_pipeline, project_code="respira_gold")

    # Station inventory and routing snapshot happen once, before gold; private
    # is built after gold from the same snapshot, does not sync the inventory
    # again, and gold's inference waits until both projects are built.
    assert order == [
        "deps",
        "run:project_respira_gold_station_inventory:None",
        "inventory:respira_gold",
        "routing",
        f"run:project_respira_gold:{ROUTING_VARS}",
        f"test:project_respira_gold_tests:{ROUTING_VARS}",
        f"run:project_respira_private:{ROUTING_VARS}",
        f"test:project_respira_private_tests:{ROUTING_VARS}",
        "inference:respira_gold",
    ]
    mock_routing_snapshot.assert_called_once()
    patches["dbt_seed_selector"].assert_not_called()
    # Each dbt stage is audited under the project it built.
    assert audited == [
        "respira_gold",
        "respira_gold",
        "respira_gold",
        "respira_gold",
        "respira_private",
        "respira_private",
    ]
    patches["notify_flow_failure"].assert_not_called()
    engine.dispose.assert_called_once_with()


def _enforce_snapshot() -> RoutingSnapshot:
    return RoutingSnapshot(
        run_id="flow-run-1",
        mode="enforce",
        public_count=3,
        private_count=2,
        default_private_count=1,
    )


def _run_enforced_pipeline(mock_routing_snapshot, *, apply_error=None):
    order: list[str] = []
    audited: list[str] = []
    patches = _registered_projects_pipeline_patches(order, audited)
    settings = _make_settings()
    settings.ROUTING_MODE = "enforce"
    patches["get_settings"] = MagicMock(return_value=settings)
    mock_routing_snapshot.return_value = _enforce_snapshot()
    plan = ReconciliationPlan(
        routing_run_id="flow-run-1",
        pending_ids=(7,),
        station_windows=((5, datetime(2026, 1, 1, tzinfo=UTC)),),
    )

    def _run(_settings, selector, vars_payload=None):
        order.append(f"run:{selector}:{sorted((vars_payload or {}).keys())}")
        return _make_result("success", f"dbt run {selector}")

    def _prepare(_engine, project, snapshot):
        order.append(f"reconcile:prepare:{project.project_code}:{snapshot.mode}")
        return plan

    def _apply(_engine, project, snapshot, applied_plan):
        assert applied_plan is plan
        order.append(f"reconcile:apply:{project.project_code}")
        if apply_error:
            raise apply_error

    patches["dbt_test_selector"] = MagicMock(
        side_effect=lambda _s, selector, vars_payload=None: (
            order.append(f"test:{selector}") or _make_result("success", "dbt test")
        )
    )
    with patch.multiple(
        pipeline_module,
        get_engine=MagicMock(return_value=MagicMock()),
        dbt_run_selector=MagicMock(side_effect=_run),
        prepare_gold_reconciliation=MagicMock(side_effect=_prepare),
        apply_gold_reconciliation=MagicMock(side_effect=_apply),
        **patches,
    ):
        if apply_error:
            with pytest.raises(pipeline_module.ProjectPipelineError):
                _call_flow(
                    pipeline_module.project_pipeline, project_code="respira_gold"
                )
        else:
            _call_flow(pipeline_module.project_pipeline, project_code="respira_gold")
    return order, patches


def test_project_pipeline_in_enforce_mode_reconciles_gold_around_its_build(
    mock_routing_snapshot,
):
    order, patches = _run_enforced_pipeline(mock_routing_snapshot)

    assert mock_routing_snapshot.call_args.kwargs["mode"] == "enforce"
    assert mock_routing_snapshot.call_args.kwargs["min_public_stations"] == 1
    rebuild_vars = ["gold_rebuild", "routing_mode", "routing_run_id"]
    assert order[order.index("inventory:respira_gold") :] == [
        "inventory:respira_gold",
        "reconcile:prepare:respira_gold:enforce",
        f"run:project_respira_gold:{rebuild_vars}",
        "test:project_respira_gold_tests",
        "reconcile:apply:respira_gold",
        # Private routes nothing and rebuilds nothing.
        "run:project_respira_private:['routing_mode', 'routing_run_id']",
        "test:project_respira_private_tests",
        "inference:respira_gold",
    ]
    patches["notify_flow_failure"].assert_not_called()


def test_failed_reconciliation_fails_the_run_and_skips_gold_inference(
    mock_routing_snapshot,
):
    from pipelines.tasks.reconciliation import ReconciliationError

    order, patches = _run_enforced_pipeline(
        mock_routing_snapshot,
        apply_error=ReconciliationError("respira_gold still holds rows"),
    )

    # Gold's dbt build succeeded, so private (which only needs gold's id map)
    # is built; gold's forecasts are not run on an unverified gold.
    assert "run:project_respira_private:['routing_mode', 'routing_run_id']" in order
    assert "inference:respira_gold" not in order
    patches["notify_flow_failure"].assert_called_once()


def test_report_mode_never_reconciles(mock_routing_snapshot):
    order: list[str] = []
    audited: list[str] = []
    patches = _registered_projects_pipeline_patches(order, audited)
    prepare = MagicMock()
    with patch.multiple(
        pipeline_module,
        get_engine=MagicMock(return_value=MagicMock()),
        dbt_run_selector=MagicMock(return_value=_make_result("success", "dbt run")),
        prepare_gold_reconciliation=prepare,
        apply_gold_reconciliation=MagicMock(),
        **patches,
    ):
        _call_flow(pipeline_module.project_pipeline, project_code="respira_gold")

    prepare.assert_not_called()


def test_project_pipeline_skips_respira_private_when_gold_run_fails(
    mock_routing_snapshot,
):
    # respira_private reads gold's int_station_id_map; after a failed gold
    # build it may be missing or stale, so private is skipped, not built.
    order: list[str] = []
    engine = MagicMock()
    patches = _registered_projects_pipeline_patches(order, [])

    def _run(_settings, selector, vars_payload=None):
        order.append(f"run:{selector}")
        status = "failed" if selector == "project_respira_gold" else "success"
        return _make_result(status, f"dbt run {selector}")

    with (
        patch.multiple(
            pipeline_module,
            get_engine=MagicMock(return_value=engine),
            dbt_run_selector=MagicMock(side_effect=_run),
            **patches,
        ),
        pytest.raises(pipeline_module.ProjectPipelineError) as exc_info,
    ):
        _call_flow(pipeline_module.project_pipeline, project_code="respira_gold")

    message = str(exc_info.value)
    assert "dbt project stage failed for respira_gold" in message
    assert "dbt project stage skipped for respira_private" in message
    assert "run:project_respira_private" not in order
    # Gold's own inference needs gold's build, so it does not run either.
    assert not any(step.startswith(("test:", "inference:")) for step in order)
    # One alert, for the project that failed; the skip is in the run error.
    patches["notify_flow_failure"].assert_called_once()
    failure_ctx, failure_message = patches["notify_flow_failure"].call_args.args
    assert failure_ctx["project_code"] == "respira_gold"
    assert "dbt project stage failed for respira_gold" in failure_message
    engine.dispose.assert_called_once_with()


def test_project_pipeline_builds_respira_private_even_when_gold_inference_fails(
    mock_routing_snapshot,
):
    order: list[str] = []
    engine = MagicMock()
    patches = _registered_projects_pipeline_patches(order, [])

    def _inference(**kwargs):
        order.append(f"inference:{kwargs['project_code']}")
        raise RuntimeError("model file missing")

    patches["project_inference"] = MagicMock(side_effect=_inference)

    def _run(_settings, selector, vars_payload=None):
        order.append(f"run:{selector}")
        return _make_result("success", f"dbt run {selector}")

    with (
        patch.multiple(
            pipeline_module,
            get_engine=MagicMock(return_value=engine),
            dbt_run_selector=MagicMock(side_effect=_run),
            **patches,
        ),
        pytest.raises(pipeline_module.ProjectPipelineError) as exc_info,
    ):
        _call_flow(pipeline_module.project_pipeline, project_code="respira_gold")

    # The institutional panel is built and tested whatever ML does, and the
    # run still fails and alerts, labelled with the project whose inference
    # broke.
    assert "inference failed for respira_gold: model file missing" in str(
        exc_info.value
    )
    assert order.index("run:project_respira_private") < order.index(
        "inference:respira_gold"
    )
    assert f"test:project_respira_private_tests:{ROUTING_VARS}" in order
    patches["notify_flow_failure"].assert_called_once()
    failure_ctx = patches["notify_flow_failure"].call_args.args[0]
    assert failure_ctx["project_code"] == "respira_gold"
    engine.dispose.assert_called_once_with()


def test_project_pipeline_runs_gold_inference_even_when_respira_private_fails(
    mock_routing_snapshot,
):
    order: list[str] = []
    engine = MagicMock()
    patches = _registered_projects_pipeline_patches(order, [])

    def _run(_settings, selector, vars_payload=None):
        order.append(f"run:{selector}")
        status = "failed" if selector == "project_respira_private" else "success"
        return _make_result(status, f"dbt run {selector}")

    with (
        patch.multiple(
            pipeline_module,
            get_engine=MagicMock(return_value=engine),
            dbt_run_selector=MagicMock(side_effect=_run),
            **patches,
        ),
        pytest.raises(pipeline_module.ProjectPipelineError) as exc_info,
    ):
        _call_flow(pipeline_module.project_pipeline, project_code="respira_gold")

    # Gold's forecasts do not wait on the institutional panel; the run still
    # fails afterwards, with one alert labelled respira_private.
    assert "dbt project stage failed for respira_private" in str(exc_info.value)
    assert order[-1] == "inference:respira_gold"
    assert order.index("run:project_respira_private") < order.index(
        "inference:respira_gold"
    )
    patches["project_inference"].assert_called_once_with(
        project_code="respira_gold", as_of=None, engine=engine
    )
    patches["notify_flow_failure"].assert_called_once()
    failure_ctx = patches["notify_flow_failure"].call_args.args[0]
    assert failure_ctx["project_code"] == "respira_private"
    engine.dispose.assert_called_once_with()


def test_project_pipeline_alerts_each_failed_project_once(mock_routing_snapshot):
    order: list[str] = []
    engine = MagicMock()
    patches = _registered_projects_pipeline_patches(order, [])
    patches["project_inference"] = MagicMock(side_effect=RuntimeError("no model"))

    def _run(_settings, selector, vars_payload=None):
        status = "failed" if selector == "project_respira_private" else "success"
        return _make_result(status, f"dbt run {selector}")

    with (
        patch.multiple(
            pipeline_module,
            get_engine=MagicMock(return_value=engine),
            dbt_run_selector=MagicMock(side_effect=_run),
            **patches,
        ),
        pytest.raises(pipeline_module.ProjectPipelineError) as exc_info,
    ):
        _call_flow(pipeline_module.project_pipeline, project_code="respira_gold")

    labels = [
        alert.args[0]["project_code"]
        for alert in patches["notify_flow_failure"].call_args_list
    ]
    assert labels == ["respira_private", "respira_gold"]
    message = str(exc_info.value)
    assert "dbt project stage failed for respira_private" in message
    assert "inference failed for respira_gold: no model" in message


def test_project_pipeline_labels_a_routing_failure_with_the_root_project(
    mock_routing_snapshot,
):
    engine = MagicMock()
    patches = _registered_projects_pipeline_patches([], [])
    mock_routing_snapshot.side_effect = RuntimeError("control unreadable")

    with (
        patch.multiple(
            pipeline_module,
            get_engine=MagicMock(return_value=engine),
            dbt_run_selector=MagicMock(return_value=_make_result("success", "dbt run")),
            **patches,
        ),
        pytest.raises(RuntimeError, match="control unreadable"),
    ):
        _call_flow(pipeline_module.project_pipeline, project_code="respira_gold")

    failure_ctx = patches["notify_flow_failure"].call_args.args[0]
    assert failure_ctx["project_code"] == "respira_gold"
    assert "selector" not in failure_ctx


def test_project_pipeline_does_not_carry_gold_test_selector_into_private_failure(
    mock_routing_snapshot,
):
    engine = MagicMock()
    patches = _registered_projects_pipeline_patches([], [])
    # Gold's tests report a failure (alert), then private's dbt run fails.
    patches["_summary_from_result"] = MagicMock(
        return_value={"tests_failed": 1, "tests_passed": 0}
    )
    patches["dbt_test_selector"] = MagicMock(
        return_value=_make_result("failed", "dbt test")
    )
    patches["should_alert_on_tests"] = MagicMock(return_value=True)
    patches["format_test_alert"] = MagicMock(return_value="tests failed")

    def _run(_settings, selector, vars_payload=None):
        status = "failed" if selector == "project_respira_private" else "success"
        return _make_result(status, f"dbt run {selector}")

    with (
        patch.multiple(
            pipeline_module,
            get_engine=MagicMock(return_value=engine),
            dbt_run_selector=MagicMock(side_effect=_run),
            **patches,
        ),
        pytest.raises(
            RuntimeError, match="dbt project stage failed for respira_private"
        ),
    ):
        _call_flow(pipeline_module.project_pipeline, project_code="respira_gold")

    patches["notify_dbt_tests_failed"].assert_called()
    failure_ctx = patches["notify_flow_failure"].call_args.args[0]
    assert failure_ctx["project_code"] == "respira_private"
    assert "selector" not in failure_ctx
