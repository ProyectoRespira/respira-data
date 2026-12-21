"""project_pipeline runs the publication integrity gate (DATA 08, #115).

Skipped until the gate is wired into pipelines/flows/project_pipeline.py,
which DATA 06/07 are changing in parallel. To enable after rebasing on them:

1. In project_pipeline, import ``report_publication_integrity`` from
   pipelines.tasks.publication_integrity.
2. After respira_gold's dbt tests (and after DATA 07's reconciliation, when
   it exists), call::

       report_publication_integrity(
           engine,
           routing_run_id=routing.run_id,
           schema_name=project.schema_name,
           project_code=project.project_code,
           test_run_results=load_run_results(test_result.run_results_path)
           if test_result.run_results_path
           else {},
       )

   for the project that takes the routing snapshot (the one with a station
   inventory selector), never for respira_private, which holds every station
   on purpose.
3. A PublicationIntegrityError must fail the run and alert, like any other
   project failure.

The skip condition below then turns false on its own and these tests run.
"""

from __future__ import annotations

from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from pipelines.config.projects import ProjectConfig
from pipelines.flows import project_pipeline as pipeline_module
from pipelines.tasks.publication_integrity import PublicationIntegrityError
from pipelines.tasks.routing import RoutingSnapshot

pytestmark = pytest.mark.skipif(
    not hasattr(pipeline_module, "report_publication_integrity"),
    reason=(
        "publication integrity gate not wired into project_pipeline yet; "
        "enable after rebasing on DATA 06/07 (see module docstring)"
    ),
)

RUN_ID = "flow-run-1"


def _gold() -> ProjectConfig:
    return ProjectConfig(
        project_code="respira_gold",
        dbt_selector="project_respira_gold",
        dbt_tests_selector="project_respira_gold_tests",
        schema_name="respira_gold",
        inference_enabled=False,
        dbt_station_inventory_selector="project_respira_gold_station_inventory",
    )


def _private() -> ProjectConfig:
    return ProjectConfig(
        project_code="respira_private",
        dbt_selector="project_respira_private",
        dbt_tests_selector="project_respira_private_tests",
        schema_name="respira_private",
        inference_enabled=False,
    )


def _result(command: str) -> SimpleNamespace:
    return SimpleNamespace(status="success", command=command, run_results_path=None)


def _run(gate_side_effect=None):
    projects = {
        "respira_gold": replace(_gold(), downstream_projects=("respira_private",)),
        "respira_private": _private(),
    }
    settings = SimpleNamespace(
        DBT_TARGET="prod",
        SLACK_WEBHOOK_URL=None,
        ROUTING_MODE="enforce",
        ROUTING_ENFORCE_MIN_PUBLIC_STATIONS=1,
    )
    snapshot = RoutingSnapshot(
        run_id=RUN_ID,
        mode="enforce",
        public_count=3,
        private_count=2,
        default_private_count=1,
    )
    target = "pipelines.flows.project_pipeline"
    with (
        patch(f"{target}.get_run_logger", return_value=MagicMock()),
        patch(f"{target}.validate_routing_mode", side_effect=lambda mode: mode),
        patch(f"{target}.snapshot_station_routing", return_value=snapshot),
        patch(f"{target}._sync_station_inventory"),
        patch(f"{target}._git_sha", return_value="abc"),
        patch(f"{target}.get_flow_context", return_value={"flow_run_id": RUN_ID}),
        patch(f"{target}.ensure_ops_audit_tables"),
        patch(f"{target}.get_engine", return_value=MagicMock()),
        patch(f"{target}.get_settings", return_value=settings),
        patch(f"{target}.get_project_config", side_effect=projects.__getitem__),
        patch(f"{target}.dbt_deps", return_value=_result("dbt deps")),
        patch(f"{target}.dbt_run_selector", return_value=_result("dbt run")),
        patch(f"{target}.dbt_test_selector", return_value=_result("dbt test")),
        patch(
            f"{target}._summary_from_result",
            return_value={"tests_failed": 0, "tests_passed": 1},
        ),
        patch(f"{target}.persist_dbt_audit"),
        patch(f"{target}.project_inference"),
        patch(f"{target}.notify_dbt_tests_failed"),
        patch(f"{target}.notify_flow_failure") as notify,
        patch(
            f"{target}.report_publication_integrity", side_effect=gate_side_effect
        ) as gate,
    ):
        flow = getattr(
            pipeline_module.project_pipeline, "fn", pipeline_module.project_pipeline
        )
        error = None
        try:
            flow(project_code="respira_gold")
        except Exception as exc:  # noqa: BLE001
            error = exc
    return gate, notify, error


def test_gate_runs_for_gold_only_with_the_snapshot_id():
    gate, notify, error = _run()
    assert error is None
    assert gate.call_count == 1
    kwargs = gate.call_args.kwargs
    assert kwargs["routing_run_id"] == RUN_ID
    assert kwargs["schema_name"] == "respira_gold"
    assert "test_run_results" in kwargs
    notify.assert_not_called()


def test_private_station_in_gold_fails_the_run():
    gate, notify, error = _run(
        gate_side_effect=PublicationIntegrityError(
            "Publication integrity check failed: 1 station(s) in gold stations "
            "are not published by the routing snapshot"
        )
    )
    assert error is not None
    assert "not published by the routing snapshot" in str(error)
    notify.assert_called()
