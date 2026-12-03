from __future__ import annotations

import subprocess
from datetime import datetime
from pathlib import Path

from pipelines.compat import flow, get_flow_context, get_run_logger
from pipelines.config.projects import ProjectConfig, get_project_config
from pipelines.config.settings import get_settings
from pipelines.flows.project_inference import project_inference
from pipelines.tasks.artifacts import (
    load_run_results,
    persist_dbt_audit,
    summarize_run_results,
)
from pipelines.tasks.db import ensure_ops_audit_tables, get_engine
from pipelines.tasks.dbt_tasks import (
    dbt_deps,
    dbt_run_selector,
    dbt_seed_selector,
    dbt_test_selector,
)
from pipelines.tasks.gates import (
    format_test_alert,
    raise_if_failed,
    should_alert_on_tests,
)
from pipelines.tasks.notifications import notify_dbt_tests_failed, notify_flow_failure
from pipelines.tasks.routing import snapshot_station_routing, validate_routing_mode
from pipelines.tasks.station_registry import sync_station_inventory

REPO_ROOT = Path(__file__).resolve().parents[2]


def _git_sha() -> str | None:
    try:
        completed = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        if completed.returncode == 0:
            return completed.stdout.strip() or None
    except Exception:  # noqa: BLE001
        return None
    return None


def _summary_from_result(result) -> dict:
    run_results = (
        load_run_results(result.run_results_path) if result.run_results_path else {}
    )
    return summarize_run_results(run_results)


def _sync_station_inventory(settings, engine, project, ctx, logger) -> None:
    """Assign stable station ids and refresh the station catalog.

    Runs before the project's dbt run because int_station_id_map reads the
    registry: a station first seen in this run must already have its id. The
    inventory views are rebuilt first so both syncs read current definitions,
    not whatever the previous run left behind.
    """
    inventory_result = dbt_run_selector(
        settings, selector=project.dbt_station_inventory_selector
    )
    persist_dbt_audit(
        engine, inventory_result, _summary_from_result(inventory_result), ctx
    )
    raise_if_failed(
        inventory_result,
        f"dbt station inventory stage failed for {project.project_code}",
    )

    # Registry and catalog in one snapshot; counts only in the log.
    result = sync_station_inventory(engine, schema_name=project.schema_name)
    logger.info(result.log_line())


def _prepare_project(settings, engine, project: ProjectConfig, ctx, logger) -> None:
    """Project seeds, their blocking tests and the station inventory sync.

    Everything that has to be in place before the routing snapshot: the
    snapshot reads the station catalog that the inventory sync refreshes.
    """
    if project.dbt_seed_selector:
        seed_result = dbt_seed_selector(settings, selector=project.dbt_seed_selector)
        seed_summary = _summary_from_result(seed_result)
        persist_dbt_audit(engine, seed_result, seed_summary, ctx)
        raise_if_failed(
            seed_result,
            f"dbt project seed stage failed for {project.project_code}",
        )

    if project.dbt_seed_tests_selector:
        seed_test_result = dbt_test_selector(
            settings, selector=project.dbt_seed_tests_selector
        )
        seed_test_summary = _summary_from_result(seed_test_result)
        persist_dbt_audit(engine, seed_test_result, seed_test_summary, ctx)
        raise_if_failed(
            seed_test_result,
            f"dbt project seed tests failed for {project.project_code}",
        )

    if project.dbt_station_inventory_selector:
        _sync_station_inventory(settings, engine, project, ctx, logger)


def _run_project(
    settings,
    engine,
    project: ProjectConfig,
    ctx,
    logger,
    *,
    dbt_vars: dict[str, object] | None,
    as_of: datetime | None,
) -> None:
    """Run and test the project's models from the routing snapshot, then infer."""
    project_result = dbt_run_selector(
        settings, selector=project.dbt_selector, vars_payload=dbt_vars
    )
    project_summary = _summary_from_result(project_result)
    persist_dbt_audit(engine, project_result, project_summary, ctx)
    raise_if_failed(
        project_result, f"dbt project stage failed for {project.project_code}"
    )

    test_result = dbt_test_selector(
        settings, selector=project.dbt_tests_selector, vars_payload=dbt_vars
    )
    test_summary = _summary_from_result(test_result)
    persist_dbt_audit(engine, test_result, test_summary, ctx)

    if (
        test_result.status != "success"
        and int(test_summary.get("tests_failed", 0)) <= 0
    ):
        raise RuntimeError(
            f"dbt project tests command failed unexpectedly for {project.project_code}"
        )

    if should_alert_on_tests(test_summary):
        ctx["selector"] = project.dbt_tests_selector
        notify_dbt_tests_failed(ctx, test_summary)
        logger.warning(format_test_alert(test_summary, project.dbt_tests_selector))

    if project.inference_enabled:
        project_inference(project_code=project.project_code, as_of=as_of, engine=engine)


@flow(name="project_pipeline")
def project_pipeline(project_code: str, as_of: datetime | None = None) -> None:
    logger = get_run_logger()
    settings = get_settings()
    project = get_project_config(project_code)
    # Downstream projects read this one's models (respira_private takes its
    # station ids from gold's int_station_id_map), so they are built in this
    # same run, after it, from the same routing snapshot.
    projects = [project] + [
        get_project_config(code) for code in project.downstream_projects
    ]
    engine = get_engine(settings)
    ensure_ops_audit_tables(engine)

    ctx = get_flow_context()
    ctx.update(
        {
            "target": settings.DBT_TARGET,
            "git_sha": _git_sha(),
            "project_code": project.project_code,
            "slack_webhook_url": settings.SLACK_WEBHOOK_URL,
            "flow_name": "project_pipeline",
        }
    )

    try:
        # Checked before any dbt call, so a bad value changes nothing.
        routing_mode = validate_routing_mode(settings.ROUTING_MODE)

        deps_result = dbt_deps(settings)
        deps_summary = _summary_from_result(deps_result)
        persist_dbt_audit(engine, deps_result, deps_summary, ctx)
        raise_if_failed(deps_result, "dbt deps failed")

        # Each dbt stage is audited under the project it builds.
        for current in projects:
            ctx["project_code"] = current.project_code
            _prepare_project(settings, engine, current, ctx, logger)

        # Frozen once per run, after the registry and catalog are current and
        # before any project's main models run; every dbt call below routes
        # stations from this snapshot only, and policy changes made meanwhile
        # apply to the next run. Only runs that keep the station inventory
        # take one: the snapshot reads that catalog. A failure here stops the
        # run before the main models, but the seeds and the inventory sync
        # above have already run.
        dbt_vars: dict[str, object] | None = None
        if any(current.dbt_station_inventory_selector for current in projects):
            routing = snapshot_station_routing(
                engine, flow_run_id=ctx.get("flow_run_id"), mode=routing_mode
            )
            dbt_vars = routing.dbt_vars()

        # A failing project stops the run, so a downstream project never builds
        # on top of an upstream run that did not complete.
        for current in projects:
            ctx["project_code"] = current.project_code
            _run_project(
                settings, engine, current, ctx, logger, dbt_vars=dbt_vars, as_of=as_of
            )
            logger.info(
                "project_pipeline completed for project_code=%s", current.project_code
            )
    except Exception as exc:  # noqa: BLE001
        notify_flow_failure(ctx, str(exc))
        raise
    finally:
        engine.dispose()


if __name__ == "__main__":
    project_pipeline(project_code="respira_gold")
