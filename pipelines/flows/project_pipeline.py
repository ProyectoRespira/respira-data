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
from pipelines.tasks.reconciliation import (
    apply_gold_reconciliation,
    prepare_gold_reconciliation,
)
from pipelines.tasks.routing import (
    RoutingSnapshot,
    snapshot_station_routing,
    validate_routing_mode,
)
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


def _build_project(
    settings,
    engine,
    project: ProjectConfig,
    ctx,
    logger,
    *,
    dbt_vars: dict[str, object] | None,
) -> None:
    """Run and test the project's models from the routing snapshot."""
    # The alert context belongs to the project being built: a selector left
    # over from an upstream project's test alert must not label this one.
    ctx["project_code"] = project.project_code
    ctx.pop("selector", None)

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
        ctx.pop("selector", None)


def _build_reconciled_project(
    settings,
    engine,
    project: ProjectConfig,
    ctx,
    logger,
    *,
    routing: RoutingSnapshot,
    dbt_vars: dict[str, object] | None,
    dbt_built: set[str],
) -> None:
    """Build the routed project and reconcile it to the snapshot (DATA 07).

    Before the build: delete what the snapshot forbids and plan the history to
    rebuild (pending work from failed earlier runs included). The build
    rebuilds it through the gold_rebuild var. After it: verify, and only then
    record the snapshot as applied. Any failure leaves the snapshot unapplied
    and fails the run; the next run picks up the pending work.
    """
    plan = prepare_gold_reconciliation(engine, project, routing)
    logger.info(plan.log_line())
    _build_project(
        settings,
        engine,
        project,
        ctx,
        logger,
        dbt_vars={**(dbt_vars or {}), **plan.dbt_vars()},
    )
    dbt_built.add(project.project_code)
    apply_gold_reconciliation(engine, project, routing, plan)
    logger.info(
        "Gold reconciled to routing snapshot run_id=%s; snapshot marked applied",
        routing.run_id,
    )


class ProjectPipelineError(RuntimeError):
    """One or more projects failed to build or to run inference.

    Each failure was already alerted under its own project when it was caught;
    this only marks the run failed once every independent stage has run.
    """


def _alert_project_failure(ctx, project: ProjectConfig, message: str, logger) -> None:
    """Alert one project's failure under that project's label.

    A copy of the context, so later stages cannot relabel the alert. The
    message is the stage's own error: dbt stage messages name the project and
    the dbt command, and registry/routing errors are sanitized at the source,
    so no station code reaches Slack.
    """
    alert_ctx = {**ctx, "project_code": project.project_code}
    alert_ctx.pop("selector", None)
    logger.error(
        "project_pipeline stage failed for project_code=%s: %s",
        project.project_code,
        message,
    )
    notify_flow_failure(alert_ctx, message)


@flow(name="project_pipeline")
def project_pipeline(project_code: str, as_of: datetime | None = None) -> None:
    logger = get_run_logger()
    settings = get_settings()
    project = get_project_config(project_code)
    # Downstream projects are built in this same run, after this one, from the
    # same routing snapshot. respira_private reads one model of gold:
    # int_station_id_map, its station ids (`dbt ls` on project_respira_private
    # lists no other gold parent).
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

    # Failures of one project's build or inference, already alerted. They do
    # not stop the other projects; the run fails at the end.
    failures: list[str] = []
    try:
        # Checked before any dbt call, so a bad value changes nothing.
        routing_mode = validate_routing_mode(settings.ROUTING_MODE)

        deps_result = dbt_deps(settings)
        deps_summary = _summary_from_result(deps_result)
        persist_dbt_audit(engine, deps_result, deps_summary, ctx)
        raise_if_failed(deps_result, "dbt deps failed")

        # Each dbt stage is audited under the project it builds. The root
        # project's preparation (seeds, station inventory) is what the routing
        # snapshot and every downstream project rely on, so its failure stops
        # the run. A downstream project's failure only skips that project.
        prepared: list[ProjectConfig] = []
        for current in projects:
            ctx["project_code"] = current.project_code
            if current is project:
                _prepare_project(settings, engine, current, ctx, logger)
                prepared.append(current)
                continue
            try:
                _prepare_project(settings, engine, current, ctx, logger)
            except Exception as exc:  # noqa: BLE001
                _alert_project_failure(ctx, current, str(exc), logger)
                failures.append(str(exc))
            else:
                prepared.append(current)
        # A routing failure belongs to the run, which is labelled by its root
        # project, not by whichever project was prepared last.
        ctx["project_code"] = project.project_code

        # Frozen once per run, after the registry and catalog are current and
        # before any project's main models run; every dbt call below routes
        # stations from this snapshot only, and policy changes made meanwhile
        # apply to the next run. Only runs that keep the station inventory
        # take one: the snapshot reads that catalog. A failure here stops the
        # run before the main models, but the seeds and the inventory sync
        # above have already run.
        dbt_vars: dict[str, object] | None = None
        routing: RoutingSnapshot | None = None
        if any(current.dbt_station_inventory_selector for current in projects):
            routing = snapshot_station_routing(
                engine,
                flow_run_id=ctx.get("flow_run_id"),
                mode=routing_mode,
                min_public_stations=settings.ROUTING_ENFORCE_MIN_PUBLIC_STATIONS,
            )
            # Enforce adds routing_mode=enforce: respira_gold then publishes
            # only the snapshot's public stations, from their publish_from on.
            # respira_private ignores both vars and keeps every station.
            dbt_vars = routing.dbt_vars()

        # Every project is built before any inference, and one project's
        # failure does not stop the next one: respira_private (the
        # institutional panel) does not use gold's ML output, and gold's
        # inference does not read respira_private.
        #
        # The one exception is a failed root build. respira_private takes its
        # station ids from gold's int_station_id_map; after a failed gold
        # build that view may be missing or still on an older definition, and
        # private would publish stations under ids that disagree with the
        # registry. So a downstream project is skipped, not built, when the
        # root project did not build.
        #
        # In enforce mode the routed project (gold) is also reconciled to the
        # snapshot around its build (DATA 07). Its dbt build is what private
        # needs; a reconciliation that fails after it still fails the run and
        # skips gold's inference, but does not skip private.
        built: set[str] = set()
        dbt_built: set[str] = set()
        for current in prepared:
            if current is not project and project.project_code not in dbt_built:
                message = (
                    f"dbt project stage skipped for {current.project_code}: "
                    f"{project.project_code} did not build"
                )
                logger.warning(message)
                failures.append(message)
                continue
            try:
                if (
                    routing is not None
                    and routing.enforced
                    and current.dbt_station_inventory_selector
                ):
                    _build_reconciled_project(
                        settings,
                        engine,
                        current,
                        ctx,
                        logger,
                        routing=routing,
                        dbt_vars=dbt_vars,
                        dbt_built=dbt_built,
                    )
                else:
                    _build_project(
                        settings, engine, current, ctx, logger, dbt_vars=dbt_vars
                    )
                    dbt_built.add(current.project_code)
            except Exception as exc:  # noqa: BLE001
                _alert_project_failure(ctx, current, str(exc), logger)
                failures.append(str(exc))
                continue
            built.add(current.project_code)
            logger.info("project_pipeline built project_code=%s", current.project_code)

        # Inference for every project that asks for it and whose own build
        # succeeded, whatever happened to the other projects.
        for current in prepared:
            if not current.inference_enabled or current.project_code not in built:
                continue
            ctx["project_code"] = current.project_code
            ctx.pop("selector", None)
            try:
                project_inference(
                    project_code=current.project_code, as_of=as_of, engine=engine
                )
            except Exception as exc:  # noqa: BLE001
                message = f"inference failed for {current.project_code}: {exc}"
                _alert_project_failure(ctx, current, message, logger)
                failures.append(message)
        ctx["project_code"] = project.project_code

        if failures:
            # Each failure was alerted above under its own project.
            raise ProjectPipelineError(
                f"project_pipeline failed for project_code={project_code}: "
                + "; ".join(failures)
            )
        logger.info("project_pipeline completed for project_code=%s", project_code)
    except ProjectPipelineError:
        raise
    except Exception as exc:  # noqa: BLE001
        notify_flow_failure(ctx, str(exc))
        raise
    finally:
        engine.dispose()


if __name__ == "__main__":
    project_pipeline(project_code="respira_gold")
