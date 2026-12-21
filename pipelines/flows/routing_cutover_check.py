"""Read-only gate of the routing cutover (DATA 09).

Runs both checks in ``pipelines/tasks/cutover_checks.py`` against the
warehouse and fails when either would let the cutover remove data or access:

1. Comparison: the latest routing snapshot (or ``run_id``) against
   respira_gold. Blocking when gold would lose a station, or rows dated
   before a station's ``publish_from``, that is not in ``accepted_codes``.
   Fails without comparing if the snapshot no longer matches the current
   effective policy (take a fresh one first) unless ``allow_drift``.
2. Private readiness: respira_private has every gold station under the same
   id, with at least gold's recent readings, and the private backend role can
   read it. Skipped with ``skip_private=True``.

Writes nothing. The report lists counts and station ids, never measurements
or coordinates. The CLI also prints station codes (its output stays in the
operator's terminal); the Prefect flow logs ids only, because after a
privatisation and before its reconciliation gold may still hold a private
station. ``accepted_codes`` takes codes either way.

Run it before ``ROUTING_MODE=enforce`` and again after the first
reconciliation (docs/routing-cutover-runbook.md): after enforce, the first
check must report nothing at all.

Locally or in the app container:
``python -m pipelines.flows.routing_cutover_check [--run-id ID] [--accept CODE
...] [--allow-drift] [--skip-private] [--window-hours N]``.
Exit status 0 when both pass, 1 when either finds a blocking difference, 2
when a check cannot run (no snapshot, stale snapshot, database error).
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Callable
from dataclasses import dataclass

from pipelines.compat import flow, get_run_logger
from pipelines.config.projects import get_project_config
from pipelines.config.settings import get_settings
from pipelines.tasks.cutover_checks import (
    DEFAULT_READINGS_WINDOW_HOURS,
    CutoverCheckError,
    PrivateReadiness,
    RoutingGoldComparison,
    check_private_readiness,
    compare_routing_with_gold,
)
from pipelines.tasks.db import get_engine


class CutoverBlockedError(RuntimeError):
    """A check ran and found differences that block the cutover."""


@dataclass(frozen=True)
class CutoverCheckResult:
    comparison: RoutingGoldComparison
    readiness: PrivateReadiness | None

    @property
    def blocking(self) -> list[str]:
        reasons = []
        if self.comparison.is_blocking:
            reasons.append(
                f"{len(self.comparison.blocking_hidden)} station(s) would leave gold "
                f"and {len(self.comparison.blocking_early_readings)} would lose "
                "rows before publish_from"
            )
        if self.readiness is not None and not self.readiness.is_ready:
            reasons.append("respira_private is not ready")
        return reasons


def run_cutover_check(
    *,
    gold_project: str,
    private_project: str,
    run_id: str | None,
    accepted_codes: list[str] | None,
    allow_drift: bool,
    skip_private: bool,
    window_hours: int,
    emit: Callable[[str], None],
    include_codes: bool,
) -> CutoverCheckResult:
    settings = get_settings()
    gold_schema = get_project_config(gold_project).schema_name
    private_schema = get_project_config(private_project).schema_name
    engine = get_engine(settings)
    try:
        # One REPEATABLE READ, read-only transaction: both checks see the same
        # state even while the pipeline or the Admin write.
        with engine.connect() as connection:
            connection = connection.execution_options(isolation_level="REPEATABLE READ")
            with connection.begin():
                connection.exec_driver_sql("set transaction read only")
                comparison = compare_routing_with_gold(
                    connection,
                    gold_schema=gold_schema,
                    run_id=run_id,
                    accepted_codes=accepted_codes or (),
                    allow_drift=allow_drift,
                )
                readiness = (
                    None
                    if skip_private
                    else check_private_readiness(
                        connection,
                        gold_schema=gold_schema,
                        private_schema=private_schema,
                        private_role=settings.BACKEND_PRIVATE_DB_ROLE,
                        window_hours=window_hours,
                    )
                )
    finally:
        engine.dispose()

    emit("== routing snapshot vs respira_gold ==")
    for line in comparison.report_lines(include_codes=include_codes):
        emit(line)
    if readiness is not None:
        emit("== respira_private readiness ==")
        for line in readiness.report_lines(include_codes=include_codes):
            emit(line)

    result = CutoverCheckResult(comparison=comparison, readiness=readiness)
    if result.blocking:
        raise CutoverBlockedError("Cutover blocked: " + "; ".join(result.blocking))
    return result


@flow(name="routing_cutover_check")
def routing_cutover_check(
    run_id: str | None = None,
    accepted_codes: list[str] | None = None,
    allow_drift: bool = False,
    skip_private: bool = False,
    window_hours: int = DEFAULT_READINGS_WINDOW_HOURS,
    gold_project: str = "respira_gold",
    private_project: str = "respira_private",
) -> dict:
    logger = get_run_logger()
    result = run_cutover_check(
        gold_project=gold_project,
        private_project=private_project,
        run_id=run_id,
        accepted_codes=accepted_codes,
        allow_drift=allow_drift,
        skip_private=skip_private,
        window_hours=window_hours,
        emit=lambda line: logger.info("cutover check: %s", line),
        # Prefect logs get ids only; see pipelines/tasks/cutover_checks.py.
        include_codes=False,
    )
    comparison = result.comparison
    return {
        "run_id": comparison.snapshot.run_id,
        "mode": comparison.snapshot.mode,
        "gold_stations": comparison.gold_stations,
        "published_stations": comparison.published_stations,
        "hidden": len(comparison.hidden),
        "published_missing_from_gold": len(comparison.published_missing_from_gold),
        "early_readings": len(comparison.early_readings),
        "private_ready": None
        if result.readiness is None
        else result.readiness.is_ready,
    }


def _main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--run-id", default=None, help="Snapshot to compare (default: latest)."
    )
    parser.add_argument(
        "--accept",
        dest="accepted_codes",
        action="append",
        default=None,
        help="Station code expected to leave gold or lose early rows; repeatable.",
    )
    parser.add_argument(
        "--allow-drift",
        action="store_true",
        help="Compare even if policies or the catalog changed after the snapshot.",
    )
    parser.add_argument(
        "--skip-private", action="store_true", help="Skip the respira_private check."
    )
    parser.add_argument(
        "--window-hours", type=int, default=DEFAULT_READINGS_WINDOW_HOURS
    )
    parser.add_argument("--gold-project", default="respira_gold")
    parser.add_argument("--private-project", default="respira_private")
    args = parser.parse_args(argv)
    try:
        run_cutover_check(
            gold_project=args.gold_project,
            private_project=args.private_project,
            run_id=args.run_id,
            accepted_codes=args.accepted_codes,
            allow_drift=args.allow_drift,
            skip_private=args.skip_private,
            window_hours=args.window_hours,
            emit=print,
            include_codes=True,
        )
    except CutoverBlockedError as exc:
        print(f"BLOCKED: {exc}", file=sys.stderr)
        return 1
    except CutoverCheckError as exc:
        print(f"CANNOT CHECK: {exc}", file=sys.stderr)
        return 2
    print("PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(_main())
