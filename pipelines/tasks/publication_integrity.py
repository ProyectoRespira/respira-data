"""Publication integrity gate and metrics for public outputs (DATA 08).

After a project that publishes (respira_gold) is built and tested, this module
answers two questions about the run's routing snapshot
(respira_control.station_routing, see pipelines/tasks/routing.py):

* Metrics: how many stations the snapshot made public, private and private by
  default; how many of them gold may publish right now; how many stations gold
  actually holds, and how many of those it may not publish; and how many
  visibility reconciliations failed. They go to the run log as one line and to
  a Prefect artifact, like the routing snapshot's own counts.
* Gate: in ``enforce`` mode the run fails when gold holds a station that the
  snapshot does not publish, a reading dated before its station's
  publish_from, a failed reconciliation, or when a blocking dbt integrity test
  failed. dbt test failures alone only alert (project_pipeline), so without
  this gate a private station in gold would leave the run green.

A station is publishable in a run when its snapshot decision is public and its
publish_from is not later than the moment the snapshot was taken. That is the
same rule as gold's int_published_stations (DATA 06), written here again on
purpose: the gate checks gold against the snapshot itself, not against the
model gold is built from, so a bug in that model cannot hide its own leak.

In ``report`` mode gold still publishes every station by design: the gate
never fails, and the counts show what enforce would remove.

Logs, errors and the artifact carry counts, the run id and the mode only.
Station codes, coordinates, measurements and policy reasons never leave the
database through this module; ``metrics_log_line`` is the only place a log
line is formatted, and its fields are integers.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass, field
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Engine

from pipelines.compat import get_run_logger, task
from pipelines.tasks.db_errors import DATABASE_ERRORS, describe_database_error

NO_CACHE: Any | None
try:
    from prefect.cache_policies import NO_CACHE as _PREFECT_NO_CACHE
except Exception:  # noqa: BLE001
    NO_CACHE = None
else:
    NO_CACHE = _PREFECT_NO_CACHE

ARTIFACT_KEY = "publication-integrity"
LOG_PREFIX = "publication_metrics"

# dbt tests whose failure must fail the run in enforce mode, matched on the
# test name (third part of the unique_id). publication_integrity_* are DATA 08's
# (dbt/tests/respira_gold/publication_integrity); routing_no_* are DATA 06's.
BLOCKING_TEST_PREFIXES = ("publication_integrity_", "routing_no_")

# Gold relations keyed by stable station id that are checked when they exist.
# station_inference_features and inference_results are absent in environments
# without inference.
STATION_RELATIONS = (
    ("station_readings_gold", "date_localtime"),
    ("station_inference_features", "date_utc"),
)

_SCHEMA_NAME = re.compile(r"^[a-z_][a-z0-9_]*$")
_RUN_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
_STAGE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")


class PublicationIntegrityError(RuntimeError):
    """Gold holds data its routing snapshot does not publish."""


@dataclass(frozen=True)
class PublicationMetrics:
    """Counts for one routing snapshot and the gold schema built from it.

    Every field but run_id and mode is a non-negative integer.
    """

    run_id: str
    mode: str
    # From the snapshot (respira_control.station_routing_run).
    stations: int
    public: int
    private: int
    default_private: int
    # Public with publish_from not later than the snapshot.
    publishable: int
    # Public, but publish_from is still in the future at snapshot time.
    public_pending: int
    # From gold.
    gold_stations: int
    gold_stations_not_publishable: int
    publishable_missing_from_gold: int
    gold_reading_stations_not_publishable: int
    gold_readings_before_publish_from: int
    gold_feature_stations_not_publishable: int
    gold_features_before_publish_from: int
    # From ops.station_reconciliation_failure.
    reconciliation_failures: int
    # Relations the counts could not cover because they do not exist.
    missing_relations: tuple[str, ...] = field(default=())

    @property
    def leaks(self) -> int:
        """Gold rows or stations the snapshot does not publish."""
        return (
            self.gold_stations_not_publishable
            + self.gold_reading_stations_not_publishable
            + self.gold_readings_before_publish_from
            + self.gold_feature_stations_not_publishable
            + self.gold_features_before_publish_from
        )

    @property
    def enforced(self) -> bool:
        # station_routing_run only stores report or enforce; anything else is
        # read as the stricter mode, like the dbt integrity tests do.
        return self.mode != "report"


_COUNT_FIELDS = (
    "stations",
    "public",
    "private",
    "default_private",
    "publishable",
    "public_pending",
    "gold_stations",
    "gold_stations_not_publishable",
    "publishable_missing_from_gold",
    "gold_reading_stations_not_publishable",
    "gold_readings_before_publish_from",
    "gold_feature_stations_not_publishable",
    "gold_features_before_publish_from",
    "reconciliation_failures",
)


def _relation(schema_name: str, name: str) -> str:
    if not _SCHEMA_NAME.fullmatch(schema_name):
        raise ValueError(f"Unsafe schema name: {schema_name!r}")
    return f"{schema_name}.{name}"


def _check_run_id(run_id: str) -> str:
    if not _RUN_ID.fullmatch(run_id or ""):
        raise ValueError("Not a valid routing snapshot id.")
    return run_id


# Every query below binds the run id; none selects a station code.
_RUN_SQL = text(
    """
    select mode, public_count, private_count, default_private_count
    from respira_control.station_routing_run
    where run_id = :run_id
    """
)

_PUBLISHABLE_CTE = """
    publishable as (
        select r.station_id, r.publish_from
        from respira_control.station_routing as r
        join respira_control.station_routing_run as run
          on run.run_id = r.run_id
        where r.run_id = :run_id
          and r.is_public
          and r.publish_from is not null
          and r.publish_from <= run.created_at
    )
"""

_SNAPSHOT_SQL = text(
    f"""
    with {_PUBLISHABLE_CTE}
    select
        (select count(*) from publishable) as publishable,
        (
            select count(*)
            from respira_control.station_routing as r
            where r.run_id = :run_id
              and r.is_public
              and r.station_id not in (select station_id from publishable)
        ) as public_pending
    """
)

_RECONCILIATION_FAILURES_SQL = text(
    """
    select count(*)
    from ops.station_reconciliation_failure
    where routing_run_id = :run_id
    """
)

_INSERT_RECONCILIATION_FAILURE_SQL = text(
    """
    insert into ops.station_reconciliation_failure
        (routing_run_id, project_code, stage, station_id, error)
    values (:run_id, :project_code, :stage, :station_id, :error)
    """
)


def _stations_sql(stations: str) -> Any:
    return text(
        f"""
        with {_PUBLISHABLE_CTE}
        select
            (select count(*) from {stations}) as gold_stations,
            (
                select count(*)
                from {stations} as s
                where not exists (
                    select 1 from publishable as p where p.station_id = s.id
                )
            ) as gold_stations_not_publishable,
            (
                select count(*)
                from publishable as p
                where not exists (
                    select 1 from {stations} as s where s.id = p.station_id
                )
            ) as publishable_missing_from_gold
        """
    )


def _station_rows_sql(relation: str, time_column: str) -> Any:
    # One scan: stations that may not be published, and rows of publishable
    # stations dated before their publish_from.
    return text(
        f"""
        with {_PUBLISHABLE_CTE}
        select
            count(distinct g.station_id) filter (where p.station_id is null)
                as stations_not_publishable,
            count(*) filter (
                where p.station_id is not null and g.{time_column} < p.publish_from
            ) as rows_before_publish_from
        from {relation} as g
        left join publishable as p
          on p.station_id = g.station_id
        """
    )


def _existing(connection, relations: Iterable[str]) -> set[str]:
    found = set()
    for relation in relations:
        exists = connection.execute(
            text("select to_regclass(:relation) is not null"), {"relation": relation}
        ).scalar_one()
        if exists:
            found.add(relation)
    return found


def collect_publication_metrics(
    engine: Engine, *, run_id: str, schema_name: str
) -> PublicationMetrics:
    """Count the snapshot's decisions and what gold holds against them.

    One REPEATABLE READ transaction, read-only. Raises
    PublicationIntegrityError when the snapshot does not exist or the counts
    cannot be read; database errors are described without their message or
    bound parameters, and nothing chains to them.
    """
    _check_run_id(run_id)
    stations = _relation(schema_name, "stations")
    station_relations = {
        name: (_relation(schema_name, name), time_column)
        for name, time_column in STATION_RELATIONS
    }
    database_error: str | None = None
    metrics: PublicationMetrics | None = None
    try:
        with engine.connect() as connection:
            connection = connection.execution_options(isolation_level="REPEATABLE READ")
            with connection.begin():
                run = (
                    connection.execute(_RUN_SQL, {"run_id": run_id}).mappings().first()
                )
                if run is None:
                    raise PublicationIntegrityError(
                        f"Routing snapshot {run_id} does not exist; publication "
                        "integrity cannot be checked."
                    )
                params = {"run_id": run_id}
                snapshot = connection.execute(_SNAPSHOT_SQL, params).mappings().one()
                existing = _existing(
                    connection,
                    [
                        stations,
                        "ops.station_reconciliation_failure",
                        *(relation for relation, _ in station_relations.values()),
                    ],
                )
                missing: list[str] = []

                gold = {
                    "gold_stations": 0,
                    "gold_stations_not_publishable": 0,
                    "publishable_missing_from_gold": 0,
                }
                if stations in existing:
                    gold = dict(
                        connection.execute(_stations_sql(stations), params)
                        .mappings()
                        .one()
                    )
                else:
                    missing.append(stations)

                per_relation: dict[str, Mapping[str, int]] = {}
                for name, (relation, time_column) in station_relations.items():
                    if relation not in existing:
                        missing.append(relation)
                        continue
                    per_relation[name] = (
                        connection.execute(
                            _station_rows_sql(relation, time_column), params
                        )
                        .mappings()
                        .one()
                    )

                failures = 0
                if "ops.station_reconciliation_failure" in existing:
                    failures = connection.execute(
                        _RECONCILIATION_FAILURES_SQL, params
                    ).scalar_one()
                else:
                    missing.append("ops.station_reconciliation_failure")

                readings = per_relation.get("station_readings_gold", {})
                features = per_relation.get("station_inference_features", {})
                metrics = PublicationMetrics(
                    run_id=run_id,
                    mode=str(run["mode"]),
                    stations=int(run["public_count"]) + int(run["private_count"]),
                    public=int(run["public_count"]),
                    private=int(run["private_count"]),
                    default_private=int(run["default_private_count"]),
                    publishable=int(snapshot["publishable"]),
                    public_pending=int(snapshot["public_pending"]),
                    gold_stations=int(gold["gold_stations"]),
                    gold_stations_not_publishable=int(
                        gold["gold_stations_not_publishable"]
                    ),
                    publishable_missing_from_gold=int(
                        gold["publishable_missing_from_gold"]
                    ),
                    gold_reading_stations_not_publishable=int(
                        readings.get("stations_not_publishable") or 0
                    ),
                    gold_readings_before_publish_from=int(
                        readings.get("rows_before_publish_from") or 0
                    ),
                    gold_feature_stations_not_publishable=int(
                        features.get("stations_not_publishable") or 0
                    ),
                    gold_features_before_publish_from=int(
                        features.get("rows_before_publish_from") or 0
                    ),
                    reconciliation_failures=int(failures),
                    missing_relations=tuple(missing),
                )
    except DATABASE_ERRORS as exc:
        database_error = describe_database_error(exc)

    if database_error is not None:
        # Outside the except block, so nothing chains to the driver error.
        raise PublicationIntegrityError(
            "Unable to read the routing snapshot or gold for the publication "
            f"integrity check: {database_error}"
        )
    assert metrics is not None
    return metrics


def blocking_test_failures(run_results: Mapping[str, Any] | None) -> list[str]:
    """Names of failed dbt integrity tests in a run_results payload.

    Only ``fail`` and ``error`` count: a test configured to warn (report mode)
    never blocks. Test names identify the check, never a station.
    """
    failed: list[str] = []
    for result in (run_results or {}).get("results", []):
        unique_id = str(result.get("unique_id", ""))
        parts = unique_id.split(".")
        if len(parts) < 3 or parts[0] != "test":
            continue
        name = parts[2]
        status = str(result.get("status", "")).lower()
        if status in {"fail", "error"} and name.startswith(BLOCKING_TEST_PREFIXES):
            failed.append(name)
    return sorted(set(failed))


def integrity_problems(
    metrics: PublicationMetrics, failed_tests: Iterable[str] = ()
) -> list[str]:
    """What makes the run fail, as count-only sentences. Empty when it passes.

    Reconciliation failures fail any mode. Everything else only fails enforce:
    report mode publishes every station on purpose.
    """
    problems: list[str] = []
    if metrics.reconciliation_failures:
        problems.append(
            f"{metrics.reconciliation_failures} station visibility "
            "reconciliation step(s) failed"
        )
    if not metrics.enforced:
        return problems
    if metrics.gold_stations_not_publishable:
        problems.append(
            f"{metrics.gold_stations_not_publishable} station(s) in gold stations "
            "are not published by the routing snapshot"
        )
    if metrics.gold_reading_stations_not_publishable:
        problems.append(
            f"{metrics.gold_reading_stations_not_publishable} station(s) with "
            "readings in gold are not published by the routing snapshot"
        )
    if metrics.gold_readings_before_publish_from:
        problems.append(
            f"{metrics.gold_readings_before_publish_from} gold reading(s) are "
            "dated before their station's publish_from"
        )
    if metrics.gold_feature_stations_not_publishable:
        problems.append(
            f"{metrics.gold_feature_stations_not_publishable} station(s) with ML "
            "features in gold are not published by the routing snapshot"
        )
    if metrics.gold_features_before_publish_from:
        problems.append(
            f"{metrics.gold_features_before_publish_from} gold ML feature row(s) "
            "are dated before their station's publish_from"
        )
    failed = sorted(set(failed_tests))
    if failed:
        problems.append("blocking dbt integrity test(s) failed: " + ", ".join(failed))
    return problems


def check_publication_integrity(
    metrics: PublicationMetrics, failed_tests: Iterable[str] = ()
) -> None:
    problems = integrity_problems(metrics, failed_tests)
    if problems:
        raise PublicationIntegrityError(
            f"Publication integrity check failed for routing run {metrics.run_id} "
            f"(mode {metrics.mode}): " + "; ".join(problems)
        )


def metrics_log_line(metrics: PublicationMetrics) -> str:
    """The single log line of a run's metrics: run id, mode and integers."""
    values = asdict(metrics)
    counts = " ".join(f"{name}={int(values[name])}" for name in _COUNT_FIELDS)
    return (
        f"{LOG_PREFIX} run_id={_check_run_id(metrics.run_id)} "
        f"mode={'enforce' if metrics.enforced else 'report'} {counts} "
        f"missing_relations={len(metrics.missing_relations)}"
    )


def metrics_markdown(metrics: PublicationMetrics) -> str:
    rows = "\n".join(
        f"| {name} | {int(getattr(metrics, name))} |" for name in _COUNT_FIELDS
    )
    note = (
        "Enforce: any station gold holds but may not publish fails the run."
        if metrics.enforced
        else "Report: gold still publishes every station; "
        "`gold_stations_not_publishable` is what enforce would remove."
    )
    missing = (
        f"\n\nRelations not found: {len(metrics.missing_relations)}."
        if metrics.missing_relations
        else ""
    )
    return (
        "# Publication integrity\n\n"
        f"Routing run `{metrics.run_id}`, mode `{metrics.mode}`.\n\n"
        "| metric | count |\n|---|---|\n"
        f"{rows}\n\n{note}{missing}"
    )


def _publish_artifact(metrics: PublicationMetrics, logger) -> None:
    try:
        from prefect.artifacts import create_markdown_artifact
    except Exception:  # noqa: BLE001
        return
    try:
        create_markdown_artifact(
            key=ARTIFACT_KEY,
            markdown=metrics_markdown(metrics),
            description="Station publication counts and gold integrity for this run.",
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "Unable to publish the publication integrity artifact: %s",
            type(exc).__name__,
        )


def record_reconciliation_failure(
    engine: Engine,
    *,
    routing_run_id: str,
    project_code: str,
    stage: str,
    error: BaseException,
    station_id: int | None = None,
) -> None:
    """Hook for DATA 07: record one failed reconciliation step.

    Stores the stable station id (never the code) and the error's class and
    SQLSTATE (never its message). Recording is best effort and never raises:
    the caller is already handling a failure and must re-raise its own.
    """
    _check_run_id(routing_run_id)
    if not _STAGE.fullmatch(stage):
        raise ValueError("stage must be a short lowercase identifier")
    if not _SCHEMA_NAME.fullmatch(project_code):
        raise ValueError("project_code must be a lowercase identifier")
    if isinstance(error, DATABASE_ERRORS):
        description = describe_database_error(error)
    else:
        description = type(error).__name__
    try:
        with engine.begin() as connection:
            connection.execute(
                _INSERT_RECONCILIATION_FAILURE_SQL,
                {
                    "run_id": routing_run_id,
                    "project_code": project_code,
                    "stage": stage,
                    "station_id": station_id,
                    "error": description,
                },
            )
    except DATABASE_ERRORS as exc:
        get_run_logger().warning(
            "Unable to record a reconciliation failure for routing run %s: %s",
            routing_run_id,
            describe_database_error(exc),
        )


@task(
    name="check_publication_integrity",
    **({"cache_policy": NO_CACHE} if NO_CACHE is not None else {}),
)
def report_publication_integrity(
    engine: Engine,
    *,
    routing_run_id: str,
    schema_name: str,
    test_run_results: Mapping[str, Any] | None = None,
) -> PublicationMetrics:
    """Log and publish the run's publication metrics, then gate on them.

    Call after the publishing project's dbt tests (and after DATA 07's
    reconciliation), passing the loaded run_results of that test command so
    blocking dbt integrity tests can fail the run too.
    """
    logger = get_run_logger()
    metrics = collect_publication_metrics(
        engine, run_id=routing_run_id, schema_name=schema_name
    )
    logger.info(metrics_log_line(metrics))
    if not metrics.enforced and metrics.leaks:
        logger.warning(
            "Routing run %s is in report mode: gold publishes %d station(s) the "
            "snapshot does not; enforce would remove them.",
            metrics.run_id,
            metrics.gold_stations_not_publishable,
        )
    _publish_artifact(metrics, logger)
    check_publication_integrity(metrics, blocking_test_failures(test_run_results))
    return metrics
