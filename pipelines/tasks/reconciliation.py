"""Targeted reconciliation of respira_gold to the routing snapshot (DATA 07).

With ROUTING_MODE=enforce the gold models only write what the run's routing
snapshot allows (DATA 06), but their incremental tables keep whatever earlier
runs wrote. This module closes the gap without a full refresh, in three steps
around the gold dbt build of project_pipeline:

1. ``prepare_gold_reconciliation`` (before the build), in one transaction:

   * finds every row in gold the snapshot does not allow: stations no longer
     public (or never public), and rows dated before a station's publish_from,
     in stations, station_readings_gold, station_inference_features and
     inference_results;
   * captures, before deleting, the regions those stations fed and the dates
     they had data, so the aggregates can be rebuilt without them;
   * diffs the snapshot against the last applied one: a station that became
     public, or whose publish_from moved earlier, is backfilled from
     publish_from, and its region recomputed;
   * deletes those rows and invalidates the forecasts of the affected regions
     over the affected dates (they were computed from region features that
     included the removed station);
   * records all of it in ops.gold_visibility_reconciliation, pending.

   It returns the ``gold_rebuild`` dbt var: every window of every pending
   record, this run's and those a failed earlier run left behind.

2. The gold build recomputes exactly those windows (gold_rebuild.sql).

3. ``apply_gold_reconciliation`` (after a successful build) verifies that gold
   holds nothing the snapshot forbids, then, in one transaction, marks the
   pending records applied and sets ``station_routing_run.applied_at``: that is
   the "last applied snapshot" the next run diffs against.

Why deletions are found from gold's contents rather than from the snapshot
diff alone: the first enforce run has no applied snapshot to diff against
(report mode published everything), and runs that failed or were built by
another flow in between leave rows the diff would not name. Comparing what is
in gold with what the snapshot allows covers all of these, and makes the step
idempotent: a retry finds nothing left to delete and rebuilds the pending
windows again, with the same result. Each check scans the station-keyed
tables once, which the hourly dbt tests already do several times over.

A failure anywhere leaves the run failed and the snapshot unapplied; the
webapp keeps blocking a privatised station on its own policy check meanwhile.
Logs carry counts only: no station code, and no station id either.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from pipelines.config.projects import ProjectConfig
from pipelines.tasks.db_errors import sanitize_database_errors
from pipelines.tasks.routing import RoutingSnapshot

REBUILD_VAR = "gold_rebuild"
WORK_LOG_TABLE = "ops.gold_visibility_reconciliation"
# Region aggregates carry a station's latest reading forward for up to
# region_station_freshness_hours (6 by default) after it.
REGION_PAD = timedelta(days=1)
# A forecast at as_of reads 24 hours of features (DEFAULT_WINDOW_HOURS) whose
# region columns cover the region window.
FORECAST_PAD = timedelta(days=2)
_LOCK_KEY = "respira_gold_visibility_reconciliation"


class ReconciliationError(RuntimeError):
    """Gold could not be reconciled to the routing snapshot."""


_errors = sanitize_database_errors(
    ReconciliationError, "Gold visibility reconciliation failed in the database"
)


@dataclass(frozen=True)
class _Relations:
    schema: str
    inference_runs: str | None
    inference_results: str | None

    @classmethod
    def for_project(cls, project: ProjectConfig) -> _Relations:
        return cls(
            schema=project.schema_name,
            inference_runs=project.inference_runs_table,
            inference_results=project.inference_results_table,
        )

    @property
    def stations(self) -> str:
        return f"{self.schema}.stations"

    @property
    def regions(self) -> str:
        return f"{self.schema}.regions"

    @property
    def readings(self) -> str:
        return f"{self.schema}.station_readings_gold"

    @property
    def features(self) -> str:
        return f"{self.schema}.station_inference_features"


@dataclass(frozen=True)
class ReconciliationPlan:
    routing_run_id: str
    # Pending work-log records this build must apply.
    pending_ids: tuple[int, ...] = ()
    station_windows: tuple[tuple[int, datetime], ...] = ()
    region_windows: tuple[tuple[int, datetime, datetime], ...] = ()
    # This run's own deletes and backfills.
    stations_removed: int = 0
    stations_backfilled: int = 0
    deleted_rows: Mapping[str, int] = field(default_factory=dict)
    first_enforce_run: bool = False

    def dbt_vars(self) -> dict[str, object]:
        if not self.station_windows and not self.region_windows:
            return {}
        return {
            REBUILD_VAR: {
                "stations": [
                    [station_id, start.isoformat()]
                    for station_id, start in self.station_windows
                ],
                "regions": [
                    [region_id, start.isoformat(), end.isoformat()]
                    for region_id, start, end in self.region_windows
                ],
            }
        }

    def log_line(self) -> str:
        deleted = ", ".join(
            f"{relation}={count}"
            for relation, count in sorted(self.deleted_rows.items())
        )
        return (
            "Gold visibility reconciliation planned: "
            f"stations_removed={self.stations_removed} "
            f"stations_backfilled={self.stations_backfilled} "
            f"deleted=[{deleted or 'none'}] "
            f"pending_records={len(self.pending_ids)} "
            f"station_windows={len(self.station_windows)} "
            f"region_windows={len(self.region_windows)}"
            + (" first_enforce_run=true" if self.first_enforce_run else "")
        )


# --------------------------------------------------------------------------
# SQL
# --------------------------------------------------------------------------

# The same rule as int_published_stations: public in the snapshot, with a
# publish_from not later than the moment the snapshot was taken.
_ALLOWED_SQL = """
    create temporary table reconcile_allowed on commit drop as
    select routing.station_id, routing.publish_from
    from respira_control.station_routing routing
    join respira_control.station_routing_run routing_run
      on routing_run.run_id = routing.run_id
    where routing.run_id = :run_id
      and routing.is_public
      and routing.publish_from is not null
      and routing.publish_from <= routing_run.created_at
"""

_LAST_APPLIED_SQL = """
    select run_id
    from respira_control.station_routing_run
    where mode = 'enforce'
      and applied_at is not null
    order by applied_at desc
    limit 1
"""

_PREVIOUSLY_ALLOWED_SQL = """
    select routing.station_id, routing.publish_from
    from respira_control.station_routing routing
    join respira_control.station_routing_run routing_run
      on routing_run.run_id = routing.run_id
    where routing.run_id = :run_id
      and routing.is_public
      and routing.publish_from is not null
      and routing.publish_from <= routing_run.created_at
"""


def _relation_exists(connection: Connection, relation: str | None) -> bool:
    if relation is None:
        return False
    return bool(
        connection.execute(
            text("select to_regclass(:relation) is not null"), {"relation": relation}
        ).scalar_one()
    )


def _forbidden_by_station(
    connection: Connection, relation: str, date_column: str
) -> dict[int, tuple[datetime, datetime, int]]:
    """station_id -> (first, last, rows) of rows the snapshot does not allow."""
    rows = connection.execute(
        text(
            f"""
            select r.station_id,
                   min(r.{date_column}) as first_at,
                   max(r.{date_column}) as last_at,
                   count(*) as n
            from {relation} r
            left join reconcile_allowed a on a.station_id = r.station_id
            where a.station_id is null
               or r.{date_column} < a.publish_from
            group by r.station_id
            """
        )
    ).all()
    return {int(sid): (first, last, int(n)) for sid, first, last, n in rows}


def _forbidden_forecasts(
    connection: Connection, rel: _Relations
) -> dict[int, tuple[datetime, datetime, int]]:
    rows = connection.execute(
        text(
            f"""
            select ir.station_id,
                   min(run.as_of) as first_at,
                   max(run.as_of) as last_at,
                   count(*) as n
            from {rel.inference_results} ir
            join {rel.inference_runs} run on run.id = ir.inference_run_id
            left join reconcile_allowed a on a.station_id = ir.station_id
            where a.station_id is null
               or run.as_of < a.publish_from
            group by ir.station_id
            """
        )
    ).all()
    return {int(sid): (first, last, int(n)) for sid, first, last, n in rows}


def _forbidden_stations(connection: Connection, rel: _Relations) -> dict[int, Any]:
    rows = connection.execute(
        text(
            f"""
            select s.id, s.region_id
            from {rel.stations} s
            left join reconcile_allowed a on a.station_id = s.id
            where a.station_id is null
            """
        )
    ).all()
    return {int(sid): region_id for sid, region_id in rows}


def _catalog_regions(
    connection: Connection, rel: _Relations, station_ids: Iterable[int]
) -> dict[int, int]:
    """Region of each station by its catalog region_code, for stations gold's
    stations table does not (or no longer) list."""
    ids = sorted(set(station_ids))
    if not ids or not _relation_exists(connection, rel.regions):
        return {}
    rows = connection.execute(
        text(
            f"""
            select catalog.station_id, regions.id
            from respira_control.station_catalog catalog
            join {rel.regions} regions on regions.region_code = catalog.region_code
            where catalog.station_id = any(:ids)
            """
        ),
        {"ids": ids},
    ).all()
    return {int(sid): int(region_id) for sid, region_id in rows}


def _delete_forbidden(
    connection: Connection, relation: str, date_column: str, ids: list[int]
) -> int:
    if not ids:
        return 0
    return connection.execute(
        text(
            f"""
            delete from {relation} r
            where r.station_id = any(:ids)
              and not exists (
                  select 1
                  from reconcile_allowed a
                  where a.station_id = r.station_id
                    and r.{date_column} >= a.publish_from
              )
            """
        ),
        {"ids": ids},
    ).rowcount


def _delete_forbidden_forecasts(
    connection: Connection, rel: _Relations, ids: list[int]
) -> int:
    if not ids:
        return 0
    return connection.execute(
        text(
            f"""
            delete from {rel.inference_results} ir
            using {rel.inference_runs} run
            where run.id = ir.inference_run_id
              and ir.station_id = any(:ids)
              and not exists (
                  select 1
                  from reconcile_allowed a
                  where a.station_id = ir.station_id
                    and run.as_of >= a.publish_from
              )
            """
        ),
        {"ids": ids},
    ).rowcount


def _invalidate_region_forecasts(
    connection: Connection,
    rel: _Relations,
    windows: list[tuple[int, datetime, datetime]],
) -> int:
    """Forecasts of every station in a region whose aggregates are rebuilt.

    Their features included the region aggregates the removed station fed, so
    they are deleted for runs inside the window (plus the inference input
    window). Forecasts cannot be recomputed for a past as_of; the inference
    that follows this build produces the current ones from clean features.
    """
    if not windows or not _relation_exists(connection, rel.stations):
        return 0
    return connection.execute(
        text(
            f"""
            delete from {rel.inference_results} ir
            using {rel.inference_runs} run,
                  {rel.stations} s,
                  unnest(
                      cast(:region_ids as bigint[]),
                      cast(:starts as timestamptz[]),
                      cast(:ends as timestamptz[])
                  ) as w(region_id, window_start, window_end)
            where run.id = ir.inference_run_id
              and s.id = ir.station_id
              and s.region_id = w.region_id
              and run.as_of >= w.window_start
              and run.as_of <= w.window_end + make_interval(secs => :pad)
            """
        ),
        {
            "region_ids": [w[0] for w in windows],
            "starts": [w[1] for w in windows],
            "ends": [w[2] for w in windows],
            "pad": (FORECAST_PAD - REGION_PAD).total_seconds(),
        },
    ).rowcount


def _merge_windows(
    station_windows: Iterable[tuple[int, datetime]],
    region_windows: Iterable[tuple[int, datetime, datetime]],
) -> tuple[
    tuple[tuple[int, datetime], ...], tuple[tuple[int, datetime, datetime], ...]
]:
    """One window per station (earliest start) and per region (widest span)."""
    stations: dict[int, datetime] = {}
    for station_id, start in station_windows:
        stations[station_id] = min(start, stations.get(station_id, start))
    regions: dict[int, tuple[datetime, datetime]] = {}
    for region_id, start, end in region_windows:
        if region_id in regions:
            old_start, old_end = regions[region_id]
            start, end = min(start, old_start), max(end, old_end)
        regions[region_id] = (start, end)
    return (
        tuple(sorted(stations.items())),
        tuple((rid, s, e) for rid, (s, e) in sorted(regions.items())),
    )


def _parse_ts(value: str) -> datetime:
    return datetime.fromisoformat(value)


def _pending(connection: Connection, project_code: str) -> list[Mapping[str, Any]]:
    return list(
        connection.execute(
            text(
                f"""
                select id, station_windows, region_windows
                from {WORK_LOG_TABLE}
                where project_code = :project_code
                  and applied_at is null
                order by id
                """
            ),
            {"project_code": project_code},
        ).mappings()
    )


def _as_json(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value


# --------------------------------------------------------------------------
# Steps
# --------------------------------------------------------------------------


def _require_enforced(snapshot: RoutingSnapshot) -> None:
    if not snapshot.enforced:
        raise ReconciliationError(
            "Gold visibility reconciliation only runs in ROUTING_MODE=enforce; "
            f"snapshot {snapshot.run_id} is in mode {snapshot.mode!r}."
        )


@_errors
def prepare_gold_reconciliation(
    engine: Engine,
    project: ProjectConfig,
    snapshot: RoutingSnapshot,
    *,
    now: datetime | None = None,
) -> ReconciliationPlan:
    """Delete what the snapshot forbids and plan the rebuild. One transaction."""
    _require_enforced(snapshot)
    rel = _Relations.for_project(project)
    with engine.begin() as connection:
        connection.execute(
            text("select pg_advisory_xact_lock(hashtext(:key))"), {"key": _LOCK_KEY}
        )
        now = now or connection.execute(text("select now()")).scalar_one()
        connection.execute(text(_ALLOWED_SQL), {"run_id": snapshot.run_id})
        allowed = {
            int(sid): publish_from
            for sid, publish_from in connection.execute(
                text("select station_id, publish_from from reconcile_allowed")
            ).all()
        }

        has_stations = _relation_exists(connection, rel.stations)
        has_readings = _relation_exists(connection, rel.readings)
        has_features = _relation_exists(connection, rel.features)
        has_forecasts = _relation_exists(
            connection, rel.inference_results
        ) and _relation_exists(connection, rel.inference_runs)

        # 1. Capture, before anything is deleted.
        gold_stations = _forbidden_stations(connection, rel) if has_stations else {}
        readings = (
            _forbidden_by_station(connection, rel.readings, "date_localtime")
            if has_readings
            else {}
        )
        features = (
            _forbidden_by_station(connection, rel.features, "date_utc")
            if has_features
            else {}
        )
        forecasts = _forbidden_forecasts(connection, rel) if has_forecasts else {}

        removed = sorted(
            set(gold_stations) | set(readings) | set(features) | set(forecasts)
        )
        # The region each removed station fed: as gold published it, else by
        # its catalog region (a station already dropped from `stations` by an
        # earlier build whose reconciliation failed).
        region_of: dict[int, int] = {}
        if has_stations and removed:
            for sid, region_id in connection.execute(
                text(f"select id, region_id from {rel.stations} where id = any(:ids)"),
                {"ids": removed},
            ).all():
                if region_id is not None:
                    region_of[int(sid)] = int(region_id)
        for sid, region_id in _catalog_regions(
            connection, rel, [s for s in removed if s not in region_of]
        ).items():
            region_of[sid] = region_id

        region_windows: list[tuple[int, datetime, datetime]] = []
        for sid in removed:
            spans = [s for s in (readings.get(sid), features.get(sid)) if s]
            if not spans or sid not in region_of:
                continue
            first = min(span[0] for span in spans)
            last = max(span[1] for span in spans)
            region_windows.append((region_of[sid], first, last + REGION_PAD))

        # 2. Backfill: public now, and not (or later) in the last applied
        # snapshot. Without an applied snapshot, report mode published every
        # station's full history, so there is nothing to backfill.
        last_applied = connection.execute(text(_LAST_APPLIED_SQL)).scalar()
        station_windows: list[tuple[int, datetime]] = []
        if last_applied is not None:
            previously = {
                int(sid): publish_from
                for sid, publish_from in connection.execute(
                    text(_PREVIOUSLY_ALLOWED_SQL), {"run_id": last_applied}
                ).all()
            }
            for sid, publish_from in sorted(allowed.items()):
                before = previously.get(sid)
                if before is None or publish_from < before:
                    station_windows.append((sid, publish_from))
            backfill_regions = _catalog_regions(
                connection, rel, [sid for sid, _start in station_windows]
            )
            for sid, start in station_windows:
                if sid in backfill_regions:
                    region_windows.append(
                        (backfill_regions[sid], start, now + REGION_PAD)
                    )

        # 3. Delete.
        deleted: dict[str, int] = {}
        if has_forecasts:
            deleted["inference_results"] = _delete_forbidden_forecasts(
                connection, rel, sorted(forecasts)
            )
            invalidated = _invalidate_region_forecasts(connection, rel, region_windows)
            if invalidated:
                deleted["inference_results_invalidated"] = invalidated
        if has_features:
            deleted["station_inference_features"] = _delete_forbidden(
                connection, rel.features, "date_utc", sorted(features)
            )
        if has_readings:
            deleted["station_readings_gold"] = _delete_forbidden(
                connection, rel.readings, "date_localtime", sorted(readings)
            )
        if has_stations and gold_stations:
            deleted["stations"] = connection.execute(
                text(f"delete from {rel.stations} where id = any(:ids)"),
                {"ids": sorted(gold_stations)},
            ).rowcount
        deleted = {name: count for name, count in deleted.items() if count}

        # 4. Record this run's work, then gather everything still pending.
        if removed or station_windows or region_windows:
            connection.execute(
                text(
                    f"""
                    insert into {WORK_LOG_TABLE} (
                        project_code, routing_run_id, removed_station_ids,
                        station_windows, region_windows, deleted_rows
                    ) values (
                        :project_code, :run_id, :removed,
                        cast(:station_windows as jsonb),
                        cast(:region_windows as jsonb),
                        cast(:deleted as jsonb)
                    )
                    """
                ),
                {
                    "project_code": project.project_code,
                    "run_id": snapshot.run_id,
                    "removed": removed,
                    "station_windows": json.dumps(
                        [[sid, start.isoformat()] for sid, start in station_windows]
                    ),
                    "region_windows": json.dumps(
                        [
                            [rid, start.isoformat(), end.isoformat()]
                            for rid, start, end in region_windows
                        ]
                    ),
                    "deleted": json.dumps(deleted),
                },
            )

        pending = _pending(connection, project.project_code)
        all_station_windows: list[tuple[int, datetime]] = []
        all_region_windows: list[tuple[int, datetime, datetime]] = []
        for record in pending:
            for sid, start in _as_json(record["station_windows"]):
                # A station private again by now must not be backfilled.
                if int(sid) in allowed:
                    all_station_windows.append(
                        (int(sid), max(_parse_ts(start), allowed[int(sid)]))
                    )
            for rid, start, end in _as_json(record["region_windows"]):
                all_region_windows.append((int(rid), _parse_ts(start), _parse_ts(end)))
        merged_stations, merged_regions = _merge_windows(
            all_station_windows, all_region_windows
        )

    return ReconciliationPlan(
        routing_run_id=snapshot.run_id,
        pending_ids=tuple(int(record["id"]) for record in pending),
        station_windows=merged_stations,
        region_windows=merged_regions,
        stations_removed=len(removed),
        stations_backfilled=len(station_windows),
        deleted_rows=deleted,
        first_enforce_run=last_applied is None,
    )


@_errors
def verify_gold_matches_snapshot(
    engine: Engine, project: ProjectConfig, snapshot: RoutingSnapshot
) -> dict[str, int]:
    """Rows gold still holds that the snapshot forbids, per relation."""
    _require_enforced(snapshot)
    rel = _Relations.for_project(project)
    with engine.begin() as connection:
        connection.execute(text(_ALLOWED_SQL), {"run_id": snapshot.run_id})
        found: dict[str, int] = {}
        if _relation_exists(connection, rel.stations):
            found["stations"] = len(_forbidden_stations(connection, rel))
        for relation, column in (
            (rel.readings, "date_localtime"),
            (rel.features, "date_utc"),
        ):
            if _relation_exists(connection, relation):
                found[relation.split(".")[-1]] = sum(
                    n
                    for _f, _l, n in _forbidden_by_station(
                        connection, relation, column
                    ).values()
                )
        if _relation_exists(connection, rel.inference_results) and _relation_exists(
            connection, rel.inference_runs
        ):
            found["inference_results"] = sum(
                n for _f, _l, n in _forbidden_forecasts(connection, rel).values()
            )
    return {relation: count for relation, count in found.items() if count}


@_errors
def _mark_applied(
    engine: Engine,
    project: ProjectConfig,
    snapshot: RoutingSnapshot,
    plan: ReconciliationPlan,
) -> None:
    with engine.begin() as connection:
        if plan.pending_ids:
            connection.execute(
                text(
                    f"""
                    update {WORK_LOG_TABLE}
                    set applied_at = now(), applied_routing_run_id = :run_id
                    where id = any(:ids) and applied_at is null
                    """
                ),
                {"run_id": snapshot.run_id, "ids": list(plan.pending_ids)},
            )
        connection.execute(
            text(
                """
                update respira_control.station_routing_run
                set applied_at = now()
                where run_id = :run_id and applied_at is null
                """
            ),
            {"run_id": snapshot.run_id},
        )


def apply_gold_reconciliation(
    engine: Engine,
    project: ProjectConfig,
    snapshot: RoutingSnapshot,
    plan: ReconciliationPlan,
) -> None:
    """Verify gold against the snapshot, then record the snapshot as applied.

    Called only after the gold build succeeded. If gold still holds a row the
    snapshot forbids, nothing is marked: the run fails and the next one
    reconciles again.
    """
    remaining = verify_gold_matches_snapshot(engine, project, snapshot)
    if remaining:
        counts = ", ".join(f"{name}={n}" for name, n in sorted(remaining.items()))
        raise ReconciliationError(
            "respira_gold still holds rows the routing snapshot "
            f"{snapshot.run_id} does not allow ({counts}); the snapshot was not "
            "marked applied."
        )
    _mark_applied(engine, project, snapshot, plan)
