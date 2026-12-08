"""Per-run station routing snapshot (respira_control.station_routing).

Before the project's main models run, the project pipeline freezes the publication
decision of every catalogued station into an immutable snapshot keyed by the
Prefect flow run id. Projects receive that id as the ``routing_run_id`` dbt var
and route stations from the snapshot only, never from the live policy tables:
an Admin change made while a run is in flight therefore lands in the next
snapshot instead of splitting one run between two decisions.

``ROUTING_MODE=report`` writes and reports the snapshot without changing any
project output. ``enforce`` is rejected until the models that act on it exist
(DATA 06): recording it earlier would claim on station_routing_run that gold
was reconciled when it was not.

Anything that makes the decision untrustworthy fails the flow before the
project's main models run: control unreadable, duplicate codes or ids, invalid
policies, or a public station policy for a code the catalog does not know. The
project's seeds and the station inventory sync (registry and catalog) have
already run by then.

Station policies have no foreign key to the catalog, and the two directions are
treated differently on purpose. A private policy for a code not yet in the
catalog is fine: it simply has no row in effective_station_policy until the
station appears, and the station is private either way. A public policy for a
code missing from the catalog fails the flow: it is most likely a typo, and
routing would otherwise ignore it while the operator believes the station is
published.

Logs, errors and the Prefect artifact carry counts only. Codes, coordinates and
measurements of private stations must never reach Prefect; the one exception is
an unknown public code, which an operator explicitly declared public.
"""

from __future__ import annotations

import uuid
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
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

ROUTING_MODES = ("report", "enforce")
# Modes project_pipeline accepts today. "enforce" joins once DATA 06 makes the
# gold models act on the snapshot.
SUPPORTED_ROUTING_MODES = ("report",)
DECISION_SOURCES = frozenset({"station", "source", "default"})
ROUTING_RUN_ID_VAR = "routing_run_id"
ARTIFACT_KEY = "station-routing-snapshot"
# Prefect falls back to this id outside a flow run (scripts, local runs). It is
# not unique, and run_id is the snapshot's primary key.
_NON_UNIQUE_RUN_IDS = frozenset({"", "local"})
_MAX_REPORTED_CODES = 20

_EXISTING_RUN_SQL = text(
    """
    select mode, public_count, private_count, default_private_count
    from respira_control.station_routing_run
    where run_id = :run_id
    """
)

# A Prefect retry reuses the snapshot of its first attempt, but the inventory
# sync runs again before it and may have registered or retired stations since.
# Counts only: the codes themselves must not reach the logs.
_REUSED_SNAPSHOT_DRIFT_SQL = text(
    """
    select
        (
            select count(*)
            from respira_control.effective_station_policy as e
            where not exists (
                select 1
                from respira_control.station_routing as r
                where r.run_id = :run_id
                  and r.station_code = e.station_code
            )
        ) as stations_added,
        (
            select count(*)
            from respira_control.station_routing as r
            where r.run_id = :run_id
              and not exists (
                  select 1
                  from respira_control.effective_station_policy as e
                  where e.station_code = r.station_code
              )
        ) as stations_removed
    """
)

_EFFECTIVE_POLICY_SQL = text(
    """
    select station_code, station_id, is_public, publish_from, decision_source
    from respira_control.effective_station_policy
    order by station_code
    """
)

# An explicit public policy for a code the catalog does not know is most likely
# a typo; routing would silently ignore it while the operator believes the
# station is published.
_UNKNOWN_PUBLIC_CODES_SQL = text(
    """
    select p.station_code
    from respira_control.station_publication_policy as p
    where p.is_public
      and not exists (
          select 1
          from respira_control.station_catalog as c
          where c.station_code = p.station_code
      )
    order by p.station_code
    """
)

_INSERT_RUN_SQL = text(
    """
    insert into respira_control.station_routing_run (
        run_id, mode, public_count, private_count, default_private_count
    )
    values (
        :run_id, :mode, :public_count, :private_count, :default_private_count
    )
    """
)

_INSERT_STATION_SQL = text(
    """
    insert into respira_control.station_routing (
        run_id, station_code, station_id, is_public, publish_from,
        decision_source, created_at
    )
    values (
        :run_id, :station_code, :station_id, :is_public, :publish_from,
        :decision_source, now()
    )
    """
)


class RoutingSnapshotError(RuntimeError):
    """The routing decision cannot be trusted; no project may run."""


@dataclass(frozen=True)
class StationDecision:
    station_code: str
    station_id: int
    is_public: bool
    publish_from: datetime | None
    decision_source: str


@dataclass(frozen=True)
class RoutingSnapshot:
    run_id: str
    mode: str
    public_count: int
    # Every non-public station, default-private ones included.
    private_count: int
    # Private only because no station or source policy made a decision.
    default_private_count: int
    reused: bool = False
    # Only set on a reused snapshot: catalog stations missing from it, and
    # snapshot stations no longer in the catalog. The run still routes by the
    # snapshot; a station missing from it is treated as private.
    stations_added_since: int = 0
    stations_removed_since: int = 0

    @property
    def has_drift(self) -> bool:
        return bool(self.stations_added_since or self.stations_removed_since)

    @property
    def station_count(self) -> int:
        return self.public_count + self.private_count

    def dbt_vars(self) -> dict[str, object]:
        return {ROUTING_RUN_ID_VAR: self.run_id}


def resolve_run_id(flow_run_id: str | None) -> str:
    candidate = (flow_run_id or "").strip()
    if candidate in _NON_UNIQUE_RUN_IDS:
        return f"local-{uuid.uuid4()}"
    return candidate


def validate_routing_mode(mode: str) -> str:
    if mode not in ROUTING_MODES:
        raise ValueError(
            f"ROUTING_MODE must be one of {', '.join(ROUTING_MODES)}, got {mode!r}."
        )
    if mode not in SUPPORTED_ROUTING_MODES:
        raise ValueError(
            f"ROUTING_MODE={mode!r} is not supported yet: no model acts on the "
            "snapshot until DATA 06, so the run would record a reconciliation "
            "that never happened. Use 'report'."
        )
    return mode


def validate_decisions(
    rows: Iterable[Mapping[str, Any]], unknown_public_codes: Sequence[str]
) -> list[StationDecision]:
    """Turn effective_station_policy rows into decisions or raise.

    All problems are collected before raising, so one failed run tells the
    operator everything that needs fixing.
    """
    rows = list(rows)
    problems: list[str] = []

    if not rows:
        # The catalog sync runs right before the snapshot. An empty view means
        # it did not, and in enforce mode every station would vanish from gold.
        problems.append("effective_station_policy returned no stations")

    code_counts = Counter(row["station_code"] for row in rows)
    id_counts = Counter(row["station_id"] for row in rows)
    duplicated_codes = sum(1 for count in code_counts.values() if count > 1)
    duplicated_ids = sum(1 for count in id_counts.values() if count > 1)
    if duplicated_codes:
        problems.append(
            f"{duplicated_codes} station_code value(s) appear more than once"
        )
    if duplicated_ids:
        problems.append(f"{duplicated_ids} station_id value(s) appear more than once")

    missing_identity = sum(
        1
        for row in rows
        if not (row["station_code"] or "").strip() or row["station_id"] is None
    )
    if missing_identity:
        problems.append(f"{missing_identity} station(s) without station_code or id")

    public_without_date = Counter(
        row["decision_source"]
        for row in rows
        if row["is_public"] and row["publish_from"] is None
    )
    for source, count in sorted(public_without_date.items(), key=str):
        problems.append(
            f"{count} public station(s) without publish_from (decision_source={source})"
        )

    unknown_sources = sum(
        1 for row in rows if row["decision_source"] not in DECISION_SOURCES
    )
    if unknown_sources:
        problems.append(f"{unknown_sources} station(s) with an unknown decision_source")

    public_by_default = sum(
        1 for row in rows if row["decision_source"] == "default" and row["is_public"]
    )
    if public_by_default:
        problems.append(
            f"{public_by_default} station(s) public by default; "
            "the default must be private"
        )

    null_public_flag = sum(1 for row in rows if row["is_public"] is None)
    if null_public_flag:
        problems.append(f"{null_public_flag} station(s) with a null is_public")

    if unknown_public_codes:
        shown = ", ".join(unknown_public_codes[:_MAX_REPORTED_CODES])
        more = len(unknown_public_codes) - _MAX_REPORTED_CODES
        suffix = f" and {more} more" if more > 0 else ""
        problems.append(
            "public station policies for codes missing from station_catalog: "
            f"{shown}{suffix}"
        )

    if problems:
        raise RoutingSnapshotError(
            "Station routing snapshot rejected; the project's models were not run: "
            + "; ".join(problems)
        )

    return [
        StationDecision(
            station_code=row["station_code"],
            station_id=int(row["station_id"]),
            is_public=bool(row["is_public"]),
            publish_from=row["publish_from"],
            decision_source=row["decision_source"],
        )
        for row in rows
    ]


def count_decisions(decisions: Iterable[StationDecision]) -> tuple[int, int, int]:
    public = private = default_private = 0
    for decision in decisions:
        if decision.is_public:
            public += 1
            continue
        private += 1
        if decision.decision_source == "default":
            default_private += 1
    return public, private, default_private


def _reused_snapshot(connection, run_id: str, existing) -> RoutingSnapshot:
    drift = (
        connection.execute(_REUSED_SNAPSHOT_DRIFT_SQL, {"run_id": run_id})
        .mappings()
        .first()
    ) or {}
    return RoutingSnapshot(
        run_id=run_id,
        mode=existing["mode"],
        public_count=existing["public_count"],
        private_count=existing["private_count"],
        default_private_count=existing["default_private_count"],
        reused=True,
        stations_added_since=int(drift.get("stations_added") or 0),
        stations_removed_since=int(drift.get("stations_removed") or 0),
    )


def take_routing_snapshot(engine: Engine, *, run_id: str, mode: str) -> RoutingSnapshot:
    """Read, validate and persist the snapshot in a single transaction.

    REPEATABLE READ makes the view read and the unknown-code check see the same
    state, so the snapshot is internally consistent even while Admin writes.
    A run that already has a snapshot (Prefect retry of the same flow run)
    reuses it: the snapshot is immutable and the retry must route the same way.
    It was validated when it was taken; the reuse only reports how far the
    catalog has moved since, so the operator can tell.

    Database errors are re-raised outside the ``except`` block, so neither
    ``__cause__`` nor ``__context__`` keeps the SQLAlchemy error and its bound
    parameters.
    """
    validate_routing_mode(mode)
    database_error: str | None = None
    try:
        with engine.connect() as connection:
            connection = connection.execution_options(isolation_level="REPEATABLE READ")
            with connection.begin():
                existing = (
                    connection.execute(_EXISTING_RUN_SQL, {"run_id": run_id})
                    .mappings()
                    .first()
                )
                if existing is not None:
                    return _reused_snapshot(connection, run_id, existing)

                rows = connection.execute(_EFFECTIVE_POLICY_SQL).mappings().all()
                unknown_public_codes = list(
                    connection.execute(_UNKNOWN_PUBLIC_CODES_SQL).scalars()
                )
                decisions = validate_decisions(rows, unknown_public_codes)
                public, private, default_private = count_decisions(decisions)

                connection.execute(
                    _INSERT_RUN_SQL,
                    {
                        "run_id": run_id,
                        "mode": mode,
                        "public_count": public,
                        "private_count": private,
                        "default_private_count": default_private,
                    },
                )
                connection.execute(
                    _INSERT_STATION_SQL,
                    [
                        {
                            "run_id": run_id,
                            "station_code": decision.station_code,
                            "station_id": decision.station_id,
                            "is_public": decision.is_public,
                            "publish_from": decision.publish_from,
                            "decision_source": decision.decision_source,
                        }
                        for decision in decisions
                    ],
                )
    except DATABASE_ERRORS as exc:
        # Class, SQLSTATE, constraint and relation only: str(exc) carries the
        # bound station codes and the driver's message can quote one.
        database_error = describe_database_error(exc)

    if database_error is not None:
        # Raised here, outside the except block: the traceback must not chain
        # to the original error, which prints the bound station codes.
        raise RoutingSnapshotError(
            "Unable to read or write respira_control for the station routing "
            f"snapshot; the project's models were not run: {database_error}"
        )

    return RoutingSnapshot(
        run_id=run_id,
        mode=mode,
        public_count=public,
        private_count=private,
        default_private_count=default_private,
    )


def _snapshot_markdown(snapshot: RoutingSnapshot) -> str:
    origin = "reused from an earlier attempt" if snapshot.reused else "created"
    drift: list[str] = []
    if snapshot.has_drift:
        drift = [
            "",
            f"Since the snapshot was taken, {snapshot.stations_added_since} "
            f"station(s) joined the catalog and {snapshot.stations_removed_since} "
            "left it. This run still routes by the snapshot; stations missing "
            "from it are private.",
        ]
    return "\n".join(
        [
            "# Station routing snapshot",
            "",
            f"Run `{snapshot.run_id}`, mode `{snapshot.mode}`, {origin}.",
            "",
            "| stations | public | private | default-private |",
            "|---|---|---|---|",
            f"| {snapshot.station_count} | {snapshot.public_count} "
            f"| {snapshot.private_count} | {snapshot.default_private_count} |",
            "",
            "Private includes default-private (no station or source policy).",
            *drift,
        ]
    )


def _publish_artifact(snapshot: RoutingSnapshot, logger) -> None:
    try:
        from prefect.artifacts import create_markdown_artifact
    except Exception:  # noqa: BLE001
        return
    try:
        create_markdown_artifact(
            key=ARTIFACT_KEY,
            markdown=_snapshot_markdown(snapshot),
            description="Station publication counts frozen for this run.",
        )
    except Exception as exc:  # noqa: BLE001
        # The snapshot is already committed; a reporting hiccup must not stop
        # the run.
        logger.warning("Unable to publish the routing snapshot artifact: %s", exc)


@task(
    name="snapshot_station_routing",
    **({"cache_policy": NO_CACHE} if NO_CACHE is not None else {}),
)
def snapshot_station_routing(
    engine: Engine, *, flow_run_id: str | None, mode: str
) -> RoutingSnapshot:
    logger = get_run_logger()
    snapshot = take_routing_snapshot(
        engine, run_id=resolve_run_id(flow_run_id), mode=mode
    )
    logger.info(
        "Station routing snapshot %s run_id=%s mode=%s stations=%d public=%d "
        "private=%d default_private=%d",
        "reused" if snapshot.reused else "created",
        snapshot.run_id,
        snapshot.mode,
        snapshot.station_count,
        snapshot.public_count,
        snapshot.private_count,
        snapshot.default_private_count,
    )
    if snapshot.has_drift:
        logger.warning(
            "Reused routing snapshot run_id=%s is behind the catalog: "
            "stations_added=%d stations_removed=%d. This run routes by the "
            "snapshot; stations missing from it are private until the next run.",
            snapshot.run_id,
            snapshot.stations_added_since,
            snapshot.stations_removed_since,
        )
    _publish_artifact(snapshot, logger)
    return snapshot
