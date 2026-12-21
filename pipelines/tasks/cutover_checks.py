"""Read-only gates for the routing cutover (DATA 09).

Two checks the rollout runbook (docs/routing-cutover-runbook.md) runs before
``ROUTING_MODE=enforce`` and again after the first reconciliation:

* ``compare_routing_with_gold`` compares the latest routing snapshot with what
  respira_gold holds today, using the rule DATA 06 publishes by: a station is
  published when its snapshot decision is public and its ``publish_from`` is
  not later than the moment the snapshot was taken, and only its readings from
  ``publish_from`` on. It lists the stations gold would lose, the published
  stations gold does not have, and the gold readings dated before their
  station's ``publish_from``. Losing a station or readings is blocking.
* ``check_private_readiness`` verifies that respira_private has every station
  gold has, under the same id and code, with at least the same recent
  readings, and that the private backend role can read it. Once gold drops a
  station, institutions read it from respira_private only; if private lags,
  they lose access.

Neither writes anything. Both report counts plus station ids, and station
codes only when asked (``include_codes``), never measurements or coordinates.
A station is only ever named when gold holds rows for it or a policy decided
it public: a private station absent from gold appears in counts only. Codes
are still left out by default, because after a privatisation and before its
reconciliation gold does hold a private station: the Prefect flow logs ids
only (like DATA 06's dbt tests), and the CLI, whose output stays in the
operator's terminal, prints codes as well.

Schema names come from ProjectConfig and are validated, because they are
interpolated into SQL.
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime

from sqlalchemy import text
from sqlalchemy.engine import Connection

from pipelines.tasks.db_errors import sanitize_database_errors

ROUTING_RUN_TABLE = "respira_control.station_routing_run"
ROUTING_TABLE = "respira_control.station_routing"
REGISTRY_TABLE = "respira_control.station_id_registry"
EFFECTIVE_POLICY_VIEW = "respira_control.effective_station_policy"

STATIONS = "stations"
READINGS = "station_readings_gold"
# Gold relations keyed by station id, with the column that dates a row (None:
# not dated). The same set DATA 06's dbt tests check.
GOLD_STATION_RELATIONS: tuple[tuple[str, str | None], ...] = (
    (READINGS, "date_localtime"),
    ("station_inference_features", "date_utc"),
    ("inference_results", None),
)

HIDDEN_PRIVATE_BY_STATION = "private by station policy"
HIDDEN_PRIVATE_BY_SOURCE = "private by source policy"
HIDDEN_PRIVATE_BY_DEFAULT = "private by default (a source without policy)"
HIDDEN_SCHEDULED = "public but publish_from is after the snapshot"
HIDDEN_NOT_IN_SNAPSHOT = "id not in the snapshot"
HIDDEN_ID_MISMATCH = "snapshot has this id under another code"

_PRIVATE_REASONS = {
    "station": HIDDEN_PRIVATE_BY_STATION,
    "source": HIDDEN_PRIVATE_BY_SOURCE,
    "default": HIDDEN_PRIVATE_BY_DEFAULT,
}

DEFAULT_READINGS_WINDOW_HOURS = 72
_SCHEMA_NAME = re.compile(r"[a-z_][a-z0-9_]*")
_ROLE_NAME = re.compile(r"[a-z_][a-z0-9_]*")


class CutoverCheckError(RuntimeError):
    """The check could not run, or its inputs are not trustworthy.

    Distinct from a check that ran and found blocking differences: those are
    reported in the result, and the caller decides how to fail.
    """


_database_errors = sanitize_database_errors(
    CutoverCheckError, "Cutover check failed in the database"
)


def _schema(name: str) -> str:
    if not _SCHEMA_NAME.fullmatch(name):
        raise ValueError(f"Unsafe schema name: {name!r}")
    return name


def _relation_exists(connection: Connection, relation: str) -> bool:
    return (
        connection.execute(
            text("select to_regclass(:relation) is not null"), {"relation": relation}
        ).scalar_one()
        is True
    )


def _label(code: str | None, station_id: int, include_codes: bool) -> str:
    if code and include_codes:
        return f"{code} (id {station_id})"
    return f"id {station_id}"


# --------------------------------------------------------------------------
# Routing snapshot vs gold
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class SnapshotInfo:
    run_id: str
    mode: str
    created_at: datetime
    public_count: int
    private_count: int
    default_private_count: int
    applied_at: datetime | None


@dataclass(frozen=True)
class HiddenStation:
    station_id: int
    station_code: str | None
    reason: str
    accepted: bool


@dataclass(frozen=True)
class EarlyReadings:
    station_id: int
    station_code: str
    publish_from: datetime
    # relation -> rows dated before publish_from
    rows: Mapping[str, int]
    accepted: bool


@dataclass(frozen=True)
class RoutingGoldComparison:
    snapshot: SnapshotInfo
    gold_stations: int
    published_stations: int
    # Relations that were present and checked.
    relations_checked: tuple[str, ...]
    hidden: tuple[HiddenStation, ...]
    published_missing_from_gold: tuple[tuple[str, int], ...]
    early_readings: tuple[EarlyReadings, ...]
    unused_accepted: tuple[str, ...] = ()

    @property
    def blocking_hidden(self) -> tuple[HiddenStation, ...]:
        return tuple(h for h in self.hidden if not h.accepted)

    @property
    def blocking_early_readings(self) -> tuple[EarlyReadings, ...]:
        return tuple(e for e in self.early_readings if not e.accepted)

    @property
    def is_blocking(self) -> bool:
        """True when enforcing this snapshot would remove data from gold
        that nobody accepted removing."""
        return bool(self.blocking_hidden or self.blocking_early_readings)

    def report_lines(self, *, include_codes: bool = False) -> list[str]:
        s = self.snapshot
        lines = [
            f"routing snapshot: run_id={s.run_id} mode={s.mode} "
            f"created_at={s.created_at.isoformat()} applied_at="
            f"{s.applied_at.isoformat() if s.applied_at else '-'}",
            f"  snapshot counts: public={s.public_count} private={s.private_count} "
            f"default_private={s.default_private_count}",
            f"gold relations checked: {', '.join(self.relations_checked)}",
            f"gold stations: {self.gold_stations}; published by the snapshot: "
            f"{self.published_stations}",
            f"[1] stations in gold that would stop being public: {len(self.hidden)} "
            f"({len(self.blocking_hidden)} blocking)",
        ]
        for hidden in self.hidden:
            flag = "accepted" if hidden.accepted else "BLOCKING"
            lines.append(
                f"    {flag}: {_label(hidden.station_code, hidden.station_id, include_codes)}: "
                f"{hidden.reason}"
            )
        lines.append(
            "[2] published stations missing from gold stations: "
            f"{len(self.published_missing_from_gold)} (not blocking)"
        )
        for code, station_id in self.published_missing_from_gold:
            lines.append(f"    {_label(code, station_id, include_codes)}")
        lines.append(
            "[3] published stations with gold rows before publish_from: "
            f"{len(self.early_readings)} ({len(self.blocking_early_readings)} blocking)"
        )
        for early in self.early_readings:
            flag = "accepted" if early.accepted else "BLOCKING"
            rows = ", ".join(f"{rel}={count}" for rel, count in early.rows.items())
            lines.append(
                f"    {flag}: {_label(early.station_code, early.station_id, include_codes)} "
                f"publish_from={early.publish_from.isoformat()}: {rows}"
            )
        if self.unused_accepted and include_codes:
            lines.append(
                "accepted codes with nothing to accept (check for typos): "
                + ", ".join(self.unused_accepted)
            )
        lines.append(
            "result: BLOCKING, enforce would remove data nobody accepted removing"
            if self.is_blocking
            else "result: OK, enforce removes nothing that was not accepted"
        )
        return lines


_LATEST_RUN = text(
    f"""
    select run_id, mode, created_at, public_count, private_count,
           default_private_count, applied_at
    from {ROUTING_RUN_TABLE}
    order by created_at desc, run_id desc
    limit 1
    """
)
_RUN_BY_ID = text(
    f"""
    select run_id, mode, created_at, public_count, private_count,
           default_private_count, applied_at
    from {ROUTING_RUN_TABLE}
    where run_id = :run_id
    """
)

# Every difference between the snapshot and what effective_station_policy
# decides right now: a policy or catalog change made after the snapshot. Counts
# only, since a differing station may be private.
_SNAPSHOT_DRIFT = text(
    f"""
    select count(*)
    from {EFFECTIVE_POLICY_VIEW} as live
    full join (
        select * from {ROUTING_TABLE} where run_id = :run_id
    ) as snap
        on snap.station_code = live.station_code
    where live.station_code is null
       or snap.station_code is null
       or snap.station_id is distinct from live.station_id
       or snap.is_public is distinct from live.is_public
       or snap.publish_from is distinct from live.publish_from
    """
)

_SNAPSHOT_ROWS = text(
    f"""
    select station_code, station_id, is_public, publish_from, decision_source
    from {ROUTING_TABLE}
    where run_id = :run_id
    """
)

_REGISTRY_CODES_BY_ID = text(
    f"""
    select station_id, station_code
    from {REGISTRY_TABLE}
    where station_id = any(cast(:ids as bigint[]))
    """
)


def _snapshot_info(row: Mapping) -> SnapshotInfo:
    return SnapshotInfo(
        run_id=row["run_id"],
        mode=row["mode"],
        created_at=row["created_at"],
        public_count=int(row["public_count"]),
        private_count=int(row["private_count"]),
        default_private_count=int(row["default_private_count"]),
        applied_at=row["applied_at"],
    )


def _gold_station_ids(
    connection: Connection, gold: str
) -> tuple[dict[int, str | None], list[str], int]:
    """Every station id gold holds rows for, with its code when known.

    Returns (id -> code from gold stations or None, relations checked,
    number of rows in gold stations).
    """
    stations_relation = f"{gold}.{STATIONS}"
    if not _relation_exists(connection, stations_relation):
        raise CutoverCheckError(f"{stations_relation} does not exist.")
    ids: dict[int, str | None] = {}
    station_rows = connection.execute(
        text(f"select id, station_code from {stations_relation}")
    ).all()
    for station_id, code in station_rows:
        ids[int(station_id)] = code
    checked = [stations_relation]
    for relation, _ in GOLD_STATION_RELATIONS:
        qualified = f"{gold}.{relation}"
        if not _relation_exists(connection, qualified):
            continue
        checked.append(qualified)
        for (station_id,) in connection.execute(
            text(f"select distinct station_id from {qualified}")
        ):
            if station_id is not None:
                ids.setdefault(int(station_id), None)
    return ids, checked, len(station_rows)


def _early_rows(
    connection: Connection,
    gold: str,
    relations: Iterable[str],
    published: Mapping[int, tuple[str, datetime]],
) -> dict[int, dict[str, int]]:
    """Rows dated before publish_from per published station id."""
    if not published:
        return {}
    ids = list(published)
    publish_from = [published[i][1] for i in ids]
    found: dict[int, dict[str, int]] = defaultdict(dict)
    for relation, date_column in GOLD_STATION_RELATIONS:
        qualified = f"{gold}.{relation}"
        if date_column is None or qualified not in relations:
            continue
        rows = connection.execute(
            text(
                f"""
                select r.station_id, count(*) as early
                from {qualified} as r
                join unnest(
                    cast(:ids as bigint[]), cast(:publish_from as timestamptz[])
                ) as p(station_id, publish_from)
                    on p.station_id = r.station_id
                where r.{date_column} < p.publish_from
                group by r.station_id
                """
            ),
            {"ids": ids, "publish_from": publish_from},
        )
        for station_id, count in rows:
            found[int(station_id)][relation] = int(count)
    return found


@_database_errors
def compare_routing_with_gold(
    connection: Connection,
    *,
    gold_schema: str,
    run_id: str | None = None,
    accepted_codes: Iterable[str] = (),
    allow_drift: bool = False,
) -> RoutingGoldComparison:
    """Compare a routing snapshot (default: the latest) with respira_gold.

    ``accepted_codes`` lists station codes the operator expects to leave gold
    or lose early rows (a station deliberately private at cutover); they are
    reported but do not block.

    Raises CutoverCheckError when there is no snapshot, or when the snapshot
    no longer matches effective_station_policy (a policy or catalog change
    since it was taken) unless ``allow_drift``: the comparison would describe
    a decision the next run will not take.
    """
    gold = _schema(gold_schema)
    accepted = {code.strip() for code in accepted_codes if code and code.strip()}

    row = (
        (
            connection.execute(_RUN_BY_ID, {"run_id": run_id})
            if run_id
            else connection.execute(_LATEST_RUN)
        )
        .mappings()
        .first()
    )
    if row is None:
        raise CutoverCheckError(
            f"Routing snapshot {run_id} not found."
            if run_id
            else "No routing snapshot yet: run project-pipeline-respira_gold first."
        )
    snapshot = _snapshot_info(row)

    drift = connection.execute(
        _SNAPSHOT_DRIFT, {"run_id": snapshot.run_id}
    ).scalar_one()
    if drift and not allow_drift:
        raise CutoverCheckError(
            f"Routing snapshot {snapshot.run_id} differs from the current "
            f"effective policy for {drift} station(s): a policy or the catalog "
            "changed after it was taken. Run project-pipeline-respira_gold "
            "(report mode) for a fresh snapshot and rerun this check."
        )

    decisions = {
        int(r["station_id"]): r
        for r in connection.execute(
            _SNAPSHOT_ROWS, {"run_id": snapshot.run_id}
        ).mappings()
    }
    gold_ids, relations_checked, gold_station_rows = _gold_station_ids(connection, gold)

    # Ids gold only holds in its readings tables: name them from the registry.
    unnamed = [station_id for station_id, code in gold_ids.items() if code is None]
    if unnamed:
        for station_id, code in connection.execute(
            _REGISTRY_CODES_BY_ID, {"ids": unnamed}
        ):
            gold_ids[int(station_id)] = code

    published: dict[int, tuple[str, datetime]] = {
        station_id: (decision["station_code"], decision["publish_from"])
        for station_id, decision in decisions.items()
        if decision["is_public"]
        and decision["publish_from"] is not None
        and decision["publish_from"] <= snapshot.created_at
    }

    hidden: list[HiddenStation] = []
    for station_id, gold_code in sorted(gold_ids.items()):
        decision = decisions.get(station_id)
        if decision is None:
            reason = HIDDEN_NOT_IN_SNAPSHOT
        elif gold_code is not None and decision["station_code"] != gold_code:
            reason = HIDDEN_ID_MISMATCH
        elif not decision["is_public"]:
            reason = _PRIVATE_REASONS.get(
                decision["decision_source"], HIDDEN_PRIVATE_BY_DEFAULT
            )
        elif station_id not in published:
            reason = HIDDEN_SCHEDULED
        else:
            continue
        hidden.append(
            HiddenStation(
                station_id=station_id,
                station_code=gold_code,
                reason=reason,
                accepted=gold_code in accepted,
            )
        )

    gold_station_ids_in_table = {
        int(station_id)
        for (station_id,) in connection.execute(
            text(f"select id from {gold}.{STATIONS}")
        )
    }
    missing = tuple(
        sorted(
            (code, station_id)
            for station_id, (code, _) in published.items()
            if station_id not in gold_station_ids_in_table
        )
    )

    early = _early_rows(connection, gold, relations_checked, published)
    early_readings = tuple(
        EarlyReadings(
            station_id=station_id,
            station_code=published[station_id][0],
            publish_from=published[station_id][1],
            rows=dict(sorted(early[station_id].items())),
            accepted=published[station_id][0] in accepted,
        )
        for station_id in sorted(early)
    )

    used = {h.station_code for h in hidden} | {e.station_code for e in early_readings}
    return RoutingGoldComparison(
        snapshot=snapshot,
        gold_stations=gold_station_rows,
        published_stations=len(published),
        relations_checked=tuple(relations_checked),
        hidden=tuple(hidden),
        published_missing_from_gold=missing,
        early_readings=early_readings,
        unused_accepted=tuple(sorted(accepted - used)),
    )


# --------------------------------------------------------------------------
# respira_private readiness
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class LaggingStation:
    station_id: int
    station_code: str
    gold_rows: int
    private_rows: int
    gold_latest: datetime | None
    private_latest: datetime | None


@dataclass(frozen=True)
class PrivateReadiness:
    private_role: str
    role_problems: tuple[str, ...]
    gold_stations: int
    private_stations: int
    missing_from_private: tuple[tuple[str, int], ...]
    # (code, gold id) of stations private holds under another id.
    id_mismatches: tuple[tuple[str, int], ...]
    window_start: datetime | None
    window_hours: int
    lagging: tuple[LaggingStation, ...]
    problems: tuple[str, ...] = field(default=())

    @property
    def is_ready(self) -> bool:
        return not (
            self.role_problems
            or self.missing_from_private
            or self.id_mismatches
            or self.lagging
            or self.problems
        )

    def report_lines(self, *, include_codes: bool = False) -> list[str]:
        window = (
            f"since {self.window_start.isoformat()} ({self.window_hours} h before "
            "the latest gold reading)"
            if self.window_start
            else "no gold readings to compare"
        )
        lines = [
            f"private role {self.private_role}: "
            + ("OK" if not self.role_problems else "; ".join(self.role_problems)),
            f"gold stations: {self.gold_stations}; private stations: "
            f"{self.private_stations}",
            f"[1] gold stations missing from respira_private: "
            f"{len(self.missing_from_private)}",
        ]
        lines += [
            f"    {_label(c, i, include_codes)}" for c, i in self.missing_from_private
        ]
        lines.append(
            f"[2] stations whose id differs between gold and private: "
            f"{len(self.id_mismatches)}"
        )
        lines += [
            f"    {_label(c, i, include_codes)} in gold" for c, i in self.id_mismatches
        ]
        lines.append(
            f"[3] stations with fewer or older private readings, {window}: "
            f"{len(self.lagging)}"
        )
        for lag in self.lagging:
            lines.append(
                f"    {_label(lag.station_code, lag.station_id, include_codes)}: rows gold="
                f"{lag.gold_rows} private={lag.private_rows}; latest gold="
                f"{lag.gold_latest.isoformat() if lag.gold_latest else '-'} private="
                f"{lag.private_latest.isoformat() if lag.private_latest else '-'}"
            )
        lines += [f"PROBLEM: {problem}" for problem in self.problems]
        lines.append(
            "result: READY, respira_private covers every gold station"
            if self.is_ready
            else "result: NOT READY, an institution could lose access when gold "
            "drops a station"
        )
        return lines


_ROLE_PRIVILEGES = text(
    """
    select
        exists (select 1 from pg_roles where rolname = :role) as role_exists,
        case when exists (select 1 from pg_roles where rolname = :role)
             then has_schema_privilege(:role, :schema, 'USAGE') end as schema_usage
    """
)


def _role_problems(
    connection: Connection, role: str, private: str, relations: Iterable[str]
) -> list[str]:
    if not _ROLE_NAME.fullmatch(role):
        return [f"unsafe role name {role!r}"]
    row = (
        connection.execute(_ROLE_PRIVILEGES, {"role": role, "schema": private})
        .mappings()
        .one()
    )
    if not row["role_exists"]:
        return [
            "role does not exist (create it in respira-iac, then rerun "
            "warehouse-bootstrap)"
        ]
    problems = []
    if not row["schema_usage"]:
        problems.append(f"no USAGE on schema {private} (rerun warehouse-bootstrap)")
    for relation in relations:
        allowed = connection.execute(
            text("select has_table_privilege(:role, :relation, 'SELECT')"),
            {"role": role, "relation": relation},
        ).scalar_one()
        if not allowed:
            problems.append(f"no SELECT on {relation} (rerun warehouse-bootstrap)")
    return problems


def _recent_readings(
    connection: Connection, relation: str, since: datetime
) -> dict[int, Mapping]:
    """Row count and latest reading per station id since ``since``."""
    rows = connection.execute(
        text(
            f"""
            select station_id, count(*) as n, max(date_localtime) as latest
            from {relation}
            where date_localtime >= :since
            group by station_id
            """
        ),
        {"since": since},
    ).mappings()
    return {int(row["station_id"]): row for row in rows}


@_database_errors
def check_private_readiness(
    connection: Connection,
    *,
    gold_schema: str,
    private_schema: str,
    private_role: str,
    window_hours: int = DEFAULT_READINGS_WINDOW_HOURS,
) -> PrivateReadiness:
    """Does respira_private cover every station gold serves today?

    For every station in gold ``stations``: the same code under the same id in
    private ``stations``, and, in the ``window_hours`` before the latest gold
    reading, at least as many private readings as gold readings and a private
    latest reading no older than gold's. Private does not filter stations on
    hold, so it may have more; never fewer.
    """
    if window_hours <= 0:
        raise ValueError("window_hours must be positive")
    gold = _schema(gold_schema)
    private = _schema(private_schema)
    problems: list[str] = []

    required = {
        f"{gold}.{STATIONS}",
        f"{gold}.{READINGS}",
        f"{private}.{STATIONS}",
        f"{private}.{READINGS}",
    }
    missing_relations = sorted(
        r for r in required if not _relation_exists(connection, r)
    )
    role_problems = _role_problems(
        connection,
        private_role,
        private,
        [
            r
            for r in (f"{private}.{STATIONS}", f"{private}.{READINGS}")
            if r not in missing_relations
        ],
    )
    if missing_relations:
        problems.append("missing relation(s): " + ", ".join(missing_relations))
        return PrivateReadiness(
            private_role=private_role,
            role_problems=tuple(role_problems),
            gold_stations=0,
            private_stations=0,
            missing_from_private=(),
            id_mismatches=(),
            window_start=None,
            window_hours=window_hours,
            lagging=(),
            problems=tuple(problems),
        )

    gold_stations = {
        code: int(station_id)
        for station_id, code in connection.execute(
            text(f"select id, station_code from {gold}.{STATIONS}")
        )
    }
    private_stations = {
        code: int(station_id)
        for station_id, code in connection.execute(
            text(f"select id, station_code from {private}.{STATIONS}")
        )
    }
    missing = tuple(
        sorted(
            (code, station_id)
            for code, station_id in gold_stations.items()
            if code not in private_stations
        )
    )
    mismatches = tuple(
        sorted(
            (code, station_id)
            for code, station_id in gold_stations.items()
            if code in private_stations and private_stations[code] != station_id
        )
    )

    window_start = connection.execute(
        text(
            f"select max(date_localtime) - make_interval(hours => :hours) "
            f"from {gold}.{READINGS}"
        ),
        {"hours": window_hours},
    ).scalar_one()

    lagging: list[LaggingStation] = []
    if window_start is not None:
        gold_rows = _recent_readings(connection, f"{gold}.{READINGS}", window_start)
        private_rows = _recent_readings(
            connection, f"{private}.{READINGS}", window_start
        )
        code_by_id = {station_id: code for code, station_id in gold_stations.items()}
        for station_id, g in sorted(gold_rows.items()):
            if station_id not in code_by_id:
                # A gold reading without a gold station: the comparison
                # report covers it; here only served stations matter.
                continue
            code = code_by_id[station_id]
            private_id = private_stations.get(code)
            p = private_rows.get(private_id) if private_id is not None else None
            p_rows = int(p["n"]) if p else 0
            p_latest = p["latest"] if p else None
            if p_rows < int(g["n"]) or p_latest is None or p_latest < g["latest"]:
                lagging.append(
                    LaggingStation(
                        station_id=station_id,
                        station_code=code,
                        gold_rows=int(g["n"]),
                        private_rows=p_rows,
                        gold_latest=g["latest"],
                        private_latest=p_latest,
                    )
                )

    return PrivateReadiness(
        private_role=private_role,
        role_problems=tuple(role_problems),
        gold_stations=len(gold_stations),
        private_stations=len(private_stations),
        missing_from_private=missing,
        id_mismatches=mismatches,
        window_start=window_start,
        window_hours=window_hours,
        lagging=tuple(lagging),
        problems=tuple(problems),
    )
