"""Stable station ids and the station catalog in respira_control (DATA 02/03).

Three writers of the pipeline-owned respira_control tables live here:

* ``sync_station_id_registry`` gives every canonical air-quality station a
  permanent ``station_id`` before the project's dbt run, and marks stations that
  left the inventory as retired. Ids are never deleted nor reused, so adding or
  retiring a station cannot renumber any other one -- which the row_number() it
  replaces did.
* ``sync_station_catalog`` copies the ``int_station_catalog`` view into
  ``respira_control.station_catalog``, the inventory that
  ``effective_station_policy`` resolves publication against.
* ``load_station_registry_from_gold`` is the one-off cutover load: it seeds the
  registry with the ids ``respira_gold.stations`` exposes today, read from the
  database so no code or id ever lands in Git.

All three read dbt relations by ``<schema_name>.<model>``. The schema comes from
ProjectConfig and is validated, because it is interpolated into SQL.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

REGISTRY_TABLE = "respira_control.station_id_registry"
CATALOG_TABLE = "respira_control.station_catalog"
STATION_ID_SEQUENCE = "respira_control.station_id_seq"

INVENTORY_MODEL = "int_air_quality_stations"
CATALOG_MODEL = "int_station_catalog"
GOLD_STATIONS_MODEL = "stations"

_SCHEMA_NAME = re.compile(r"[a-z_][a-z0-9_]*")

# SHARE ROW EXCLUSIVE conflicts with itself and with every writer, but not with
# plain SELECTs: two pipeline runs (or a run and the initial load) take turns,
# while the backend keeps reading the registry. The constraints alone already
# guarantee one id per code and one code per id; the lock additionally keeps
# concurrent runs from racing each other's retire/reactivate updates.
_LOCK_REGISTRY = f"lock table {REGISTRY_TABLE} in share row exclusive mode"
# EXCLUSIVE still allows SELECT, so the webapp and effective_station_policy keep
# answering from the previous catalog while it is being replaced.
_LOCK_CATALOG = f"lock table {CATALOG_TABLE} in exclusive mode"


def _relation(schema_name: str, model: str) -> str:
    if not _SCHEMA_NAME.fullmatch(schema_name):
        raise ValueError(f"Unsafe schema name: {schema_name!r}")
    return f"{schema_name}.{model}"


# --------------------------------------------------------------------------
# Registry sync (every project run)
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class RegistrySyncResult:
    inventory_count: int
    assigned: tuple[str, ...] = ()
    retired: tuple[str, ...] = ()
    reactivated: tuple[str, ...] = ()


def assign_station_ids(connection: Connection, codes: Iterable[str]) -> dict[str, int]:
    """Give each code a registry id if it has none, and return code -> id.

    ``on conflict do nothing`` plus the read-back is what makes concurrent
    callers agree: if another transaction is inserting the same code, this
    insert waits for it and then skips the row, and both read the one id that
    was committed. The not-exists filter only avoids drawing a sequence value
    for codes that are obviously registered already -- with ``on conflict``
    alone, every run would burn one value per station and new ids would jump
    by the size of the inventory each hour.
    """
    code_list = sorted(set(codes))
    if not code_list:
        return {}

    connection.execute(
        text(
            f"""
            insert into {REGISTRY_TABLE} (station_code)
            select incoming.station_code
            from unnest(cast(:codes as text[])) as incoming(station_code)
            where not exists (
                select 1
                from {REGISTRY_TABLE} as registry
                where registry.station_code = incoming.station_code
            )
            order by incoming.station_code
            on conflict (station_code) do nothing
            """
        ),
        {"codes": code_list},
    )
    rows = connection.execute(
        text(
            f"""
            select station_code, station_id
            from {REGISTRY_TABLE}
            where station_code = any(cast(:codes as text[]))
            """
        ),
        {"codes": code_list},
    ).all()
    return {str(code): int(station_id) for code, station_id in rows}


def _registry_is_empty(connection: Connection) -> bool:
    return not connection.execute(
        text(f"select exists (select 1 from {REGISTRY_TABLE})")
    ).scalar_one()


def _relation_has_rows(connection: Connection, relation: str) -> bool:
    exists = connection.execute(
        text("select to_regclass(:relation) is not null"), {"relation": relation}
    ).scalar_one()
    if not exists:
        return False
    return bool(
        connection.execute(text(f"select exists (select 1 from {relation})")).scalar()
    )


def sync_station_id_registry_on_connection(
    connection: Connection, *, schema_name: str
) -> RegistrySyncResult:
    """Register new inventory codes and retire the ones that left it.

    Runs inside the caller's transaction. Raises instead of writing when the
    inventory is empty -- an upstream glitch must not retire every station --
    or when the registry is still empty while gold already exposes stations,
    which means the initial load has not run: assigning fresh ids from the
    sequence then would renumber every station the API has published.
    """
    inventory_relation = _relation(schema_name, INVENTORY_MODEL)
    connection.execute(text(_LOCK_REGISTRY))

    codes = sorted(
        {
            str(code)
            for code in connection.execute(
                text(
                    f"select distinct code from {inventory_relation} "
                    "where code is not null"
                )
            ).scalars()
        }
    )
    if not codes:
        raise RuntimeError(
            f"{inventory_relation} returned no stations; refusing to retire the "
            "whole station_id_registry."
        )

    gold_stations = _relation(schema_name, GOLD_STATIONS_MODEL)
    if _registry_is_empty(connection) and _relation_has_rows(connection, gold_stations):
        raise RuntimeError(
            f"{REGISTRY_TABLE} is empty but {gold_stations} already exposes "
            "station ids. Run the station_registry_initial_load flow first so "
            "existing ids are kept."
        )

    before = set(
        connection.execute(
            text(
                f"select station_code from {REGISTRY_TABLE} "
                "where station_code = any(cast(:codes as text[]))"
            ),
            {"codes": codes},
        ).scalars()
    )
    assign_station_ids(connection, codes)
    assigned = tuple(code for code in codes if code not in before)

    retired = connection.execute(
        text(
            f"""
            update {REGISTRY_TABLE}
            set retired_at = now()
            where retired_at is null
              and not (station_code = any(cast(:codes as text[])))
            returning station_code
            """
        ),
        {"codes": codes},
    ).scalars()
    retired_codes = tuple(sorted(str(code) for code in retired))

    # A station that comes back keeps the id it always had; it is simply no
    # longer retired.
    reactivated = connection.execute(
        text(
            f"""
            update {REGISTRY_TABLE}
            set retired_at = null
            where retired_at is not null
              and station_code = any(cast(:codes as text[]))
            returning station_code
            """
        ),
        {"codes": codes},
    ).scalars()
    reactivated_codes = tuple(sorted(str(code) for code in reactivated))

    return RegistrySyncResult(
        inventory_count=len(codes),
        assigned=assigned,
        retired=retired_codes,
        reactivated=reactivated_codes,
    )


def sync_station_id_registry(engine: Engine, *, schema_name: str) -> RegistrySyncResult:
    with engine.begin() as connection:
        return sync_station_id_registry_on_connection(
            connection, schema_name=schema_name
        )


# --------------------------------------------------------------------------
# Catalog sync (every project run, after the registry)
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class CatalogSyncResult:
    station_count: int
    removed: tuple[str, ...] = ()


def sync_station_catalog_on_connection(
    connection: Connection, *, schema_name: str
) -> CatalogSyncResult:
    """Replace respira_control.station_catalog with the int_station_catalog view.

    Upsert plus delete in the caller's transaction, so readers see either the
    old catalog or the new one, never a half-written one. The view is read
    once into a temp table: it is live over the canonical tables, and the
    delete and the upsert must work from the same snapshot.
    """
    catalog_relation = _relation(schema_name, CATALOG_MODEL)
    connection.execute(text(_LOCK_CATALOG))
    connection.execute(text("drop table if exists station_catalog_incoming"))
    connection.execute(
        text(
            f"""
            create temp table station_catalog_incoming on commit drop as
            select
                station_code::varchar(255) as station_code,
                station_id::bigint as station_id,
                name::text as name,
                source_codes::text[] as source_codes,
                region_code::text as region_code,
                is_active::boolean as is_active
            from {catalog_relation}
            """
        )
    )

    count = connection.execute(
        text("select count(*) from station_catalog_incoming")
    ).scalar_one()
    if not count:
        raise RuntimeError(
            f"{catalog_relation} returned no stations; refusing to empty "
            f"{CATALOG_TABLE}."
        )

    missing_ids = connection.execute(
        text(
            "select station_code from station_catalog_incoming "
            "where station_id is null order by station_code"
        )
    ).scalars()
    missing = [str(code) for code in missing_ids]
    if missing:
        raise RuntimeError(
            f"{len(missing)} catalog station(s) have no registry id "
            f"(sync_station_id_registry did not run?): {', '.join(missing)}"
        )

    removed = connection.execute(
        text(
            f"""
            delete from {CATALOG_TABLE} as catalog
            where not exists (
                select 1
                from station_catalog_incoming as incoming
                where incoming.station_code = catalog.station_code
            )
            returning catalog.station_code
            """
        )
    ).scalars()
    removed_codes = tuple(sorted(str(code) for code in removed))

    connection.execute(
        text(
            f"""
            insert into {CATALOG_TABLE} (
                station_code, station_id, name, source_codes, region_code,
                is_active, refreshed_at
            )
            select
                station_code, station_id, name, source_codes, region_code,
                is_active, now()
            from station_catalog_incoming
            on conflict (station_code) do update set
                station_id = excluded.station_id,
                name = excluded.name,
                source_codes = excluded.source_codes,
                region_code = excluded.region_code,
                is_active = excluded.is_active,
                refreshed_at = excluded.refreshed_at
            """
        )
    )

    return CatalogSyncResult(station_count=int(count), removed=removed_codes)


def sync_station_catalog(engine: Engine, *, schema_name: str) -> CatalogSyncResult:
    with engine.begin() as connection:
        return sync_station_catalog_on_connection(connection, schema_name=schema_name)


# --------------------------------------------------------------------------
# One-off initial load (cutover)
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class InitialLoadPlan:
    """What the initial load would do, and why it may refuse to."""

    to_insert: tuple[tuple[str, int], ...] = ()
    already_registered: tuple[str, ...] = ()
    # Registry rows absent from gold: retired stations, or stations the
    # pipeline registered after the load. Reported, never blocking.
    registry_only: tuple[str, ...] = ()
    ambiguities: tuple[str, ...] = field(default=())

    @property
    def blocked(self) -> bool:
        return bool(self.ambiguities)

    def report_lines(self) -> list[str]:
        lines = [
            f"to insert: {len(self.to_insert)}",
            f"already registered with the same id: {len(self.already_registered)}",
            f"in registry but not in gold stations: {len(self.registry_only)}",
            f"ambiguities: {len(self.ambiguities)}",
        ]
        lines += [
            f"  insert {code} -> {station_id}" for code, station_id in self.to_insert
        ]
        lines += [f"  registry only: {code}" for code in self.registry_only]
        lines += [f"  AMBIGUOUS: {message}" for message in self.ambiguities]
        return lines


class InitialLoadAmbiguityError(RuntimeError):
    def __init__(self, plan: InitialLoadPlan) -> None:
        self.plan = plan
        super().__init__(
            "Station registry initial load aborted: "
            f"{len(plan.ambiguities)} ambiguity(ies). " + "; ".join(plan.ambiguities)
        )


def plan_initial_load(
    current: Sequence[tuple[str | None, int | None]],
    registry: Sequence[tuple[str, int]],
) -> InitialLoadPlan:
    """Compare gold's code -> id pairs with the registry. Pure, no database.

    Anything that would make the cutover change an id the API has already
    published is an ambiguity, and any ambiguity blocks the whole load: a
    missing or repeated code or id in gold, or a pair that contradicts a row
    the registry already holds.
    """
    ambiguities: list[str] = []

    clean: list[tuple[str, int]] = []
    for code, station_id in current:
        if code is None or str(code).strip() == "":
            ambiguities.append(f"gold station id {station_id} has no station_code")
        elif station_id is None:
            ambiguities.append(f"gold station {code} has no id")
        else:
            clean.append((str(code), int(station_id)))

    code_counts = Counter(code for code, _ in clean)
    id_counts = Counter(station_id for _, station_id in clean)
    for code, count in sorted(code_counts.items()):
        if count > 1:
            ids = sorted(sid for c, sid in clean if c == code)
            ambiguities.append(f"station_code {code} appears {count} times (ids {ids})")
    for station_id, count in sorted(id_counts.items()):
        if count > 1:
            codes = sorted(c for c, sid in clean if sid == station_id)
            ambiguities.append(f"id {station_id} is used by {count} codes ({codes})")

    registry_by_code = {str(code): int(sid) for code, sid in registry}
    registry_by_id = {int(sid): str(code) for code, sid in registry}

    to_insert: list[tuple[str, int]] = []
    already: list[str] = []
    for code, station_id in sorted(set(clean)):
        registered_id = registry_by_code.get(code)
        registered_code = registry_by_id.get(station_id)
        if registered_id is not None and registered_id != station_id:
            ambiguities.append(
                f"station_code {code} has id {station_id} in gold but "
                f"{registered_id} in the registry"
            )
        elif registered_code is not None and registered_code != code:
            ambiguities.append(
                f"id {station_id} belongs to {code} in gold but to "
                f"{registered_code} in the registry"
            )
        elif registered_id == station_id:
            already.append(code)
        else:
            to_insert.append((code, station_id))

    gold_codes = {code for code, _ in clean}
    registry_only = sorted(code for code in registry_by_code if code not in gold_codes)

    return InitialLoadPlan(
        to_insert=tuple(to_insert),
        already_registered=tuple(already),
        registry_only=tuple(registry_only),
        ambiguities=tuple(ambiguities),
    )


def _advance_sequence_past_registry(connection: Connection) -> int | None:
    """Move station_id_seq past the largest registered id; never backwards."""
    max_id = connection.execute(
        text(f"select max(station_id) from {REGISTRY_TABLE}")
    ).scalar()
    if max_id is None:
        return None
    last_value, is_called = connection.execute(
        text(f"select last_value, is_called from {STATION_ID_SEQUENCE}")
    ).one()
    next_value = last_value + 1 if is_called else last_value
    if int(max_id) >= int(next_value):
        connection.execute(
            text("select setval(cast(:sequence as regclass), :value, true)"),
            {"sequence": STATION_ID_SEQUENCE, "value": int(max_id)},
        )
        return int(max_id) + 1
    return int(next_value)


@dataclass(frozen=True)
class InitialLoadResult:
    plan: InitialLoadPlan
    dry_run: bool
    next_station_id: int | None = None


def load_station_registry_from_gold(
    connection: Connection, *, schema_name: str, dry_run: bool
) -> InitialLoadResult:
    """Seed the registry with the ids gold ``stations`` exposes today.

    Runs in the caller's transaction. Raises InitialLoadAmbiguityError -- and
    writes nothing -- when the plan has any ambiguity. Rerunning it after a
    successful load is a no-op (every pair is already registered).
    """
    stations_relation = _relation(schema_name, GOLD_STATIONS_MODEL)
    connection.execute(text(_LOCK_REGISTRY))

    exists = connection.execute(
        text("select to_regclass(:relation) is not null"),
        {"relation": stations_relation},
    ).scalar_one()
    if not exists:
        raise RuntimeError(f"{stations_relation} does not exist; nothing to load.")

    current = [
        (code, station_id)
        for code, station_id in connection.execute(
            text(f"select station_code, id from {stations_relation}")
        ).all()
    ]
    registry = [
        (code, station_id)
        for code, station_id in connection.execute(
            text(f"select station_code, station_id from {REGISTRY_TABLE}")
        ).all()
    ]

    plan = plan_initial_load(current, registry)
    if plan.blocked:
        raise InitialLoadAmbiguityError(plan)
    if dry_run:
        return InitialLoadResult(plan=plan, dry_run=True)

    if plan.to_insert:
        # Explicit ids, no on conflict: under the registry lock nothing else
        # can be inserting, so any conflict is a real contradiction and must
        # abort the transaction rather than be skipped.
        connection.execute(
            text(
                f"""
                insert into {REGISTRY_TABLE} (station_code, station_id)
                select pair.station_code, pair.station_id
                from unnest(
                    cast(:codes as text[]), cast(:ids as bigint[])
                ) as pair(station_code, station_id)
                """
            ),
            {
                "codes": [code for code, _ in plan.to_insert],
                "ids": [station_id for _, station_id in plan.to_insert],
            },
        )

    next_id = _advance_sequence_past_registry(connection)
    return InitialLoadResult(plan=plan, dry_run=False, next_station_id=next_id)
