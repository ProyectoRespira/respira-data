"""Station registry, catalog and effective policy against a real PostgreSQL.

Skipped unless RESPIRA_TEST_PG_DSN points at a throwaway database, e.g.
``postgresql+psycopg://respira:respira@localhost:55450/registry_test``. The
tests drop and recreate the ``respira_control`` schema and a scratch gold
schema in it, so never point it at a real warehouse.

Concurrency and lock behaviour cannot be faked, which is why these use a real
server: two connections race on the same code the way two pipeline runs would.
The dbt models are stood in for by plain views over one inventory table, with
the same columns the sync tasks read.
"""

from __future__ import annotations

import inspect
import os
import threading
import time
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from pipelines.tasks import db
from pipelines.tasks import station_registry as registry_mod
from sqlalchemy import create_engine, text

DSN = os.getenv("RESPIRA_TEST_PG_DSN")
GOLD = "registry_test_gold"

pytestmark = pytest.mark.skipif(
    not DSN, reason="RESPIRA_TEST_PG_DSN not set (needs a throwaway PostgreSQL)"
)


def _ensure_respira_control(engine, role: str) -> None:
    """Apply DATA 01's DDL through its bootstrap function.

    The role keyword names are passed by inspection so this does not hard-code
    a signature owned by another change; simplify once both are merged.
    """
    ensure = getattr(db, "ensure_respira_control", None)
    if ensure is None:
        pytest.skip("db.ensure_respira_control (DATA 01) is not available")
    kwargs = {}
    for name in inspect.signature(ensure).parameters:
        if "role" in name:
            kwargs[name] = f"{role}_private" if "private" in name else role
    ensure(engine, **kwargs)


@pytest.fixture()
def engine():
    eng = create_engine(DSN)
    with eng.begin() as conn:
        conn.execute(text("drop schema if exists respira_control cascade"))
        conn.execute(text(f"drop schema if exists {GOLD} cascade"))
    _ensure_respira_control(eng, "registry_test_missing_role")
    db.ensure_respira_control_views(eng, backend_role="registry_test_missing_role")
    with eng.begin() as conn:
        conn.execute(text(f"create schema {GOLD}"))
        conn.execute(
            text(
                f"""
                create table {GOLD}.inventory (
                    core_id bigint generated always as identity,
                    code text primary key,
                    name text not null,
                    source_codes text[] not null,
                    region_code text,
                    is_active boolean not null default true
                )
                """
            )
        )
        conn.execute(
            text(
                f"create view {GOLD}.int_air_quality_stations as "
                f"select core_id as id, code from {GOLD}.inventory"
            )
        )
        conn.execute(
            text(
                f"""
                create view {GOLD}.int_station_catalog as
                select i.code as station_code, r.station_id, i.name,
                       i.source_codes, i.region_code, i.is_active
                from {GOLD}.inventory i
                left join respira_control.station_id_registry r
                  on r.station_code = i.code
                """
            )
        )
        conn.execute(
            text(f"create table {GOLD}.stations (id bigint, station_code text)")
        )
    try:
        yield eng
    finally:
        with eng.begin() as conn:
            conn.execute(text(f"drop schema if exists {GOLD} cascade"))
            conn.execute(text("drop schema if exists respira_control cascade"))
        eng.dispose()


def _set_inventory(engine, rows) -> None:
    """rows: code -> source_codes (list) or full dict."""
    with engine.begin() as conn:
        conn.execute(text(f"delete from {GOLD}.inventory"))
        for code, spec in rows.items():
            spec = spec if isinstance(spec, dict) else {"source_codes": spec}
            conn.execute(
                text(
                    f"insert into {GOLD}.inventory "
                    "(code, name, source_codes, region_code, is_active) "
                    "values (:code, :name, cast(:sources as text[]), :region, :active)"
                ),
                {
                    "code": code,
                    "name": spec.get("name", f"Station {code}"),
                    "sources": spec.get("source_codes", ["respira_airbyte"]),
                    "region": spec.get("region_code", "GRAN_ASUNCION"),
                    "active": spec.get("is_active", True),
                },
            )


def _registry(engine) -> dict[str, tuple[int, bool]]:
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "select station_code, station_id, retired_at is not null "
                "from respira_control.station_id_registry"
            )
        ).all()
    return {code: (sid, retired) for code, sid, retired in rows}


def _sync(engine):
    return registry_mod.sync_station_id_registry(engine, schema_name=GOLD)


# --------------------------------------------------------------------------
# Registry
# --------------------------------------------------------------------------


def test_adding_a_station_keeps_every_existing_id(engine):
    _set_inventory(engine, {"MMM": ["a"], "ZZZ": ["a"]})
    first = _sync(engine)
    before = _registry(engine)

    # "AAA" sorts first: with the old row_number() every other id would shift.
    _set_inventory(engine, {"AAA": ["a"], "MMM": ["a"], "ZZZ": ["a"]})
    second = _sync(engine)
    after = _registry(engine)

    assert first.assigned == ("MMM", "ZZZ")
    assert second.assigned == ("AAA",)
    assert after["MMM"] == before["MMM"]
    assert after["ZZZ"] == before["ZZZ"]
    assert after["AAA"][0] > max(sid for sid, _ in before.values())


def test_retired_ids_are_kept_never_reused_and_restored_on_return(engine):
    _set_inventory(engine, {"A": ["a"], "B": ["a"]})
    _sync(engine)
    ids = {code: sid for code, (sid, _) in _registry(engine).items()}

    _set_inventory(engine, {"A": ["a"], "C": ["a"]})
    result = _sync(engine)
    registry = _registry(engine)

    assert result.retired == ("B",)
    assert registry["B"] == (ids["B"], True)
    assert registry["A"] == (ids["A"], False)
    assert registry["C"][0] not in ids.values()
    assert registry["C"][0] > max(ids.values())

    _set_inventory(engine, {"A": ["a"], "B": ["a"], "C": ["a"]})
    result = _sync(engine)
    assert result.reactivated == ("B",)
    assert result.assigned == ()
    assert _registry(engine)["B"] == (ids["B"], False)


def test_repeated_runs_do_not_burn_sequence_values(engine):
    _set_inventory(engine, {"A": ["a"]})
    for _ in range(3):
        _sync(engine)
    _set_inventory(engine, {"A": ["a"], "B": ["a"]})
    _sync(engine)

    registry = _registry(engine)
    assert registry["B"][0] == registry["A"][0] + 1


def test_empty_inventory_is_refused_and_retires_nothing(engine):
    _set_inventory(engine, {"A": ["a"]})
    _sync(engine)
    _set_inventory(engine, {})

    with pytest.raises(RuntimeError, match="refusing to retire"):
        _sync(engine)
    assert _registry(engine)["A"][1] is False


def test_sync_refuses_to_number_stations_before_the_initial_load(engine):
    with engine.begin() as conn:
        conn.execute(text(f"insert into {GOLD}.stations values (40, 'A')"))
    _set_inventory(engine, {"A": ["a"]})

    with pytest.raises(RuntimeError, match="station_registry_initial_load"):
        _sync(engine)
    assert _registry(engine) == {}


def _run_in_thread(target):
    outcome: dict[str, object] = {}

    def _runner():
        try:
            outcome["value"] = target()
        except Exception as exc:  # noqa: BLE001
            outcome["error"] = exc

    thread = threading.Thread(target=_runner, daemon=True)
    thread.start()
    return thread, outcome


def test_concurrent_assignments_give_one_code_one_id(engine):
    """The bare insert-on-conflict path, without the pipeline's table lock."""
    conn_a = engine.connect()
    trans_a = conn_a.begin()
    try:
        ids_a = registry_mod.assign_station_ids(conn_a, ["X"])

        def _assign_b():
            with engine.begin() as conn_b:
                conn_b.execute(text("set local lock_timeout = '20s'"))
                return registry_mod.assign_station_ids(conn_b, ["X"])

        thread, outcome = _run_in_thread(_assign_b)
        time.sleep(0.5)
        # B is waiting on A's uncommitted row for the same code.
        assert thread.is_alive()
        trans_a.commit()
        thread.join(timeout=20)
    finally:
        conn_a.close()

    assert "error" not in outcome, outcome.get("error")
    assert outcome["value"] == ids_a
    assert list(_registry(engine)) == ["X"]


def test_concurrent_pipeline_syncs_serialize_and_agree(engine):
    _set_inventory(engine, {"X": ["a"], "Y": ["a"]})
    conn_a = engine.connect()
    trans_a = conn_a.begin()
    try:
        result_a = registry_mod.sync_station_id_registry_on_connection(
            conn_a, schema_name=GOLD
        )
        thread, outcome = _run_in_thread(lambda: _sync(engine))
        time.sleep(0.5)
        assert thread.is_alive()
        trans_a.commit()
        thread.join(timeout=20)
    finally:
        conn_a.close()

    assert "error" not in outcome, outcome.get("error")
    assert result_a.assigned == ("X", "Y")
    assert outcome["value"].assigned == ()
    assert len(_registry(engine)) == 2


# --------------------------------------------------------------------------
# Initial load
# --------------------------------------------------------------------------


def _load(engine, *, dry_run):
    with engine.begin() as conn:
        return registry_mod.load_station_registry_from_gold(
            conn, schema_name=GOLD, dry_run=dry_run
        )


def _set_gold_stations(engine, pairs) -> None:
    with engine.begin() as conn:
        conn.execute(text(f"delete from {GOLD}.stations"))
        for code, sid in pairs:
            conn.execute(
                text(f"insert into {GOLD}.stations values (:sid, :code)"),
                {"sid": sid, "code": code},
            )


def test_initial_load_dry_run_reports_without_writing(engine):
    _set_gold_stations(engine, [("A", 3), ("B", 17)])

    result = _load(engine, dry_run=True)

    assert result.plan.to_insert == (("A", 3), ("B", 17))
    assert _registry(engine) == {}


def test_initial_load_keeps_current_ids_and_moves_the_sequence_past_them(engine):
    _set_gold_stations(engine, [("A", 3), ("B", 17)])

    result = _load(engine, dry_run=False)
    assert result.next_station_id == 18
    assert _registry(engine) == {"A": (3, False), "B": (17, False)}

    # The pipeline takes over: known stations keep their ids, a new one
    # continues after the largest loaded id.
    _set_inventory(engine, {"A": ["a"], "B": ["a"], "C": ["a"]})
    _sync(engine)
    registry = _registry(engine)
    assert registry["A"][0] == 3
    assert registry["B"][0] == 17
    assert registry["C"][0] == 18

    # Rerunning the load afterwards is a no-op and never moves ids back.
    again = _load(engine, dry_run=False)
    assert again.plan.to_insert == ()
    assert again.next_station_id == 19


@pytest.mark.parametrize(
    ("gold", "registered", "fragment"),
    [
        ([("A", 1), ("A", 2)], [], "station_code A appears 2 times"),
        ([("A", 1), ("B", 1)], [], "id 1 is used by 2 codes"),
        ([("A", 1)], [("A", 9)], "in the registry"),
        ([("A", 1)], [("Z", 1)], "to Z in the registry"),
    ],
)
def test_initial_load_aborts_on_ambiguity_and_writes_nothing(
    engine, gold, registered, fragment
):
    if registered:
        with engine.begin() as conn:
            for code, sid in registered:
                conn.execute(
                    text(
                        "insert into respira_control.station_id_registry "
                        "(station_code, station_id) values (:code, :sid)"
                    ),
                    {"code": code, "sid": sid},
                )
    before = _registry(engine)
    _set_gold_stations(engine, gold)

    for dry_run in (True, False):
        with pytest.raises(registry_mod.InitialLoadAmbiguityError, match=fragment):
            _load(engine, dry_run=dry_run)

    assert _registry(engine) == before


# --------------------------------------------------------------------------
# Catalog
# --------------------------------------------------------------------------


def _catalog(engine) -> dict[str, dict]:
    with engine.connect() as conn:
        rows = conn.execute(
            text("select * from respira_control.station_catalog")
        ).mappings()
        return {row["station_code"]: dict(row) for row in rows}


def _refresh(engine, inventory) -> None:
    _set_inventory(engine, inventory)
    _sync(engine)
    registry_mod.sync_station_catalog(engine, schema_name=GOLD)


def test_catalog_sync_upserts_and_removes_departed_stations(engine):
    _refresh(engine, {"A": ["fiuna_airbyte"], "B": ["respira_airbyte"]})
    first = _catalog(engine)
    assert set(first) == {"A", "B"}
    assert first["A"]["station_id"] == _registry(engine)["A"][0]
    assert first["A"]["source_codes"] == ["fiuna_airbyte"]

    _refresh(
        engine,
        {
            "A": {
                "source_codes": ["fiuna_airbyte"],
                "name": "Renamed",
                "is_active": False,
            }
        },
    )
    second = _catalog(engine)
    assert set(second) == {"A"}
    assert second["A"]["name"] == "Renamed"
    assert second["A"]["is_active"] is False
    assert second["A"]["refreshed_at"] >= first["A"]["refreshed_at"]


def test_catalog_sync_refuses_a_station_without_registry_id(engine):
    _refresh(engine, {"A": ["a"]})
    # A station shows up without the registry sync having run.
    _set_inventory(engine, {"A": ["a"], "NEW": ["a"]})

    with pytest.raises(RuntimeError, match="NEW"):
        registry_mod.sync_station_catalog(engine, schema_name=GOLD)
    assert set(_catalog(engine)) == {"A"}


# --------------------------------------------------------------------------
# effective_station_policy
# --------------------------------------------------------------------------

NOW = datetime.now(UTC).replace(microsecond=0)


def _source_policy(engine, code, is_public, publish_from=None) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                "insert into respira_control.source_publication_policy "
                "(source_code, is_public, publish_from, reason, updated_by) "
                "values (:code, :public, :from_, 'test', 'test@example.test')"
            ),
            {"code": code, "public": is_public, "from_": publish_from},
        )


def _station_policy(engine, code, is_public, publish_from=None) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                "insert into respira_control.station_publication_policy "
                "(station_code, is_public, publish_from, reason, updated_by) "
                "values (:code, :public, :from_, 'test', 'test@example.test')"
            ),
            {"code": code, "public": is_public, "from_": publish_from},
        )


def _policy(engine) -> dict[str, dict]:
    with engine.connect() as conn:
        rows = conn.execute(
            text("select * from respira_control.effective_station_policy")
        ).mappings()
        return {row["station_code"]: dict(row) for row in rows}


def test_station_of_unknown_source_is_private_by_default(engine):
    _source_policy(engine, "fiuna_airbyte", True, NOW)
    _refresh(engine, {"NEW": ["brand_new_airbyte"], "MIX": ["fiuna_airbyte", "x"]})

    policy = _policy(engine)
    for code in ("NEW", "MIX"):
        assert policy[code]["is_public"] is False
        assert policy[code]["publish_from"] is None
        assert policy[code]["decision_source"] == "default"


def test_station_policy_overrides_the_sources(engine):
    _source_policy(engine, "fiuna_airbyte", True, NOW)
    _source_policy(engine, "respira_airbyte", False)
    _refresh(engine, {"HIDE": ["fiuna_airbyte"], "SHOW": ["respira_airbyte"]})
    _station_policy(engine, "HIDE", False, NOW)
    _station_policy(engine, "SHOW", True, NOW + timedelta(days=3))

    policy = _policy(engine)
    assert policy["HIDE"]["is_public"] is False
    # A date left on a private policy is not a publication date.
    assert policy["HIDE"]["publish_from"] is None
    assert policy["HIDE"]["decision_source"] == "station"
    # Public with a future date is still public; consumers apply the date.
    assert policy["SHOW"]["is_public"] is True
    assert policy["SHOW"]["publish_from"] == NOW + timedelta(days=3)
    assert policy["SHOW"]["decision_source"] == "station"


def test_multi_source_station_is_public_only_if_every_source_is(engine):
    early, late = NOW - timedelta(days=30), NOW - timedelta(days=2)
    _source_policy(engine, "fiuna_airbyte", True, early)
    _source_policy(engine, "airelibre_airbyte", True, late)
    _source_policy(engine, "respira_airbyte", False)
    _refresh(
        engine,
        {
            "BOTH_PUBLIC": ["airelibre_airbyte", "fiuna_airbyte"],
            "ONE_PRIVATE": ["fiuna_airbyte", "respira_airbyte"],
            "ONE_UNKNOWN": ["fiuna_airbyte", "unknown_airbyte"],
        },
    )

    policy = _policy(engine)
    assert policy["BOTH_PUBLIC"]["is_public"] is True
    assert policy["BOTH_PUBLIC"]["publish_from"] == late
    assert policy["BOTH_PUBLIC"]["decision_source"] == "source"
    # Every source has a policy, so the sources decided -- privately.
    assert policy["ONE_PRIVATE"]["is_public"] is False
    assert policy["ONE_PRIVATE"]["publish_from"] is None
    assert policy["ONE_PRIVATE"]["decision_source"] == "source"
    # One source without a policy: not covered, private by default.
    assert policy["ONE_UNKNOWN"]["is_public"] is False
    assert policy["ONE_UNKNOWN"]["decision_source"] == "default"


def test_every_catalog_station_appears_exactly_once(engine):
    _source_policy(engine, "fiuna_airbyte", True, NOW)
    _source_policy(engine, "airelibre_airbyte", True, NOW)
    _source_policy(engine, "respira_airbyte", False)
    inventory = {
        "A": ["fiuna_airbyte", "airelibre_airbyte", "respira_airbyte"],
        "B": ["fiuna_airbyte"],
        "C": ["unknown_airbyte", "fiuna_airbyte"],
        "D": [],
        "E": ["respira_airbyte"],
    }
    _refresh(engine, inventory)
    _station_policy(engine, "B", False)
    # A policy for a code outside the catalog never adds a row.
    _station_policy(engine, "NOT_IN_CATALOG", False)

    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "select station_code, station_id "
                "from respira_control.effective_station_policy"
            )
        ).all()
    catalog = _catalog(engine)

    codes = [code for code, _ in rows]
    assert sorted(codes) == sorted(catalog)
    assert len(codes) == len(set(codes))
    assert {code: sid for code, sid in rows} == {
        code: row["station_id"] for code, row in catalog.items()
    }
    assert _policy(engine)["D"]["decision_source"] == "default"


def test_backend_role_can_read_the_view_only(engine):
    role = f"registry_test_{uuid.uuid4().hex[:8]}"
    try:
        with engine.begin() as conn:
            conn.execute(text(f"create role {role} nologin"))
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"cannot create a test role: {exc}")
    view = "respira_control.effective_station_policy"
    try:

        def _can(privilege):
            with engine.connect() as conn:
                return conn.execute(
                    text("select has_table_privilege(:role, :rel, :priv)"),
                    {"role": role, "rel": view, "priv": privilege},
                ).scalar_one()

        # First bootstrap: the tables were provisioned before the view existed,
        # so the view's own file is what grants SELECT.
        db.ensure_respira_control_views(engine, backend_role=role)
        assert _can("SELECT")
        assert not _can("INSERT")
        with engine.connect() as conn:
            assert conn.execute(
                text("select has_schema_privilege(:role, 'respira_control', 'USAGE')"),
                {"role": role},
            ).scalar_one()

        # Later bootstraps re-run the table provisioning, which revokes and
        # re-grants on respira_control; the backend must keep reading the view.
        _ensure_respira_control(engine, role)
        db.ensure_respira_control_views(engine, backend_role=role)
        assert _can("SELECT")
        assert not _can("UPDATE")
    finally:
        with engine.begin() as conn:
            conn.execute(text(f"drop owned by {role}"))
            conn.execute(text(f"drop role {role}"))
