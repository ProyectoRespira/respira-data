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
import re
import threading
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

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
def unseeded_engine():
    eng = create_engine(DSN)
    with eng.begin() as conn:
        conn.execute(text("drop schema if exists respira_control cascade"))
        conn.execute(text(f"drop schema if exists {GOLD} cascade"))
    _ensure_respira_control(eng, "registry_test_missing_role")
    db.ensure_respira_control_views(eng, backend_role="registry_test_missing_role")
    db.ensure_station_registry_seed_table(eng)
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


@pytest.fixture()
def engine(unseeded_engine):
    """A registry seeded the way a fresh environment is: empty gold, confirmed."""
    with unseeded_engine.begin() as conn:
        registry_mod.load_station_registry_from_gold(
            conn, schema_name=GOLD, dry_run=False, confirm_empty_gold=True
        )
    return unseeded_engine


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


def test_database_error_names_no_bound_code_and_chains_nothing(engine):
    # Too long for station_id_registry.station_code varchar(255): the insert
    # fails with a DataError whose parameters hold the code.
    private_code = "PRIV-SECRET-" + "x" * 300
    _set_inventory(engine, {private_code: ["a"]})

    with pytest.raises(registry_mod.StationInventoryError) as exc_info:
        registry_mod.sync_station_inventory(engine, schema_name=GOLD)

    error = exc_info.value
    assert "SQLSTATE 22001" in str(error)
    assert "PRIV-SECRET" not in str(error)
    assert error.__cause__ is None
    assert error.__context__ is None
    assert _registry(engine) == {}


@pytest.mark.parametrize("gold_has_rows", [True, False])
def test_sync_refuses_to_number_stations_before_the_initial_load(
    unseeded_engine, gold_has_rows
):
    # An empty gold no longer counts as "nothing to preserve": only the seed
    # row written by the initial load lets the sync assign ids.
    engine = unseeded_engine
    if gold_has_rows:
        with engine.begin() as conn:
            conn.execute(text(f"insert into {GOLD}.stations values (40, 'A')"))
    _set_inventory(engine, {"A": ["a"]})

    with pytest.raises(RuntimeError, match="station_registry_initial_load"):
        _sync(engine)
    with pytest.raises(RuntimeError, match="station_registry_initial_load"):
        registry_mod.sync_station_inventory(engine, schema_name=GOLD)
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


def _load(engine, *, dry_run, **kwargs):
    with engine.begin() as conn:
        return registry_mod.load_station_registry_from_gold(
            conn, schema_name=GOLD, dry_run=dry_run, **kwargs
        )


def _seed_row(engine):
    with engine.connect() as conn:
        row = conn.execute(
            text(
                "select pairs_loaded, empty_gold_confirmed, next_station_id "
                "from respira_control.station_id_registry_seed"
            )
        ).one_or_none()
    return tuple(row) if row else None


def _set_gold_stations(engine, pairs) -> None:
    with engine.begin() as conn:
        conn.execute(text(f"delete from {GOLD}.stations"))
        for code, sid in pairs:
            conn.execute(
                text(f"insert into {GOLD}.stations values (:sid, :code)"),
                {"sid": sid, "code": code},
            )


def test_initial_load_dry_run_reports_without_writing(unseeded_engine):
    engine = unseeded_engine
    _set_gold_stations(engine, [("A", 3), ("B", 17)])

    result = _load(engine, dry_run=True)

    assert result.plan.to_insert == (("A", 3), ("B", 17))
    assert result.max_id_in_use == 17
    assert _registry(engine) == {}
    assert _seed_row(engine) is None


def test_initial_load_keeps_current_ids_and_moves_the_sequence_past_them(
    unseeded_engine,
):
    engine = unseeded_engine
    _set_gold_stations(engine, [("A", 3), ("B", 17)])

    result = _load(engine, dry_run=False)
    assert result.next_station_id == 18
    assert _registry(engine) == {"A": (3, False), "B": (17, False)}
    assert _seed_row(engine) == (2, False, 18)

    # The pipeline takes over: known stations keep their ids, a new one
    # continues after the largest loaded id.
    _set_inventory(engine, {"A": ["a"], "B": ["a"], "C": ["a"]})
    _sync(engine)
    registry = _registry(engine)
    assert registry["A"][0] == 3
    assert registry["B"][0] == 17
    assert registry["C"][0] == 18

    # Rerunning the load afterwards is a no-op and never moves ids back. The
    # original seed record is kept.
    again = _load(engine, dry_run=False)
    assert again.plan.to_insert == ()
    assert again.next_station_id == 19
    assert _seed_row(engine) == (2, False, 18)


@pytest.mark.parametrize("gold_exists", [True, False])
def test_initial_load_refuses_an_empty_gold_unless_confirmed(
    unseeded_engine, gold_exists
):
    engine = unseeded_engine
    if not gold_exists:
        with engine.begin() as conn:
            conn.execute(text(f"drop table {GOLD}.stations"))

    for dry_run in (True, False):
        with pytest.raises(RuntimeError, match="missing or empty"):
            _load(engine, dry_run=dry_run)
    assert _seed_row(engine) is None

    result = _load(engine, dry_run=False, confirm_empty_gold=True)
    assert result.plan.to_insert == ()
    assert _seed_row(engine) == (0, True, 1)


def test_initial_load_refuses_confirm_empty_gold_when_gold_has_rows(unseeded_engine):
    engine = unseeded_engine
    _set_gold_stations(engine, [("A", 3)])

    with pytest.raises(RuntimeError, match="confirm_empty_gold=True but"):
        _load(engine, dry_run=False, confirm_empty_gold=True)
    assert _registry(engine) == {}
    assert _seed_row(engine) is None


def test_initial_load_moves_the_sequence_past_ids_old_rows_still_use(
    unseeded_engine,
):
    """Old row_number() ids above today's largest may survive in gold history."""
    engine = unseeded_engine
    _set_gold_stations(engine, [("A", 1), ("B", 2)])
    with engine.begin() as conn:
        conn.execute(
            text(
                f"create table {GOLD}.station_readings_gold "
                "(station_id bigint, date_localtime timestamp)"
            )
        )
        conn.execute(
            text(f"insert into {GOLD}.station_readings_gold values (30, now())")
        )
        conn.execute(text(f"create table {GOLD}.inference_results (station_id bigint)"))
        conn.execute(text(f"insert into {GOLD}.inference_results values (12)"))

    result = _load(engine, dry_run=False)
    assert result.max_id_in_use == 30
    assert result.next_station_id == 31

    _set_inventory(engine, {"A": ["a"], "B": ["a"], "C": ["a"]})
    _sync(engine)
    assert _registry(engine)["C"][0] == 31


def test_initial_load_honours_an_explicit_floor_for_webapp_only_ids(unseeded_engine):
    engine = unseeded_engine
    _set_gold_stations(engine, [("A", 1)])

    with pytest.raises(ValueError):
        _load(engine, dry_run=True, min_next_station_id=0)

    result = _load(engine, dry_run=False, min_next_station_id=100)
    assert result.next_station_id == 100

    # A lower floor on a rerun never moves the sequence back.
    again = _load(engine, dry_run=False, min_next_station_id=5)
    assert again.next_station_id == 100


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
    unseeded_engine, gold, registered, fragment
):
    engine = unseeded_engine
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
    assert _seed_row(engine) is None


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

    with pytest.raises(RuntimeError, match="1 catalog station") as excinfo:
        registry_mod.sync_station_catalog(engine, schema_name=GOLD)
    # Counts only: the message reaches Prefect and Slack.
    assert "NEW" not in str(excinfo.value)
    assert set(_catalog(engine)) == {"A"}


def test_inventory_sync_sees_one_snapshot_taken_after_the_registry_lock(engine):
    """A station committed while the sync waits is in both registry and catalog.

    Before, the registry and catalog synced in separate transactions over live
    views: a station committed between them failed the run.
    """
    _refresh(engine, {"A": ["a"]})

    blocker = engine.connect()
    blocker_trans = blocker.begin()
    try:
        blocker.execute(
            text(
                "lock table respira_control.station_id_registry "
                "in share row exclusive mode"
            )
        )
        thread, outcome = _run_in_thread(
            lambda: registry_mod.sync_station_inventory(engine, schema_name=GOLD)
        )
        time.sleep(0.5)
        assert thread.is_alive()
        # Canonical commits a new station while the sync waits for the lock.
        _set_inventory(engine, {"A": ["a"], "NEW": ["a"]})
        blocker_trans.commit()
        thread.join(timeout=20)
    finally:
        blocker.close()

    assert "error" not in outcome, outcome.get("error")
    result = outcome["value"]
    assert result.registry.assigned == ("NEW",)
    assert result.catalog.station_count == 2
    assert _catalog(engine)["NEW"]["station_id"] == _registry(engine)["NEW"][0]


def test_station_committed_between_the_two_syncs_waits_for_the_next_run(
    engine, monkeypatch
):
    """The race the review found: canonical commits between registry and catalog."""
    _refresh(engine, {"A": ["a"]})
    original = registry_mod.sync_station_catalog_on_connection

    def _commit_new_station_first(connection, *, schema_name):
        _set_inventory(engine, {"A": ["a"], "LATE": ["a"]})
        return original(connection, schema_name=schema_name)

    monkeypatch.setattr(
        registry_mod, "sync_station_catalog_on_connection", _commit_new_station_first
    )
    result = registry_mod.sync_station_inventory(engine, schema_name=GOLD)

    # Same snapshot for both: LATE is in neither, and the run does not fail.
    assert result.registry.assigned == ()
    assert result.catalog.station_count == 1
    assert "LATE" not in _registry(engine)

    monkeypatch.setattr(registry_mod, "sync_station_catalog_on_connection", original)
    result = registry_mod.sync_station_inventory(engine, schema_name=GOLD)
    assert result.registry.assigned == ("LATE",)
    assert set(_catalog(engine)) == {"A", "LATE"}


def test_stations_pre_hook_fails_on_an_empty_registry_and_passes_after(engine):
    macro = (
        Path(__file__).resolve().parents[1]
        / "dbt/macros/assert_station_id_registry_not_empty.sql"
    ).read_text(encoding="utf-8")
    do_block = re.search(r"do \$\$.*?\n\$\$", macro, re.DOTALL).group(0)

    with pytest.raises(Exception, match="station_id_registry is empty"):
        with engine.begin() as conn:
            conn.execute(text(do_block))

    _refresh(engine, {"A": ["a"]})
    with engine.begin() as conn:
        conn.execute(text(do_block))


def test_respira_display_name_strips_an_existing_prefix(engine):
    macro = (
        Path(__file__).resolve().parents[1] / "dbt/macros/station_display_name.sql"
    ).read_text(encoding="utf-8")
    pattern = re.search(r"regexp_replace\(\{\{ name_col \}\}, ('[^']*')", macro)
    with engine.connect() as conn:
        name = conn.execute(
            text(
                "select 'Respira: ' || regexp_replace("
                f"'respira: Centro', {pattern.group(1)}, '', 'i')"
            )
        ).scalar_one()
    assert name == "Respira: Centro"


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
