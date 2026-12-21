"""DATA 09 rollout tooling against a real PostgreSQL.

Covers the initial source policy load (idempotency, dry run, refusing to
overwrite, audit rows) and the read-only cutover checks (routing snapshot vs
gold, respira_private readiness).

Skipped unless RESPIRA_TEST_PG_DSN points at a throwaway database, e.g.
``postgresql+psycopg://respira:respira@localhost:55493/d09_test``. The tests
drop and recreate ``respira_control`` and two scratch schemas there, and
create a role, so never point it at a real warehouse.

respira_control comes from the real bootstrap DDL and the routing snapshot
from the real ``take_routing_snapshot``; gold and private are plain tables
with the columns the checks read.
"""

from __future__ import annotations

import os
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from pipelines.flows import routing_cutover_check as check_flow
from pipelines.flows import source_policy_initial_load as load_flow
from pipelines.tasks import db
from pipelines.tasks import source_policy_load as load_mod
from pipelines.tasks.cutover_checks import (
    HIDDEN_ID_MISMATCH,
    HIDDEN_NOT_IN_SNAPSHOT,
    HIDDEN_PRIVATE_BY_DEFAULT,
    HIDDEN_PRIVATE_BY_SOURCE,
    HIDDEN_PRIVATE_BY_STATION,
    HIDDEN_SCHEDULED,
    CutoverCheckError,
    check_private_readiness,
    compare_routing_with_gold,
)
from pipelines.tasks.routing import take_routing_snapshot
from pipelines.tasks.source_policy_load import (
    ACTION_CONFLICT,
    ACTION_INSERT,
    ACTION_OVERWRITE,
    ACTION_UNCHANGED,
    DEFAULT_PUBLISH_FROM,
    INITIAL_PUBLIC_SOURCES,
    SourcePolicyConflictError,
    SourcePolicyLoadError,
    load_source_policies,
)
from sqlalchemy import create_engine, text

DSN = os.getenv("RESPIRA_TEST_PG_DSN")
GOLD = "d09_test_gold"
PRIVATE = "d09_test_private"
PRIVATE_ROLE = "d09_test_private_reader"
MISSING_ROLE = "d09_test_missing_role"
ACTOR = "operator@example.org"

pytestmark = pytest.mark.skipif(
    not DSN, reason="RESPIRA_TEST_PG_DSN not set (needs a throwaway PostgreSQL)"
)

# code -> (id, sources). One station per known source, one shared by two
# known sources, one fed by a source no policy covers.
STATIONS = {
    "AIRE-1": (1, ["airelibre_airbyte"]),
    "FIUNA-2": (2, ["fiuna_airbyte"]),
    "MADES-3": (3, ["mades_open_airbyte"]),
    "RESP-4": (4, ["respira_airbyte"]),
    "MIX-5": (5, ["fiuna_airbyte", "respira_airbyte"]),
    "NEW-6": (6, ["respira_airbyte", "unknown_airbyte"]),
}
NOW = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)


def _drop(conn) -> None:
    conn.execute(text("drop schema if exists respira_control cascade"))
    conn.execute(text(f"drop schema if exists {GOLD} cascade"))
    conn.execute(text(f"drop schema if exists {PRIVATE} cascade"))


@pytest.fixture()
def engine():
    eng = create_engine(DSN)
    with eng.begin() as conn:
        _drop(conn)
    db.ensure_respira_control(
        eng, backend_role=MISSING_ROLE, backend_private_role=f"{MISSING_ROLE}_p"
    )
    db.ensure_respira_control_views(eng, backend_role=MISSING_ROLE)
    with eng.begin() as conn:
        for code, (station_id, sources) in STATIONS.items():
            _register(conn, code, station_id, sources)
        for schema in (GOLD, PRIVATE):
            conn.execute(text(f"create schema {schema}"))
            conn.execute(
                text(f"create table {schema}.stations (id bigint, station_code text)")
            )
            conn.execute(
                text(
                    f"create table {schema}.station_readings_gold "
                    "(station_id bigint, date_localtime timestamptz, pm2_5 double precision)"
                )
            )
        conn.execute(
            text(
                f"create table {GOLD}.station_inference_features "
                "(station_id bigint, date_utc timestamptz)"
            )
        )
        conn.execute(text(f"create table {GOLD}.inference_results (station_id bigint)"))
        for code, (station_id, _) in STATIONS.items():
            for schema in (GOLD, PRIVATE):
                conn.execute(
                    text(f"insert into {schema}.stations values (:id, :code)"),
                    {"id": station_id, "code": code},
                )
                _add_readings(conn, schema, station_id, hours=48)
    try:
        yield eng
    finally:
        with eng.begin() as conn:
            _drop(conn)
            if _role_exists(conn, PRIVATE_ROLE):
                conn.execute(text(f"drop owned by {PRIVATE_ROLE}"))
                conn.execute(text(f"drop role {PRIVATE_ROLE}"))
        eng.dispose()


def _role_exists(conn, role: str) -> bool:
    return bool(
        conn.execute(
            text("select 1 from pg_roles where rolname = :r"), {"r": role}
        ).first()
    )


def _register(conn, code: str, station_id: int, sources: list[str]) -> None:
    conn.execute(
        text(
            "insert into respira_control.station_id_registry (station_code, station_id) "
            "values (:code, :id)"
        ),
        {"code": code, "id": station_id},
    )
    conn.execute(
        text(
            "insert into respira_control.station_catalog (station_code, station_id, "
            "name, source_codes, region_code, is_active, refreshed_at) values "
            "(:code, :id, :name, cast(:sources as text[]), 'R', true, now())"
        ),
        {"code": code, "id": station_id, "name": f"Station {code}", "sources": sources},
    )


def _add_readings(
    conn, schema: str, station_id: int, *, hours: int, start=None
) -> None:
    start = start or NOW - timedelta(hours=hours - 1)
    conn.execute(
        text(
            f"insert into {schema}.station_readings_gold (station_id, date_localtime, pm2_5) "
            "select :id, g, 10 from generate_series("
            "cast(:start as timestamptz), cast(:start as timestamptz) "
            "+ make_interval(hours => :hours - 1), interval '1 hour') g"
        ),
        {"id": station_id, "start": start, "hours": hours},
    )


def _policies(engine) -> dict:
    with engine.connect() as conn:
        return {
            row["source_code"]: row
            for row in conn.execute(
                text("select * from respira_control.source_publication_policy")
            ).mappings()
        }


def _audit(engine) -> list:
    with engine.connect() as conn:
        return list(
            conn.execute(
                text(
                    "select * from respira_control.station_publication_policy_audit "
                    "order by id"
                )
            ).mappings()
        )


def _set_station_policy(engine, code: str, is_public: bool, publish_from=None) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                "insert into respira_control.station_publication_policy "
                "(station_code, is_public, publish_from, reason, updated_by) "
                "values (:code, :pub, :from, 'test', 'admin@example.org') "
                "on conflict (station_code) do update set is_public = excluded.is_public, "
                "publish_from = excluded.publish_from"
            ),
            {"code": code, "pub": is_public, "from": publish_from},
        )


def _snapshot(engine) -> str:
    run_id = f"test-{uuid.uuid4()}"
    take_routing_snapshot(engine, run_id=run_id, mode="report")
    return run_id


def _load(engine, **kwargs):
    kwargs.setdefault("actor", ACTOR)
    return load_source_policies(engine, **kwargs)


# --------------------------------------------------------------------------
# Initial source policy load
# --------------------------------------------------------------------------


def test_dry_run_reports_the_plan_and_writes_nothing(engine):
    result = _load(engine, dry_run=True)

    assert result.dry_run and not result.applied
    assert [a.source_code for a in result.actions] == sorted(INITIAL_PUBLIC_SOURCES)
    assert {a.action for a in result.actions} == {ACTION_INSERT}
    assert result.before.public == 0
    assert result.before.default_private == len(STATIONS)
    # Everything but the station fed by an unknown source becomes public.
    assert result.after.public == len(STATIONS) - 1
    assert result.after.default_private == 1
    assert _policies(engine) == {}
    assert _audit(engine) == []
    stations_per_source = {a.source_code: a.catalog_stations for a in result.actions}
    assert stations_per_source == {
        "airelibre_airbyte": 1,
        "fiuna_airbyte": 2,
        "mades_open_airbyte": 1,
        "respira_airbyte": 3,
    }
    report = "\n".join(result.report_lines())
    assert "dry run" in report
    # Counts only: no station code reaches the report.
    assert not any(code in report for code in STATIONS)


def test_dry_run_does_not_consume_audit_ids(engine):
    _load(engine, dry_run=True)
    _load(engine, dry_run=False)
    assert [row["id"] for row in _audit(engine)] == [1, 2, 3, 4]


def test_apply_writes_policies_and_admin_shaped_audit_rows(engine):
    result = _load(engine, dry_run=False)

    assert result.applied
    policies = _policies(engine)
    assert set(policies) == set(INITIAL_PUBLIC_SOURCES)
    audit = _audit(engine)
    assert [row["target_code"] for row in audit] == sorted(INITIAL_PUBLIC_SOURCES)
    for row in audit:
        policy = policies[row["target_code"]]
        assert policy["is_public"] is True
        assert policy["publish_from"] == DEFAULT_PUBLISH_FROM
        assert policy["updated_by"] == ACTOR
        assert policy["reason"] == load_mod.DEFAULT_REASON
        assert row["scope"] == "source"
        assert row["previous_is_public"] is None
        assert row["previous_publish_from"] is None
        assert row["new_is_public"] is True
        assert row["new_publish_from"] == DEFAULT_PUBLISH_FROM
        assert row["actor"] == ACTOR
        assert row["reason"] == policy["reason"]
        # Same transaction timestamp, like the Admin's TransactionNow().
        assert row["changed_at"] == policy["updated_at"]


def test_apply_is_idempotent(engine):
    _load(engine, dry_run=False)
    before_policies = _policies(engine)

    second = _load(engine, dry_run=False, reason="a different reason")

    assert {a.action for a in second.actions} == {ACTION_UNCHANGED}
    assert second.writes == ()
    assert _policies(engine) == before_policies
    assert len(_audit(engine)) == len(INITIAL_PUBLIC_SOURCES)


def test_existing_different_policy_is_refused_and_nothing_is_written(engine):
    # A superuser already made fiuna_airbyte private in the Admin.
    with engine.begin() as conn:
        conn.execute(
            text(
                "insert into respira_control.source_publication_policy "
                "(source_code, is_public, reason, updated_by) "
                "values ('fiuna_airbyte', false, 'kept private', 'admin@example.org')"
            )
        )

    with pytest.raises(SourcePolicyConflictError, match="fiuna_airbyte") as exc:
        _load(engine, dry_run=False)

    assert [a.action for a in exc.value.result.conflicts] == [ACTION_CONFLICT]
    assert set(_policies(engine)) == {"fiuna_airbyte"}
    assert _policies(engine)["fiuna_airbyte"]["is_public"] is False
    assert _audit(engine) == []


def test_dry_run_reports_conflicts_and_the_flow_fails(engine, monkeypatch):
    with engine.begin() as conn:
        conn.execute(
            text(
                "insert into respira_control.source_publication_policy "
                "(source_code, is_public, publish_from, reason, updated_by) values "
                "('mades_open_airbyte', true, '2024-01-01T00:00:00Z', 'x', 'a@b.c')"
            )
        )
    result = _load(engine, dry_run=True)
    assert [a.source_code for a in result.conflicts] == ["mades_open_airbyte"]
    # The conflicting source keeps its policy in the preview too.
    assert result.after.public == len(STATIONS) - 1

    _use_test_database(monkeypatch, load_flow)
    lines: list[str] = []
    with pytest.raises(SourcePolicyConflictError):
        load_flow.run_source_policy_load(
            actor=ACTOR,
            dry_run=True,
            force=False,
            source_codes=None,
            publish_from=None,
            reason=None,
            emit=lines.append,
        )
    assert any("CONFLICT" in line for line in lines)
    assert set(_policies(engine)) == {"mades_open_airbyte"}


def test_force_overwrites_and_audits_the_previous_value(engine):
    with engine.begin() as conn:
        conn.execute(
            text(
                "insert into respira_control.source_publication_policy "
                "(source_code, is_public, reason, updated_by) "
                "values ('fiuna_airbyte', false, 'kept private', 'admin@example.org')"
            )
        )

    result = _load(engine, dry_run=False, force=True)

    actions = {a.source_code: a.action for a in result.actions}
    assert actions["fiuna_airbyte"] == ACTION_OVERWRITE
    policy = _policies(engine)["fiuna_airbyte"]
    assert policy["is_public"] is True and policy["updated_by"] == ACTOR
    audit = {row["target_code"]: row for row in _audit(engine)}
    assert audit["fiuna_airbyte"]["previous_is_public"] is False
    assert audit["fiuna_airbyte"]["previous_publish_from"] is None
    assert audit["fiuna_airbyte"]["changed_at"] == policy["updated_at"]


def test_unknown_source_fails_cleanly(engine):
    with pytest.raises(SourcePolicyLoadError, match="typo_airbyte"):
        _load(
            engine,
            dry_run=False,
            source_codes=["fiuna_airbyte", "typo_airbyte"],
        )
    assert _policies(engine) == {}
    assert _audit(engine) == []


def test_empty_catalog_fails_cleanly(engine):
    with engine.begin() as conn:
        conn.execute(text("delete from respira_control.station_catalog"))
    with pytest.raises(SourcePolicyLoadError, match="station_catalog is empty"):
        _load(engine, dry_run=True)


def test_cli_applies_and_exits_zero(engine, monkeypatch, capsys):
    _use_test_database(monkeypatch, load_flow)
    assert load_flow._main(["--actor", ACTOR]) == 0
    assert _policies(engine) == {}
    assert load_flow._main(["--actor", ACTOR, "--apply"]) == 0
    assert set(_policies(engine)) == set(INITIAL_PUBLIC_SOURCES)
    assert load_flow._main(["--actor", ACTOR, "--apply", "--source", "nope"]) == 1
    assert "REFUSED" in capsys.readouterr().err


# --------------------------------------------------------------------------
# Routing snapshot vs gold
# --------------------------------------------------------------------------


def _compare(engine, **kwargs):
    with engine.connect() as conn:
        return compare_routing_with_gold(conn, gold_schema=GOLD, **kwargs)


def test_no_snapshot_cannot_be_compared(engine):
    with pytest.raises(CutoverCheckError, match="No routing snapshot"):
        _compare(engine)


def test_before_any_policy_every_gold_station_would_be_hidden(engine):
    _snapshot(engine)
    comparison = _compare(engine)
    assert comparison.is_blocking
    assert {h.reason for h in comparison.hidden} == {HIDDEN_PRIVATE_BY_DEFAULT}
    assert len(comparison.hidden) == len(STATIONS)


def test_after_the_load_only_the_unknown_source_station_blocks(engine):
    _load(engine, dry_run=False)
    run_id = _snapshot(engine)

    comparison = _compare(engine)

    assert comparison.snapshot.run_id == run_id
    assert comparison.published_stations == len(STATIONS) - 1
    assert [(h.station_code, h.reason) for h in comparison.hidden] == [
        ("NEW-6", HIDDEN_PRIVATE_BY_DEFAULT)
    ]
    assert comparison.is_blocking
    assert comparison.early_readings == ()
    assert comparison.published_missing_from_gold == ()

    accepted = _compare(engine, accepted_codes=["NEW-6", "TYPO-9"])
    assert not accepted.is_blocking
    assert accepted.unused_accepted == ("TYPO-9",)


def test_clean_cutover_passes(engine):
    _set_station_policy(engine, "NEW-6", True, DEFAULT_PUBLISH_FROM)
    _load(engine, dry_run=False)
    _snapshot(engine)
    comparison = _compare(engine)
    assert not comparison.is_blocking
    assert comparison.hidden == ()
    assert comparison.report_lines()[-1].startswith("result: OK")


def test_each_reason_a_gold_station_would_be_hidden(engine):
    _load(engine, dry_run=False)
    _set_station_policy(engine, "AIRE-1", False)
    _set_station_policy(engine, "RESP-4", True, NOW + timedelta(days=30))
    with engine.begin() as conn:
        conn.execute(
            text(
                "insert into respira_control.source_publication_policy "
                "(source_code, is_public, reason, updated_by) "
                "values ('unknown_airbyte', false, 'not ours', 'a@b.c')"
            )
        )
        # Gold rows for ids the snapshot does not know, or knows by another code.
        conn.execute(text(f"insert into {GOLD}.inference_results values (77)"))
        conn.execute(
            text(f"update {GOLD}.stations set station_code = 'OLD-3' where id = 3")
        )
    _snapshot(engine)

    reasons = {h.station_id: h.reason for h in _compare(engine).hidden}

    assert reasons == {
        1: HIDDEN_PRIVATE_BY_STATION,
        3: HIDDEN_ID_MISMATCH,
        4: HIDDEN_SCHEDULED,
        6: HIDDEN_PRIVATE_BY_SOURCE,
        77: HIDDEN_NOT_IN_SNAPSHOT,
    }


def test_rows_before_publish_from_block(engine):
    _set_station_policy(engine, "NEW-6", True, DEFAULT_PUBLISH_FROM)
    _set_station_policy(engine, "MIX-5", True, NOW - timedelta(hours=10))
    _load(engine, dry_run=False)
    with engine.begin() as conn:
        conn.execute(
            text(
                f"insert into {GOLD}.station_inference_features values "
                "(5, :early), (5, :late)"
            ),
            {"early": NOW - timedelta(hours=20), "late": NOW},
        )
    _snapshot(engine)

    comparison = _compare(engine)

    assert comparison.hidden == ()
    assert len(comparison.early_readings) == 1
    early = comparison.early_readings[0]
    assert (early.station_code, early.station_id) == ("MIX-5", 5)
    # 48 hourly readings ending at NOW; NOW - 47 h .. NOW - 11 h are early.
    assert early.rows == {"station_inference_features": 1, "station_readings_gold": 37}
    assert comparison.is_blocking
    assert not _compare(engine, accepted_codes=["MIX-5"]).is_blocking


def test_published_station_missing_from_gold_is_reported_not_blocking(engine):
    _set_station_policy(engine, "NEW-6", True, DEFAULT_PUBLISH_FROM)
    _load(engine, dry_run=False)
    with engine.begin() as conn:
        conn.execute(text(f"delete from {GOLD}.stations where id = 2"))
    _snapshot(engine)

    comparison = _compare(engine)

    assert comparison.published_missing_from_gold == (("FIUNA-2", 2),)
    # Its readings are still in gold and it is published: nothing hidden.
    assert comparison.hidden == ()
    assert not comparison.is_blocking


def test_policy_change_after_the_snapshot_needs_a_fresh_one(engine):
    _load(engine, dry_run=False)
    _snapshot(engine)
    _set_station_policy(engine, "NEW-6", True, DEFAULT_PUBLISH_FROM)

    with pytest.raises(CutoverCheckError, match="differs from the current"):
        _compare(engine)
    assert _compare(engine, allow_drift=True).hidden[0].station_code == "NEW-6"

    _snapshot(engine)
    assert not _compare(engine).is_blocking


def test_report_names_no_private_station_absent_from_gold(engine):
    _load(engine, dry_run=False)
    with engine.begin() as conn:
        _register(conn, "SECRET-8", 8, ["unknown_airbyte"])
    _snapshot(engine)
    comparison = _compare(engine)
    report = "\n".join(comparison.report_lines(include_codes=True))
    assert "SECRET-8" not in report
    assert "NEW-6 (id 6)" in report  # in gold today, so already public
    # What the Prefect flow logs: ids, never codes.
    logged = "\n".join(comparison.report_lines())
    assert "id 6" in logged
    assert not any(code in logged for code in [*STATIONS, "SECRET-8"])


# --------------------------------------------------------------------------
# respira_private readiness
# --------------------------------------------------------------------------


def _grant_private_reader(engine) -> None:
    with engine.begin() as conn:
        if not _role_exists(conn, PRIVATE_ROLE):
            conn.execute(text(f"create role {PRIVATE_ROLE}"))
        conn.execute(text(f"grant usage on schema {PRIVATE} to {PRIVATE_ROLE}"))
        conn.execute(
            text(f"grant select on all tables in schema {PRIVATE} to {PRIVATE_ROLE}")
        )


def _readiness(engine, role=PRIVATE_ROLE):
    with engine.connect() as conn:
        return check_private_readiness(
            conn, gold_schema=GOLD, private_schema=PRIVATE, private_role=role
        )


def test_private_mirror_of_gold_is_ready(engine):
    _grant_private_reader(engine)
    readiness = _readiness(engine)
    assert readiness.is_ready, readiness.report_lines()
    assert readiness.gold_stations == readiness.private_stations == len(STATIONS)


def test_private_may_have_more_stations_and_readings(engine):
    _grant_private_reader(engine)
    with engine.begin() as conn:
        conn.execute(text(f"insert into {PRIVATE}.stations values (8, 'SECRET-8')"))
        _add_readings(conn, PRIVATE, 8, hours=10)
        _add_readings(conn, PRIVATE, 1, hours=10, start=NOW - timedelta(days=30))
    assert _readiness(engine).is_ready


def test_missing_mismatched_and_lagging_stations_are_not_ready(engine):
    _grant_private_reader(engine)
    with engine.begin() as conn:
        conn.execute(text(f"delete from {PRIVATE}.stations where id = 2"))
        conn.execute(text(f"update {PRIVATE}.stations set id = 30 where id = 3"))
        conn.execute(
            text(
                f"delete from {PRIVATE}.station_readings_gold "
                "where station_id = 4 and date_localtime > :cut"
            ),
            {"cut": NOW - timedelta(hours=5)},
        )

    readiness = _readiness(engine)

    assert not readiness.is_ready
    assert readiness.missing_from_private == (("FIUNA-2", 2),)
    assert readiness.id_mismatches == (("MADES-3", 3),)
    lagging = {lag.station_code: lag for lag in readiness.lagging}
    assert set(lagging) == {"FIUNA-2", "MADES-3", "RESP-4"}
    assert lagging["RESP-4"].gold_rows == 48
    assert lagging["RESP-4"].private_rows == 43
    assert readiness.report_lines()[-1].startswith("result: NOT READY")


def test_private_role_must_exist_and_read(engine):
    readiness = _readiness(engine, role=MISSING_ROLE)
    assert not readiness.is_ready
    assert "does not exist" in readiness.role_problems[0]

    with engine.begin() as conn:
        if not _role_exists(conn, PRIVATE_ROLE):
            conn.execute(text(f"create role {PRIVATE_ROLE}"))
    problems = _readiness(engine).role_problems
    assert any("USAGE" in p for p in problems)
    assert any("station_readings_gold" in p for p in problems)


def test_missing_private_relations_are_not_ready(engine):
    _grant_private_reader(engine)
    with engine.begin() as conn:
        conn.execute(text(f"drop table {PRIVATE}.station_readings_gold"))
    readiness = _readiness(engine)
    assert not readiness.is_ready
    assert "station_readings_gold" in readiness.problems[0]


# --------------------------------------------------------------------------
# The gate as the runbook runs it
# --------------------------------------------------------------------------


class _Settings:
    BACKEND_PRIVATE_DB_ROLE = PRIVATE_ROLE

    def database_dsn(self) -> str:
        return DSN


def _use_test_database(monkeypatch, module) -> None:
    monkeypatch.setattr(module, "get_settings", lambda: _Settings())


class _Project:
    def __init__(self, schema_name):
        self.schema_name = schema_name


def _use_test_schemas(monkeypatch) -> None:
    schemas = {"respira_gold": GOLD, "respira_private": PRIVATE}
    monkeypatch.setattr(
        check_flow, "get_project_config", lambda code: _Project(schemas[code])
    )


def test_cli_exit_codes(engine, monkeypatch, capsys):
    _use_test_database(monkeypatch, check_flow)
    _use_test_schemas(monkeypatch)
    _grant_private_reader(engine)

    assert check_flow._main([]) == 2
    assert "CANNOT CHECK" in capsys.readouterr().err

    _load(engine, dry_run=False)
    _snapshot(engine)
    assert check_flow._main([]) == 1
    captured = capsys.readouterr()
    assert "BLOCKED" in captured.err
    assert "NEW-6" in captured.out

    assert check_flow._main(["--accept", "NEW-6"]) == 0
    assert "PASSED" in capsys.readouterr().out

    with engine.begin() as conn:
        conn.execute(text(f"delete from {PRIVATE}.stations where id = 1"))
    assert check_flow._main(["--accept", "NEW-6"]) == 1
    assert check_flow._main(["--accept", "NEW-6", "--skip-private"]) == 0


def test_flow_report_logs_ids_not_codes(engine, monkeypatch):
    _use_test_database(monkeypatch, check_flow)
    _use_test_schemas(monkeypatch)
    _grant_private_reader(engine)
    _load(engine, dry_run=False)
    _snapshot(engine)
    with engine.begin() as conn:
        conn.execute(text(f"delete from {PRIVATE}.stations where id = 1"))
    lines: list[str] = []

    with pytest.raises(check_flow.CutoverBlockedError):
        check_flow.run_cutover_check(
            gold_project="respira_gold",
            private_project="respira_private",
            run_id=None,
            accepted_codes=None,
            allow_drift=False,
            skip_private=False,
            window_hours=72,
            emit=lines.append,
            include_codes=False,
        )

    logged = "\n".join(lines)
    assert "id 6" in logged and "id 1" in logged
    assert not any(code in logged for code in STATIONS)


def test_the_check_writes_nothing(engine, monkeypatch):
    _use_test_database(monkeypatch, check_flow)
    _use_test_schemas(monkeypatch)
    _grant_private_reader(engine)
    _load(engine, dry_run=False)
    _snapshot(engine)

    def snapshot_state():
        with engine.connect() as conn:
            return [
                conn.execute(text(f"select count(*) from {table}")).scalar_one()
                for table in (
                    "respira_control.station_routing_run",
                    "respira_control.station_routing",
                    "respira_control.station_publication_policy_audit",
                    f"{GOLD}.stations",
                    f"{PRIVATE}.stations",
                )
            ]

    before = snapshot_state()
    check_flow._main(["--accept", "NEW-6"])
    assert snapshot_state() == before
