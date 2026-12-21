"""Grants verified by connecting as the real backend roles (DATA 08, #115).

test_respira_control_db.py checks the bootstrap's privilege outcome with
has_*_privilege and attacks its role checks. This file checks behaviour
instead: it creates the two login roles under their production names
(backenduser, backend_private_reader), runs the warehouse bootstrap as a plain
non-superuser owner the way dbtuser runs it, builds respira_private relations
as that owner the way dbt does, and then logs in as each backend role and
tries what it must not be able to do.

* The public credential cannot read, list or create anything in
  respira_private, and cannot write identity, catalog or routing in
  respira_control. It can still do its job: read the effective policy and
  write policies with their audit row.
* The private credential can read respira_private, including relations dbt
  creates or replaces after the bootstrap, and nothing else: no write of any
  kind there, and no access to respira_control.

Skipped unless RESPIRA_PG_TEST_DSN points at a disposable PostgreSQL server
as a superuser. The roles are cluster-wide, so the test skips instead of
touching them if either already exists on that server, and drops them
afterwards.
"""

from __future__ import annotations

import os
import secrets
from collections.abc import Iterator
from dataclasses import dataclass

import pytest
from pipelines.config.settings import RuntimeSettings
from pipelines.tasks import db

DSN = os.environ.get("RESPIRA_PG_TEST_DSN")

pytestmark = pytest.mark.skipif(
    not DSN, reason="RESPIRA_PG_TEST_DSN is not set (needs a disposable PostgreSQL)"
)

if DSN:
    from sqlalchemy import create_engine, text
    from sqlalchemy.engine import make_url
    from sqlalchemy.exc import DBAPIError

PASSWORD = "respira_test"
# The names the bootstrap grants to in every environment (settings defaults).
BACKEND_ROLE = RuntimeSettings.model_fields["BACKEND_DB_ROLE"].default
PRIVATE_ROLE = RuntimeSettings.model_fields["BACKEND_PRIVATE_DB_ROLE"].default
INSUFFICIENT_PRIVILEGE = "42501"


@dataclass
class Live:
    owner: object
    backend: object
    private: object


def _exists(conn, role: str) -> bool:
    return conn.execute(
        text("select exists (select 1 from pg_roles where rolname = :r)"), {"r": role}
    ).scalar_one()


@pytest.fixture(scope="module")
def live() -> Iterator[Live]:
    suffix = secrets.token_hex(4)
    owner_role = f"dbtuser_live_{suffix}"
    database = f"roles_live_{suffix}"
    server_url = make_url(DSN)
    server = create_engine(server_url, isolation_level="AUTOCOMMIT")
    with server.connect() as conn:
        taken = [r for r in (BACKEND_ROLE, PRIVATE_ROLE) if _exists(conn, r)]
        if taken:
            server.dispose()
            pytest.skip(f"roles already exist on this server: {', '.join(taken)}")
        # A plain login owner, like dbtuser: no superuser, no CREATEROLE.
        conn.execute(text(f"create role {owner_role} login password '{PASSWORD}'"))
        conn.execute(text(f"create role {BACKEND_ROLE} login password '{PASSWORD}'"))
        conn.execute(text(f"create role {PRIVATE_ROLE} login password '{PASSWORD}'"))
        conn.execute(text(f"create database {database} owner {owner_role}"))

    def engine_as(role: str):
        return create_engine(
            server_url.set(username=role, password=PASSWORD, database=database)
        )

    owner = engine_as(owner_role)
    engines = Live(
        owner=owner, backend=engine_as(BACKEND_ROLE), private=engine_as(PRIVATE_ROLE)
    )
    try:
        with owner.connect() as conn:
            assert not conn.execute(
                text("select rolsuper from pg_roles where rolname = current_user")
            ).scalar_one()

        # The warehouse_bootstrap steps for these schemas, as the owner.
        db.ensure_ops_audit_tables(owner, strict=True)
        db.ensure_respira_control(
            owner, backend_role=BACKEND_ROLE, backend_private_role=PRIVATE_ROLE
        )
        db.ensure_respira_control_views(owner, backend_role=BACKEND_ROLE)
        db.ensure_station_registry_seed_table(owner)

        with owner.begin() as conn:
            # Control data the backend reads.
            conn.execute(
                text(
                    "insert into respira_control.station_id_registry (station_code) "
                    "values ('LIVE-1')"
                )
            )
            conn.execute(
                text(
                    "insert into respira_control.station_catalog (station_code, "
                    "station_id, name, source_codes, is_active, refreshed_at) "
                    "select station_code, station_id, 'Live', "
                    "array['respira_airbyte'], true, now() "
                    "from respira_control.station_id_registry"
                )
            )
            # A relation dbt built before a re-run of the bootstrap.
            conn.execute(
                text(
                    "create table respira_private.stations as "
                    "select 1::bigint as id, 'LIVE-1'::text as station_code, "
                    "-25.3::float8 as latitude"
                )
            )
        # Bootstrap again: it must converge with relations already present.
        db.ensure_respira_control(
            owner, backend_role=BACKEND_ROLE, backend_private_role=PRIVATE_ROLE
        )
        db.ensure_respira_control_views(owner, backend_role=BACKEND_ROLE)

        # What dbt's table materialization does on every later run: build a new
        # relation under a temporary name, swap it in, drop the old one. Only
        # the default privileges set by the bootstrap keep it readable.
        with owner.begin() as conn:
            conn.execute(
                text(
                    "create table respira_private.station_readings_gold__dbt_tmp as "
                    "select 1::bigint as station_id, now() as date_localtime, "
                    "12.5::float8 as pm2_5"
                )
            )
            conn.execute(
                text(
                    "alter table respira_private.station_readings_gold__dbt_tmp "
                    "rename to station_readings_gold"
                )
            )
            conn.execute(
                text(
                    "create view respira_private.v_latest as select * from respira_private.stations"
                )
            )
            conn.execute(text("create sequence respira_private.some_seq"))
        yield engines
    finally:
        for engine in (engines.owner, engines.backend, engines.private):
            engine.dispose()
        with server.connect() as conn:
            conn.execute(text(f"drop database if exists {database} with (force)"))
            for role in (BACKEND_ROLE, PRIVATE_ROLE, owner_role):
                conn.execute(text(f"drop role if exists {role}"))
        server.dispose()


def _denied(engine, sql: str) -> None:
    """Run sql as the engine's role and expect a permission error."""
    with pytest.raises(DBAPIError) as excinfo:
        with engine.begin() as conn:
            conn.execute(text(sql))
    sqlstate = getattr(excinfo.value.orig, "sqlstate", None)
    assert sqlstate == INSUFFICIENT_PRIVILEGE, (sql, sqlstate, excinfo.value.orig)


def _allowed(engine, sql: str, params: dict | None = None):
    with engine.begin() as conn:
        result = conn.execute(text(sql), params or {})
        return result.all() if result.returns_rows else None


# ---------------------------------------------------------------------------
# Public credential (backenduser)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "select * from respira_private.stations",
        "select * from respira_private.station_readings_gold",
        "select * from respira_private.v_latest",
        "select nextval('respira_private.some_seq')",
        "create table respira_private.mine (x int)",
    ],
)
def test_public_credential_cannot_reach_respira_private(live, sql):
    _denied(live.backend, sql)


def test_public_credential_cannot_even_list_respira_private(live):
    rows = _allowed(
        live.backend,
        "select count(*) from information_schema.tables "
        "where table_schema = 'respira_private'",
    )
    assert rows == [(0,)]


@pytest.mark.parametrize(
    "sql",
    [
        "insert into respira_control.station_id_registry (station_code) values ('X')",
        "update respira_control.station_id_registry set retired_at = now()",
        "update respira_control.station_catalog set name = 'X'",
        "delete from respira_control.station_catalog",
        "insert into respira_control.station_routing_run (run_id, mode, "
        "public_count, private_count, default_private_count) "
        "values ('x', 'report', 0, 0, 0)",
        "truncate respira_control.station_routing",
        "select nextval('respira_control.station_id_seq')",
        "select setval('respira_control.station_publication_policy_audit_id_seq', 1)",
        "select * from respira_control.station_id_registry_seed",
        "create table respira_control.mine (x int)",
        "create or replace view respira_control.effective_station_policy as select 1",
    ],
)
def test_public_credential_cannot_write_control_identity_or_routing(live, sql):
    _denied(live.backend, sql)


def test_public_credential_reads_the_policy_and_writes_policies(live):
    rows = _allowed(
        live.backend,
        "select station_code, is_public, decision_source "
        "from respira_control.effective_station_policy",
    )
    assert rows == [("LIVE-1", False, "default")]
    with live.backend.begin() as conn:
        conn.execute(
            text(
                "insert into respira_control.station_publication_policy "
                "(station_code, is_public, publish_from, reason, updated_by) "
                "values ('LIVE-1', true, now(), 'live test', 'admin@example.test')"
            )
        )
        conn.execute(
            text(
                "insert into respira_control.station_publication_policy_audit "
                "(scope, target_code, new_is_public, reason, actor) "
                "values ('station', 'LIVE-1', true, 'live test', 'admin@example.test')"
            )
        )
    assert _allowed(
        live.backend,
        "select is_public from respira_control.effective_station_policy",
    ) == [(True,)]
    # The audit is append-only: the backend may insert, never rewrite.
    _denied(
        live.backend, "delete from respira_control.station_publication_policy_audit"
    )
    _denied(
        live.backend,
        "update respira_control.station_publication_policy_audit set reason = 'x'",
    )


# ---------------------------------------------------------------------------
# Private credential (backend_private_reader)
# ---------------------------------------------------------------------------


def test_private_credential_reads_respira_private_old_and_new_relations(live):
    assert _allowed(live.private, "select id from respira_private.stations") == [(1,)]
    assert _allowed(
        live.private, "select station_id from respira_private.station_readings_gold"
    ) == [(1,)]
    assert _allowed(live.private, "select id from respira_private.v_latest") == [(1,)]


@pytest.mark.parametrize(
    "sql",
    [
        "insert into respira_private.stations values (2, 'X', 0)",
        "update respira_private.stations set latitude = 0",
        "delete from respira_private.stations",
        "truncate respira_private.station_readings_gold",
        "insert into respira_private.station_readings_gold values (2, now(), 1)",
        "alter table respira_private.stations add column y int",
        "drop table respira_private.stations",
        "create table respira_private.mine (x int)",
        "select nextval('respira_private.some_seq')",
        "lock table respira_private.stations in exclusive mode",
    ],
)
def test_private_credential_cannot_write(live, sql):
    _denied(live.private, sql)


@pytest.mark.parametrize(
    "sql",
    [
        "select * from respira_control.effective_station_policy",
        "select * from respira_control.station_publication_policy",
        "select * from respira_control.station_routing",
        "select * from respira_control.station_id_registry",
        "insert into respira_control.station_publication_policy (station_code, "
        "is_public, reason, updated_by) values ('X', false, 'r', 'u')",
        "select nextval('respira_control.station_id_seq')",
        "create table respira_control.mine (x int)",
        "select * from ops.station_reconciliation_failure",
    ],
)
def test_private_credential_cannot_reach_control_or_ops(live, sql):
    _denied(live.private, sql)


def test_neither_credential_can_read_ops(live):
    _denied(live.backend, "select * from ops.station_reconciliation_failure")
