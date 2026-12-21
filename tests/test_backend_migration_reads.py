"""The webapp's migration role reads two relations and nothing else.

respira-webapp's station_code cutover gate (migration 0038) reads
respira_gold.stations and respira_control.station_id_registry as the role
Django migrates with (django_migrator in Demo and prod), which owns only
django_admin. pipelines/sql/09_backend_migration_reads.sql (warehouse_bootstrap)
and the grant_migration_select post-hook on stations give it SELECT on those
two, and the bootstrap fails if it can reach more.

The static tests pin the hook and the role checks. The PostgreSQL tests run
the bootstrap as a non-superuser owner, simulate dbt rebuilding stations, and
log in as the migrator to try what it must and must not do. They need
RESPIRA_PG_TEST_DSN (disposable server, superuser) and skip if the migrator
role already exists there.
"""

from __future__ import annotations

import os
import re
import secrets
import types
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
import yaml
from pipelines.config.settings import RuntimeSettings
from pipelines.tasks import db

REPO_ROOT = Path(__file__).resolve().parents[1]
HOOK_MACRO = REPO_ROOT / "dbt" / "macros" / "grant_migration_select.sql"
DSN = os.environ.get("RESPIRA_PG_TEST_DSN")
MIGRATION_ROLE = RuntimeSettings.model_fields["BACKEND_MIGRATION_DB_ROLE"].default
BACKEND_ROLE = RuntimeSettings.model_fields["BACKEND_DB_ROLE"].default
PRIVATE_ROLE = RuntimeSettings.model_fields["BACKEND_PRIVATE_DB_ROLE"].default
PASSWORD = "respira_test"
INSUFFICIENT_PRIVILEGE = "42501"


# ---------------------------------------------------------------------------
# Static
# ---------------------------------------------------------------------------


def test_only_stations_carries_the_migration_hook():
    project = yaml.safe_load(
        (REPO_ROOT / "dbt" / "dbt_project.yml").read_text(encoding="utf-8")
    )
    gold = project["models"]["respira_data"]["projects"]["respira_gold"]["gold"]
    hooked = {
        name
        for name, config in gold.items()
        if isinstance(config, dict)
        and "grant_migration_select()" in str(config.get("+post-hook", ""))
    }
    assert hooked == {"stations"}
    # The backend's own grant stays on stations next to it.
    assert "grant_backend_select()" in str(gold["stations"]["+post-hook"])


def _render_hook(this: str, env: dict[str, str] | None = None) -> str:
    import jinja2

    def raise_compiler_error(message: str) -> None:
        raise ValueError(message)

    # Renders SQL, not HTML: nothing is escaped.
    environment = jinja2.Environment(
        autoescape=jinja2.select_autoescape(default_for_string=False, default=False)
    )
    environment.globals.update(
        {
            "env_var": lambda key, default=None: (env or {}).get(key, default),
            "modules": types.SimpleNamespace(re=re),
            "exceptions": types.SimpleNamespace(
                raise_compiler_error=raise_compiler_error
            ),
            "this": this,
        }
    )
    module = environment.from_string(HOOK_MACRO.read_text(encoding="utf-8")).module
    return str(module.grant_migration_select())


def test_hook_grants_the_configured_role_and_rejects_anything_else():
    assert (
        f"grant select on respira_gold.stations to {MIGRATION_ROLE};"
        in _render_hook("respira_gold.stations")
    )
    assert "to migrator_demo;" in _render_hook(
        "respira_gold.stations", {"BACKEND_MIGRATION_DB_ROLE": "migrator_demo"}
    )
    with pytest.raises(ValueError, match="BACKEND_MIGRATION_DB_ROLE"):
        _render_hook("respira_gold.stations", {"BACKEND_MIGRATION_DB_ROLE": "x; drop"})


def test_migration_role_must_be_a_plain_identifier_distinct_from_the_backend():
    db.validate_backend_roles(BACKEND_ROLE, PRIVATE_ROLE, MIGRATION_ROLE)
    with pytest.raises(ValueError, match="BACKEND_MIGRATION_DB_ROLE"):
        db.validate_backend_roles(BACKEND_ROLE, PRIVATE_ROLE, "Django-Migrator")
    for clash in (BACKEND_ROLE, PRIVATE_ROLE):
        with pytest.raises(ValueError, match="must differ"):
            db.validate_backend_roles(BACKEND_ROLE, PRIVATE_ROLE, clash)
    with pytest.raises(ValueError, match="BACKEND_MIGRATION_DB_ROLE"):
        db.ensure_backend_migration_reads(None, migration_role="x; drop")


def test_bootstrap_sql_has_only_the_role_placeholder():
    sql = db.BACKEND_MIGRATION_READS_SQL.read_text(encoding="utf-8")
    assert "%" not in sql
    assert set(re.findall(r"\{([^}]*)\}", sql)) == {"migration_role"}


# ---------------------------------------------------------------------------
# PostgreSQL: log in as the migrator
# ---------------------------------------------------------------------------

needs_pg = pytest.mark.skipif(
    not DSN, reason="RESPIRA_PG_TEST_DSN is not set (needs a disposable PostgreSQL)"
)


@dataclass
class Live:
    owner: object
    migrator: object


def _exists(conn, role: str) -> bool:
    from sqlalchemy import text

    return conn.execute(
        text("select exists (select 1 from pg_roles where rolname = :r)"), {"r": role}
    ).scalar_one()


def _build_gold(owner) -> None:
    """respira_gold as dbt leaves it: serving tables and internal views."""
    from sqlalchemy import text

    with owner.begin() as conn:
        conn.execute(text("create schema if not exists respira_gold"))
        conn.execute(
            text(
                "create table respira_gold.stations as "
                "select 1::bigint as id, 'LIVE-1'::text as station_code, "
                "'Live'::text as name"
            )
        )
        conn.execute(
            text(
                "create view respira_gold.int_station_catalog as "
                "select 1::bigint as station_id, 'PRIV-SECRET'::text as station_code"
            )
        )
        conn.execute(
            text(
                "create table respira_gold.station_readings_gold as "
                "select 1::bigint as station_id, now() as date_localtime"
            )
        )
        conn.execute(
            text(
                "create table respira_private.stations as "
                "select 1::bigint as id, 'PRIV-SECRET'::text as station_code"
            )
        )
        conn.execute(
            text(
                "insert into respira_control.station_id_registry (station_code) "
                "values ('LIVE-1')"
            )
        )


@pytest.fixture(scope="module")
def live() -> Iterator[Live]:
    from sqlalchemy import create_engine, text
    from sqlalchemy.engine import make_url

    suffix = secrets.token_hex(4)
    owner_role = f"dbtuser_migr_{suffix}"
    database = f"migr_reads_{suffix}"
    server_url = make_url(DSN)
    server = create_engine(server_url, isolation_level="AUTOCOMMIT")
    with server.connect() as conn:
        if _exists(conn, MIGRATION_ROLE):
            server.dispose()
            pytest.skip(f"role {MIGRATION_ROLE} already exists on this server")
        conn.execute(text(f"create role {owner_role} login password '{PASSWORD}'"))
        conn.execute(text(f"create role {MIGRATION_ROLE} login password '{PASSWORD}'"))
        conn.execute(text(f"create database {database} owner {owner_role}"))

    def engine_as(role: str):
        return create_engine(
            server_url.set(username=role, password=PASSWORD, database=database)
        )

    owner = engine_as(owner_role)
    migrator = engine_as(MIGRATION_ROLE)
    try:
        # The warehouse_bootstrap steps for these schemas, as a plain owner.
        # The backend roles do not exist here: their blocks are skipped.
        db.ensure_ops_audit_tables(owner, strict=True)
        db.ensure_respira_control(
            owner, backend_role=BACKEND_ROLE, backend_private_role=PRIVATE_ROLE
        )
        db.ensure_respira_control_views(owner, backend_role=BACKEND_ROLE)
        db.ensure_station_registry_seed_table(owner)
        _build_gold(owner)
        db.ensure_backend_migration_reads(owner, migration_role=MIGRATION_ROLE)
        # A second run converges.
        db.ensure_backend_migration_reads(owner, migration_role=MIGRATION_ROLE)
        yield Live(owner=owner, migrator=migrator)
    finally:
        owner.dispose()
        migrator.dispose()
        with server.connect() as conn:
            conn.execute(text(f"drop database if exists {database} with (force)"))
            conn.execute(text(f"drop role if exists {MIGRATION_ROLE}"))
            conn.execute(text(f"drop role if exists {owner_role}"))
        server.dispose()


def _refused(engine, sql: str) -> None:
    from sqlalchemy import text
    from sqlalchemy.exc import DBAPIError

    with pytest.raises(DBAPIError) as excinfo:
        with engine.begin() as conn:
            conn.execute(text(sql))
    orig = excinfo.value.orig
    code = getattr(orig, "sqlstate", None) or getattr(orig, "pgcode", None)
    assert code == INSUFFICIENT_PRIVILEGE, (sql, code, orig)


@needs_pg
def test_migrator_reads_what_the_cutover_gate_reads(live):
    from sqlalchemy import text

    with live.migrator.connect() as conn:
        # Unqualified, as Django resolves the unmanaged Stations model.
        conn.execute(
            text(
                "set search_path = django_admin, respira_gold, respira_control, public"
            )
        )
        assert conn.execute(
            text("select id, station_code, name from stations")
        ).all() == [(1, "LIVE-1", "Live")]
        assert conn.execute(
            text("select station_code from respira_control.station_id_registry")
        ).scalars().all() == ["LIVE-1"]


@needs_pg
@pytest.mark.parametrize(
    "sql",
    [
        "select * from respira_gold.int_station_catalog",
        "select * from respira_gold.station_readings_gold",
        "select * from respira_control.station_catalog",
        "select * from respira_control.station_publication_policy",
        "select * from respira_control.effective_station_policy",
        "select * from respira_private.stations",
        "insert into respira_control.station_id_registry (station_code) values ('X')",
        "update respira_gold.stations set name = 'X'",
        "delete from respira_gold.stations",
        "truncate respira_control.station_id_registry",
        "create table respira_gold.mine (x int)",
        "create table respira_control.mine (x int)",
        "select nextval('respira_control.station_id_seq')",
    ],
)
def test_migrator_reaches_nothing_else(live, sql):
    _refused(live.migrator, sql)


@needs_pg
def test_stations_stays_readable_after_dbt_rebuilds_it(live):
    from sqlalchemy import text

    with live.owner.begin() as conn:
        conn.execute(
            text(
                "create table respira_gold.stations__dbt_tmp as "
                "select 2::bigint as id, 'LIVE-2'::text as station_code, "
                "'Rebuilt'::text as name"
            )
        )
        conn.execute(text("alter table respira_gold.stations rename to stations__bak"))
        conn.execute(
            text("alter table respira_gold.stations__dbt_tmp rename to stations")
        )
        conn.exec_driver_sql(_render_hook("respira_gold.stations"))
        conn.execute(text("drop table respira_gold.stations__bak"))

    with live.migrator.connect() as conn:
        assert conn.execute(
            text("select name from respira_gold.stations")
        ).scalars().all() == ["Rebuilt"]


@needs_pg
@pytest.mark.parametrize(
    "grant",
    [
        "grant select on respira_gold.int_station_catalog to {role}",
        "grant usage on schema respira_private to {role}; "
        "grant select on respira_private.stations to {role}",
        "grant create on schema respira_gold to public",
    ],
)
def test_bootstrap_fails_when_the_migrator_can_reach_more(live, grant):
    from sqlalchemy import text

    with live.owner.begin() as conn:
        for statement in grant.format(role=MIGRATION_ROLE).split("; "):
            conn.execute(text(statement))
    try:
        with pytest.raises(RuntimeError, match="migration role"):
            db.ensure_backend_migration_reads(live.owner, migration_role=MIGRATION_ROLE)
    finally:
        with live.owner.begin() as conn:
            conn.execute(
                text(
                    "revoke all on respira_gold.int_station_catalog from "
                    f"{MIGRATION_ROLE}"
                )
            )
            conn.execute(
                text(
                    "revoke insert on respira_control.station_id_registry from "
                    f"{MIGRATION_ROLE}"
                )
            )
            conn.execute(
                text(f"revoke all on respira_private.stations from {MIGRATION_ROLE}")
            )
            conn.execute(
                text(f"revoke usage on schema respira_private from {MIGRATION_ROLE}")
            )
            conn.execute(text("revoke create on schema respira_gold from public"))
        db.ensure_backend_migration_reads(live.owner, migration_role=MIGRATION_ROLE)


@needs_pg
def test_a_write_granted_by_hand_on_its_relations_is_undone(live):
    from sqlalchemy import text

    with live.owner.begin() as conn:
        conn.execute(
            text(
                f"grant insert on respira_control.station_id_registry to {MIGRATION_ROLE}"
            )
        )
        conn.execute(text(f"grant update on respira_gold.stations to {MIGRATION_ROLE}"))
    db.ensure_backend_migration_reads(live.owner, migration_role=MIGRATION_ROLE)
    _refused(
        live.migrator,
        "insert into respira_control.station_id_registry (station_code) values ('X')",
    )
    _refused(live.migrator, "update respira_gold.stations set name = 'X'")


@needs_pg
def test_a_missing_role_is_skipped(live):
    db.ensure_backend_migration_reads(live.owner, migration_role="no_such_migrator")
