"""The public backend role reads only respira_gold's serving relations (DATA 08).

respira_gold also holds int_* views and measurements_silver_wide, which cover
every station, private ones included, and run with the pipeline's
privileges. respira-iac gave backenduser SELECT on all of respira_gold plus
default privileges for every relation dbt recreates, so the public credential
could read a private station's metadata and readings through them.
pipelines/sql/08_respira_gold_backend_grants.sql (warehouse_bootstrap) and the
grant_backend_select post-hook (dbt_project.yml) narrow that to the serving
relations respira-webapp maps.

The static tests pin that the SQL, the dbt hooks and the webapp's list agree.
The PostgreSQL tests reproduce the Demo grants, run the bootstrap as a
non-superuser owner, simulate dbt rebuilding views and tables, and log in as
backenduser to try every relation in the schema. They need RESPIRA_PG_TEST_DSN
(disposable server, superuser) and skip if backenduser already exists there.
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
from pipelines.config.projects import get_project_config
from pipelines.config.settings import RuntimeSettings
from pipelines.tasks import db

REPO_ROOT = Path(__file__).resolve().parents[1]
GRANTS_SQL = REPO_ROOT / "pipelines" / "sql" / "08_respira_gold_backend_grants.sql"
HOOK_MACRO = REPO_ROOT / "dbt" / "macros" / "grant_backend_select.sql"
DSN = os.environ.get("RESPIRA_PG_TEST_DSN")
BACKEND_ROLE = RuntimeSettings.model_fields["BACKEND_DB_ROLE"].default
PASSWORD = "respira_test"

# respira-webapp's gold models (backend/api/tests_schema_ownership.py
# GOLD_MODELS, plus WRITABLE_GOLD_TABLES).
WEBAPP_READS = {
    "regions",
    "stations",
    "station_readings_gold",
    "region_readings_gold",
    "inference_runs",
    "inference_results",
}
WEBAPP_WRITES = {"station_overrides"}
# Built by dbt (recreated, so they need the post-hook); the inference tables
# are created once by 03_inference_tables.sql.
DBT_SERVING = {"regions", "stations", "station_readings_gold", "region_readings_gold"}


# ---------------------------------------------------------------------------
# Static: the three lists agree
# ---------------------------------------------------------------------------


def _sql_array(sql: str, marker: str) -> set[str]:
    block = sql[sql.index(marker) + len(marker) :]
    block = block[: block.index("]")]
    return set(re.findall(r"'([a-z_]+)'", block))


def test_bootstrap_serving_list_is_what_the_webapp_reads():
    sql = GRANTS_SQL.read_text(encoding="utf-8")
    assert _sql_array(sql, "serving text[] := array[") == WEBAPP_READS
    assert (
        _sql_array(sql, "and not (c.relname = any (array[")
        == WEBAPP_READS | WEBAPP_WRITES
    )


def test_bootstrap_sql_renders_and_has_no_psycopg_placeholder():
    sql = GRANTS_SQL.read_text(encoding="utf-8")
    assert "%" not in sql
    rendered = sql.format(backend_role="backenduser")
    assert "{" not in rendered
    assert len(db._split_sql_statements(rendered)) == 2


def test_dbt_hooks_cover_exactly_the_dbt_built_serving_models():
    project = yaml.safe_load(
        (REPO_ROOT / "dbt" / "dbt_project.yml").read_text(encoding="utf-8")
    )
    gold = project["models"]["respira_data"]["projects"]["respira_gold"]["gold"]
    hooked = {
        name
        for name, config in gold.items()
        if isinstance(config, dict)
        and "grant_backend_select()" in str(config.get("+post-hook", ""))
    }
    assert hooked == DBT_SERVING
    for name in DBT_SERVING:
        assert (
            REPO_ROOT / f"dbt/models/projects/respira_gold/gold/{name}.sql"
        ).exists()
    project_config = get_project_config("respira_gold")
    inference_tables = {
        project_config.inference_runs_table.split(".")[1],
        project_config.inference_results_table.split(".")[1],
    }
    assert WEBAPP_READS == DBT_SERVING | inference_tables


def _render_hook(this: str, env: dict[str, str] | None = None) -> str:
    import jinja2

    def raise_compiler_error(message: str) -> None:
        raise ValueError(message)

    environment = jinja2.Environment()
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
    return str(module.grant_backend_select())


def test_hook_grants_the_configured_role_and_rejects_anything_else():
    assert "grant select on respira_gold.stations to backenduser;" in _render_hook(
        "respira_gold.stations"
    )
    assert "to backend_demo;" in _render_hook(
        "respira_gold.stations", {"BACKEND_DB_ROLE": "backend_demo"}
    )
    with pytest.raises(ValueError, match="BACKEND_DB_ROLE"):
        _render_hook("respira_gold.stations", {"BACKEND_DB_ROLE": "x; drop"})


# ---------------------------------------------------------------------------
# PostgreSQL: log in as backenduser
# ---------------------------------------------------------------------------

needs_pg = pytest.mark.skipif(
    not DSN, reason="RESPIRA_PG_TEST_DSN is not set (needs a disposable PostgreSQL)"
)
INSUFFICIENT_PRIVILEGE = "42501"
# Non-serving relations as dbt builds them in respira_gold: views over every
# station, and a table.
INTERNAL = {
    "int_station_catalog": "view",
    "int_air_quality_stations": "view",
    "int_station_id_map": "view",
    "int_station_hourly_aqi": "view",
    "measurements_silver_wide": "view",
    "station_inference_features": "table",
}


@dataclass
class Gold:
    admin: object
    owner: object
    backend: object
    owner_role: str


def _create_relation(conn, name: str, kind: str) -> None:
    from sqlalchemy import text

    body = "select 1::bigint as station_id, 'PRIV-SECRET'::text as station_code"
    conn.execute(text(f"create {kind} respira_gold.{name} as {body}"))


def _dbt_rebuild_table(conn, name: str) -> None:
    """dbt's table materialization: build aside, swap, drop, post-hook."""
    from sqlalchemy import text

    conn.execute(
        text(
            f"create table respira_gold.{name}__dbt_tmp as "
            "select 2::bigint as id, 'PUB'::text as station_code"
        )
    )
    conn.execute(text(f"alter table respira_gold.{name} rename to {name}__dbt_backup"))
    conn.execute(text(f"alter table respira_gold.{name}__dbt_tmp rename to {name}"))
    conn.exec_driver_sql(_render_hook(f"respira_gold.{name}"))
    conn.execute(text(f"drop table respira_gold.{name}__dbt_backup"))


@pytest.fixture(scope="module")
def gold() -> Iterator[Gold]:
    from sqlalchemy import create_engine, text
    from sqlalchemy.engine import make_url

    suffix = secrets.token_hex(4)
    owner_role = f"dbtuser_gold_{suffix}"
    database = f"gold_grants_{suffix}"
    server_url = make_url(DSN)
    server = create_engine(server_url, isolation_level="AUTOCOMMIT")
    with server.connect() as conn:
        if conn.execute(
            text("select exists (select 1 from pg_roles where rolname = :r)"),
            {"r": BACKEND_ROLE},
        ).scalar_one():
            server.dispose()
            pytest.skip(f"role {BACKEND_ROLE} already exists on this server")
        conn.execute(text(f"create role {owner_role} login password '{PASSWORD}'"))
        conn.execute(text(f"create role {BACKEND_ROLE} login password '{PASSWORD}'"))
        conn.execute(text(f"create database {database} owner {owner_role}"))

    def engine_as(role: str):
        return create_engine(
            server_url.set(username=role, password=PASSWORD, database=database)
        )

    admin = create_engine(
        server_url.set(database=database), isolation_level="AUTOCOMMIT"
    )
    env = Gold(
        admin=admin,
        owner=engine_as(owner_role),
        backend=engine_as(BACKEND_ROLE),
        owner_role=owner_role,
    )
    try:
        with env.owner.begin() as conn:
            conn.execute(text("create schema respira_gold"))
        # What respira-iac's dbtuser_permissions.sql grants in Demo today.
        with admin.connect() as conn:
            conn.execute(text(f"grant usage on schema respira_gold to {BACKEND_ROLE}"))
            conn.execute(
                text(
                    f"alter default privileges for role {owner_role} in schema "
                    f"respira_gold grant select on tables to {BACKEND_ROLE}"
                )
            )
        # Gold as dbt and the bootstrap leave it.
        db.ensure_project_inference_tables(
            env.owner, get_project_config("respira_gold")
        )
        db.ensure_station_overrides_table(env.owner, backend_role=BACKEND_ROLE)
        with env.owner.begin() as conn:
            for name in DBT_SERVING:
                _create_relation(conn, name, "table")
            for name, kind in INTERNAL.items():
                _create_relation(conn, name, kind)
        with admin.connect() as conn:
            conn.execute(
                text(
                    f"grant select on all tables in schema respira_gold "
                    f"to {BACKEND_ROLE}"
                )
            )
        yield env
    finally:
        for engine in (env.owner, env.backend, admin):
            engine.dispose()
        with server.connect() as conn:
            conn.execute(text(f"drop database if exists {database} with (force)"))
            for role in (BACKEND_ROLE, owner_role):
                conn.execute(text(f"drop role if exists {role}"))
        server.dispose()


def _readable(engine, relation: str) -> bool:
    from sqlalchemy import text
    from sqlalchemy.exc import DBAPIError

    try:
        with engine.connect() as conn:
            conn.execute(text(f"select * from respira_gold.{relation} limit 1"))
    except DBAPIError as exc:
        assert getattr(exc.orig, "sqlstate", None) == INSUFFICIENT_PRIVILEGE, exc
        return False
    return True


def _relations(gold: Gold) -> set[str]:
    from sqlalchemy import text

    with gold.owner.connect() as conn:
        return set(
            conn.execute(
                text(
                    "select c.relname from pg_class c join pg_namespace n "
                    "on n.oid = c.relnamespace where n.nspname = 'respira_gold' "
                    "and c.relkind in ('r', 'p', 'v', 'm', 'f')"
                )
            ).scalars()
        )


@needs_pg
def test_demo_grants_expose_internal_views_before_the_fix(gold):
    # The finding: as granted today, the public credential reads them.
    assert _readable(gold.backend, "int_station_catalog")
    assert _readable(gold.backend, "measurements_silver_wide")


@needs_pg
def test_after_bootstrap_backend_reads_only_serving_relations(gold):
    from sqlalchemy import text

    db.ensure_respira_gold_backend_grants(gold.owner, backend_role=BACKEND_ROLE)
    db.ensure_respira_gold_backend_grants(gold.owner, backend_role=BACKEND_ROLE)

    allowed = WEBAPP_READS | WEBAPP_WRITES
    relations = _relations(gold)
    assert set(INTERNAL) <= relations
    for relation in sorted(relations):
        assert _readable(gold.backend, relation) == (relation in allowed), relation
    with gold.owner.connect() as conn:
        assert (
            conn.execute(
                text(
                    "select count(*) from pg_default_acl "
                    "where defaclnamespace = 'respira_gold'::regnamespace"
                )
            ).scalar_one()
            == 0
        )


@needs_pg
def test_relations_dbt_rebuilds_stay_as_they_should(gold):
    from sqlalchemy import text

    db.ensure_respira_gold_backend_grants(gold.owner, backend_role=BACKEND_ROLE)
    with gold.owner.begin() as conn:
        # A view dbt recreates, and one it creates for the first time.
        conn.execute(text("drop view respira_gold.int_station_catalog"))
        _create_relation(conn, "int_station_catalog", "view")
        _create_relation(conn, "int_published_stations", "view")
        # Serving tables swapped in with the post-hook, in one transaction.
        _dbt_rebuild_table(conn, "stations")
        _dbt_rebuild_table(conn, "regions")

    assert not _readable(gold.backend, "int_station_catalog")
    assert not _readable(gold.backend, "int_published_stations")
    assert _readable(gold.backend, "stations")
    assert _readable(gold.backend, "regions")


@needs_pg
def test_bootstrap_fails_when_backend_can_act_as_a_gold_reader(gold):
    from sqlalchemy import text

    reader = f"gold_reader_{secrets.token_hex(3)}"
    with gold.admin.connect() as conn:
        conn.execute(text(f"create role {reader}"))
        conn.execute(text(f"grant usage on schema respira_gold to {reader}"))
        conn.execute(
            text(f"grant select on respira_gold.int_station_id_map to {reader}")
        )
        conn.execute(text(f"grant {reader} to {BACKEND_ROLE}"))
    try:
        with pytest.raises(RuntimeError) as excinfo:
            db.ensure_respira_gold_backend_grants(gold.owner, backend_role=BACKEND_ROLE)
        assert "int_station_id_map" in str(excinfo.value.__cause__)
    finally:
        with gold.admin.connect() as conn:
            conn.execute(text(f"revoke {reader} from {BACKEND_ROLE}"))
            conn.execute(text(f"drop owned by {reader}"))
            conn.execute(text(f"drop role {reader}"))
    db.ensure_respira_gold_backend_grants(gold.owner, backend_role=BACKEND_ROLE)


@needs_pg
def test_bootstrap_without_the_role_or_schema_is_a_no_op(gold):
    db.ensure_respira_gold_backend_grants(gold.owner, backend_role="absent_backend")
