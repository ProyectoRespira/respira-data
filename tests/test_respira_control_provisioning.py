"""Contract and bootstrap tests for respira_control and respira_private.

respira_control is shared with the respira-webapp backend (station identity,
publication policies, routing snapshots) and respira_private holds the dbt
output with private stations. What matters enough to pin down here:

* The tables the backend writes match what Django's schema editor emits for
  the models in docs/respira-control-contract.md, down to constraint and index
  names.
* The grants follow the role table of the contract: the backend administers
  policies but cannot modify catalog, registry or routing, the public
  credential gets nothing on respira_private, and the private credential gets
  SELECT on respira_private and nothing else.
* Immutability is enforced by triggers, not only by grants.
* A failure fails the bootstrap.

The grants and triggers are exercised against a real PostgreSQL when the
change is verified; these tests guard the file and its wiring.
"""

from __future__ import annotations

import logging
import re
from pathlib import Path

import pytest
from pipelines.config.settings import RuntimeSettings
from pipelines.flows import warehouse_bootstrap as warehouse_bootstrap_flow
from pipelines.tasks import db

REPO_ROOT = Path(__file__).resolve().parents[1]
SQL_PATH = REPO_ROOT / "pipelines/sql/05_respira_control.sql"


def _rendered_sql(
    backend_role: str = "backenduser",
    backend_private_role: str = "backend_private_reader",
) -> str:
    return SQL_PATH.read_text(encoding="utf-8").format(
        backend_role=backend_role, backend_private_role=backend_private_role
    )


def _executable(sql: str) -> str:
    """The SQL without its line comments, so rationale text cannot match."""
    return "\n".join(
        line for line in sql.splitlines() if not line.strip().startswith("--")
    )


def _normalized(sql: str) -> str:
    return re.sub(r"\s+", " ", _executable(sql)).strip()


def _do_block_granting_to(role: str) -> str:
    statements = db._split_sql_statements(_rendered_sql())
    blocks = [
        stmt
        for stmt in statements
        if "do $$" in stmt and f"rolname = '{role}') then" in stmt
    ]
    assert len(blocks) == 1, f"expected one grant block for {role}"
    return _normalized(blocks[0])


def test_respira_control_sql_creates_every_contract_relation():
    sql = _executable(_rendered_sql())

    assert "create schema if not exists respira_control;" in sql
    assert "create schema if not exists respira_private;" in sql
    assert (
        "create sequence if not exists respira_control.station_id_seq as bigint;" in sql
    )
    for table in (
        "station_id_registry",
        "station_catalog",
        "source_publication_policy",
        "station_publication_policy",
        "station_publication_policy_audit",
        "station_routing_run",
        "station_routing",
    ):
        assert f"create table if not exists respira_control.{table} (" in sql

    # The view belongs to DATA 03; this file only grants on it if it exists.
    assert "create view" not in sql.lower()
    assert "create or replace view" not in sql.lower()


def test_registry_and_catalog_follow_the_contract():
    sql = _normalized(_rendered_sql())

    assert (
        "station_id bigint not null default "
        "nextval('respira_control.station_id_seq')" in sql
    )
    assert "first_seen_at timestamptz not null default now()" in sql
    assert "retired_at timestamptz null" in sql
    assert "constraint station_id_registry_pkey primary key (station_code)" in sql
    assert "constraint station_id_registry_station_id_key unique (station_id)" in sql

    assert "source_codes text[] not null" in sql
    assert "constraint station_catalog_station_id_key unique (station_id)" in sql
    # "equals registry" is enforced, not just documented.
    assert (
        "foreign key (station_code, station_id) references "
        "respira_control.station_id_registry (station_code, station_id)" in sql
    )
    # No coordinates: sensitive for private stations and unused by webapp.
    catalog = sql.split("create table if not exists respira_control.station_catalog")[
        1
    ].split(");")[0]
    assert "latitude" not in catalog
    assert "longitude" not in catalog


def test_policy_tables_match_the_django_models():
    """Column types, defaults and names as `manage.py sqlmigrate` emits them."""
    sql = _normalized(_rendered_sql())

    for table, key in (
        ("source_publication_policy", "source_code varchar(64)"),
        ("station_publication_policy", "station_code varchar(255)"),
    ):
        assert f"{key} not null primary key" in sql
        body = sql.split(f"create table if not exists respira_control.{table} (")[
            1
        ].split(");")[0]
        assert "is_public boolean default false not null" in body
        assert "publish_from timestamptz null" in body
        assert "reason text not null" in body
        assert "updated_by varchar(254) not null" in body
        assert "updated_at timestamptz default current_timestamp not null" in body
        assert (
            f"constraint {table}_publish_from_required "
            "check ((not is_public or publish_from is not null))" in body
        )
        assert (
            f"constraint {table}_reason_not_blank check (length(trim(reason)) > 0)"
            in body
        )

    # Django's implicit varchar_pattern_ops index for a varchar primary key;
    # the hash is derived from the unqualified table and column names.
    assert "source_publication_policy_source_code_840d5280_like" in sql
    assert "station_publication_policy_station_code_985ba7bb_like" in sql

    # No foreign key from a policy to the catalog or to Django tables.
    for table in ("source_publication_policy", "station_publication_policy"):
        body = sql.split(f"create table if not exists respira_control.{table} (")[
            1
        ].split(");")[0]
        assert "references" not in body


def test_audit_table_matches_the_django_model():
    sql = _normalized(_rendered_sql())
    body = sql.split(
        "create table if not exists respira_control.station_publication_policy_audit ("
    )[1].split(");")[0]

    assert "id bigint not null primary key generated by default as identity" in body
    assert "scope varchar(16) not null" in body
    assert "target_code varchar(255) not null" in body
    for column in ("previous_is_public", "new_is_public"):
        assert f"{column} boolean null" in body
    for column in ("previous_publish_from", "new_publish_from"):
        assert f"{column} timestamptz null" in body
    assert "actor varchar(254) not null" in body
    assert "changed_at timestamptz default current_timestamp not null" in body
    assert (
        "constraint station_publication_policy_audit_scope_valid "
        "check (scope in ('station', 'source'))" in body
    )
    assert "references" not in body
    # Django caps index names at 30 characters.
    assert "create index if not exists policy_audit_target_idx" in sql
    assert len("policy_audit_target_idx") <= 30


def test_routing_tables_follow_the_contract():
    sql = _normalized(_rendered_sql())

    assert "constraint station_routing_run_pkey primary key (run_id)" in sql
    assert "check (mode in ('report', 'enforce'))" in sql
    assert "applied_at timestamptz null" in sql
    assert "constraint station_routing_pkey primary key (run_id, station_code)" in sql
    assert (
        "foreign key (run_id) references respira_control.station_routing_run (run_id)"
        in sql
    )
    assert "check (decision_source in ('station', 'source', 'default'))" in sql


def test_immutability_is_enforced_by_triggers():
    sql = _normalized(_rendered_sql())

    # Audit and routing: no UPDATE or DELETE, and no TRUNCATE (which bypasses
    # row triggers).
    for table in ("station_publication_policy_audit", "station_routing"):
        assert (
            f"before update or delete on respira_control.{table} for each row "
            "execute function respira_control.reject_append_only_change()" in sql
        )
        assert (
            f"before truncate on respira_control.{table} for each statement "
            "execute function respira_control.reject_append_only_change()" in sql
        )

    # A run may only gain applied_at, once.
    assert (
        "before update or delete on respira_control.station_routing_run "
        "for each row execute function respira_control.guard_station_routing_run()"
        in sql
    )
    assert "if old.applied_at is not null then" in sql
    assert "if new.applied_at is null then" in sql
    # ...and only an enforce run: gold is never reconciled to a report run.
    assert "if old.mode is distinct from 'enforce' then" in sql
    # The constraint is added outside create table, so an existing table
    # gets it too, and validated, so stored violations fail the bootstrap.
    assert (
        "add constraint station_routing_run_applied_only_enforce "
        "check (applied_at is null or mode = 'enforce') not valid" in sql
    )
    assert "validate constraint station_routing_run_applied_only_enforce" in sql
    assert (
        "(to_jsonb(new) - 'applied_at') is distinct from "
        "(to_jsonb(old) - 'applied_at')" in sql
    )

    # Registry mappings are permanent.
    assert (
        "before update or delete on respira_control.station_id_registry "
        "for each row execute function respira_control.guard_station_id_registry()"
        in sql
    )

    # Triggers are created only when missing, so re-runs are no-ops.
    assert sql.count("from pg_trigger where tgname =") == 7


def test_backend_role_administers_policies_but_not_catalog_registry_or_routing():
    block = _do_block_granting_to("backenduser")

    assert "grant usage on schema respira_control to backenduser" in block
    assert "revoke create on schema respira_control from backenduser" in block
    for table in (
        "station_id_registry",
        "station_catalog",
        "station_routing_run",
        "station_routing",
    ):
        assert f"revoke all on respira_control.{table} from backenduser" in block
        assert f"grant select on respira_control.{table} to backenduser" in block
    for table in ("source_publication_policy", "station_publication_policy"):
        assert (
            "grant select, insert, update, delete "
            f"on respira_control.{table} to backenduser" in block
        )
    assert (
        "grant select, insert "
        "on respira_control.station_publication_policy_audit to backenduser" in block
    )
    assert (
        "grant usage on sequence "
        "respira_control.station_publication_policy_audit_id_seq to backenduser"
        in block
    )
    # Never on the registry's sequence: new ids come only from the pipeline.
    assert "revoke all on sequence respira_control.station_id_seq" in block
    assert "on sequence respira_control.station_id_seq to" not in block

    # The view is granted when it exists, so a later run converges.
    assert (
        "if to_regclass('respira_control.effective_station_policy') is not null"
        in block
    )

    # Nothing on respira_private.
    assert "revoke all on schema respira_private from backenduser" in block
    assert "revoke all on all tables in schema respira_private from backenduser" in (
        block
    )
    assert (
        "to backenduser"
        not in block.split("revoke all on schema respira_private")[1].split("else")[0]
    )
    assert "grant create" not in block


def test_private_role_only_reads_respira_private():
    block = _do_block_granting_to("backend_private_reader")

    grants = re.findall(r"grant [^;]+;", block)
    assert grants == [
        "grant usage on schema respira_private to backend_private_reader;",
        "grant select on all tables in schema respira_private "
        "to backend_private_reader;",
        "grant select on tables to backend_private_reader;",
    ]
    # The last one is the default privilege, so dbt's rebuilt tables stay
    # readable.
    assert (
        "alter default privileges in schema respira_private "
        "grant select on tables to backend_private_reader" in block
    )
    assert "revoke all on schema respira_control from backend_private_reader" in block
    assert (
        "revoke all on all tables in schema respira_control "
        "from backend_private_reader" in block
    )


def test_roles_that_are_members_of_each_other_fail_the_bootstrap():
    sql = _normalized(_rendered_sql())

    assert (
        "pg_has_role(to_regrole('backenduser'), "
        "to_regrole('backend_private_reader'), 'MEMBER')" in sql
    )
    assert (
        "pg_has_role(to_regrole('backend_private_reader'), "
        "to_regrole('backenduser'), 'MEMBER')" in sql
    )
    assert "raise exception using message = 'Roles backenduser and" in sql


def test_roles_that_are_the_bootstrap_user_or_its_members_fail_the_bootstrap():
    sql = _normalized(_rendered_sql())

    # The revokes would strip the pipeline's own privileges.
    assert (
        "if 'backenduser' = current_user or 'backend_private_reader' = current_user"
        in sql
    )
    # Membership in the owner would hand over respira_private (or write access).
    assert "pg_has_role(to_regrole('backenduser'), current_user, 'MEMBER')" in sql
    assert (
        "pg_has_role(to_regrole('backend_private_reader'), current_user, 'MEMBER')"
        in sql
    )
    # Superusers get their own check and message.
    assert "and rolsuper" in sql
    assert "is a superuser" in sql


def test_bootstrap_verifies_the_outcome_after_the_grants():
    statements = db._split_sql_statements(_rendered_sql())
    # The verification must run after both grant blocks, or it would check the
    # state before the revokes.
    last_grant = max(
        i
        for i, stmt in enumerate(statements)
        if "alter default privileges in schema respira_private" in stmt
    )
    checks = [
        i
        for i, stmt in enumerate(statements)
        if "pg_has_role(to_regrole('backenduser'), r.oid, 'MEMBER')" in stmt
    ]
    assert len(checks) == 1
    assert checks[0] > last_grant

    check = _normalized(statements[checks[0]])
    # Every role each credential can act as, not only the role itself.
    assert "pg_has_role(to_regrole('backend_private_reader'), r.oid, 'MEMBER')" in check
    assert "'INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER'" in check
    assert "has_any_column_privilege" in check
    assert "'respira_control.station_id_seq', 'USAGE, SELECT, UPDATE'" in check


def test_missing_roles_are_reported_not_silent():
    sql = _rendered_sql(backend_role="someone", backend_private_role="someone_else")

    assert "Role someone not found; skipping respira_control grants." in sql
    assert "Role someone_else not found; skipping respira_private grants." in sql


def test_respira_control_sql_contains_no_percent_sign_anywhere():
    """Not one percent sign in the file -- comments included.

    Same regression as station_overrides: psycopg scans the statement text,
    comments included, for its own placeholders and rejects the statement
    before PostgreSQL sees it. psql does not, so only the driver path shows it.
    """
    raw = SQL_PATH.read_text(encoding="utf-8")
    assert "%" not in raw
    assert "%" not in _rendered_sql()


def test_respira_control_sql_has_no_stray_format_placeholders():
    """The file goes through str.format: braces other than the roles break it."""
    raw = SQL_PATH.read_text(encoding="utf-8")
    placeholders = set(re.findall(r"\{([^{}]*)\}", raw))
    assert placeholders == {"backend_role", "backend_private_role"}
    rendered = _rendered_sql()
    assert "{" not in rendered
    assert "}" not in rendered


def test_respira_control_sql_contains_no_data():
    """Structure only: no station or source codes, no policy rows."""
    sql = _executable(_rendered_sql()).lower()

    assert "insert into" not in sql
    assert "copy " not in sql
    assert "setval" not in sql
    for source_code in (
        "respira_airbyte",
        "fiuna_airbyte",
        "airelibre_airbyte",
        "mades_open_airbyte",
    ):
        assert source_code not in sql


def test_respira_control_sql_is_fully_qualified():
    sql = _executable(_rendered_sql())

    for match in re.finditer(r"create table if not exists (\S+)", sql):
        assert match.group(1).startswith("respira_control.")
    for match in re.finditer(r"create index if not exists \S+\s+on (\S+)", sql):
        assert match.group(1).startswith("respira_control.")
    for match in re.finditer(r"create or replace function (\S+)\(", sql):
        assert match.group(1).startswith("respira_control.")


def test_respira_control_sql_splits_into_executable_statements(tmp_path):
    sql_path = tmp_path / "rendered.sql"
    sql_path.write_text(_rendered_sql(), encoding="utf-8")

    statements = db.read_sql_statements(sql_path)

    dollar_quoted = [stmt for stmt in statements if "$$" in stmt]
    # 3 functions + 4 trigger blocks + the applied-only-enforce
    # constraint + 3 role blocks + the outcome check.
    assert len(dollar_quoted) == 12
    for stmt in dollar_quoted:
        assert stmt.count("$$") == 2
        assert stmt.rstrip().endswith("$$")


def test_ensure_respira_control_executes_the_rendered_statements(monkeypatch):
    captured: dict[str, object] = {}

    def _capture(engine, statements):
        captured["engine"] = engine
        captured["statements"] = statements

    monkeypatch.setattr(db, "execute_statements", _capture)

    engine = object()
    db.ensure_respira_control(
        engine, backend_role="role_a", backend_private_role="role_b"
    )

    assert captured["engine"] is engine
    statements = captured["statements"]
    joined = "\n".join(statements)
    assert "respira_control.station_id_registry" in joined
    assert "role_a" in joined
    assert "role_b" in joined
    assert "{backend_role}" not in joined
    assert "{backend_private_role}" not in joined


def test_ensure_respira_control_propagates_failures(monkeypatch):
    expected_error = db.SQLAlchemyError("respira_control DDL failed")

    def _raise(_engine, _statements):
        raise expected_error

    monkeypatch.setattr(db, "execute_statements", _raise)

    with pytest.raises(RuntimeError) as excinfo:
        db.ensure_respira_control(
            object(),
            backend_role="backenduser",
            backend_private_role="backend_private_reader",
        )

    assert excinfo.value.__cause__ is expected_error
    assert "respira_control" in str(excinfo.value)


@pytest.mark.parametrize(
    "bad_role",
    [
        "backenduser; drop table x",
        "back enduser",
        "",
        '"quoted"',
        "1role",
        "BackendUser",
        "role$$",
        "r" * 64,
    ],
)
@pytest.mark.parametrize("which", ["backend_role", "backend_private_role"])
def test_ensure_respira_control_rejects_unsafe_role_names(bad_role, which):
    roles = {"backend_role": "backenduser", "backend_private_role": "private_reader"}
    roles[which] = bad_role
    with pytest.raises(ValueError):
        db.ensure_respira_control(object(), **roles)


@pytest.mark.parametrize(
    ("backend_role", "backend_private_role"),
    [("BackendUser", "backend_private_reader"), ("backenduser", "private$$")],
)
def test_warehouse_bootstrap_validates_roles_before_any_ddl(
    monkeypatch, backend_role, backend_private_role
):
    calls: list[str] = []
    _patch_bootstrap(monkeypatch, calls)
    monkeypatch.setattr(
        warehouse_bootstrap_flow,
        "ensure_respira_control",
        lambda _engine, **_kwargs: calls.append("respira_control"),
    )

    class _Settings:
        BACKEND_DB_ROLE = backend_role
        BACKEND_PRIVATE_DB_ROLE = backend_private_role
        BACKEND_MIGRATION_DB_ROLE = "django_migrator"

    monkeypatch.setattr(warehouse_bootstrap_flow, "get_settings", _Settings)

    with pytest.raises(ValueError):
        _run_bootstrap()

    # Nothing ran: no engine, no ops tables, no station_overrides.
    assert calls == []


def test_ensure_respira_control_rejects_the_same_role_twice():
    with pytest.raises(ValueError, match="must be different"):
        db.ensure_respira_control(
            object(), backend_role="backenduser", backend_private_role="backenduser"
        )


def test_backend_private_role_setting_defaults(monkeypatch):
    monkeypatch.delenv("BACKEND_PRIVATE_DB_ROLE", raising=False)
    settings = RuntimeSettings(_env_file=None)
    assert settings.BACKEND_PRIVATE_DB_ROLE == "backend_private_reader"
    assert settings.BACKEND_PRIVATE_DB_ROLE != settings.BACKEND_DB_ROLE


def _run_bootstrap() -> None:
    # Called through .fn so the test exercises the bootstrap wiring without
    # starting a Prefect flow run (and its ephemeral API server).
    flow_fn = warehouse_bootstrap_flow.warehouse_bootstrap
    getattr(flow_fn, "fn", flow_fn)()


def _patch_bootstrap(monkeypatch, calls: list[str]):
    monkeypatch.setattr(
        warehouse_bootstrap_flow,
        "get_run_logger",
        lambda: logging.getLogger("warehouse_bootstrap_test"),
    )

    class _Engine:
        def dispose(self):
            calls.append("dispose")

    monkeypatch.setattr(
        warehouse_bootstrap_flow, "get_engine", lambda _settings: _Engine()
    )
    monkeypatch.setattr(warehouse_bootstrap_flow, "list_project_configs", lambda: [])
    monkeypatch.setattr(
        warehouse_bootstrap_flow,
        "ensure_ops_audit_tables",
        lambda _engine, **_kwargs: calls.append("ops"),
    )
    monkeypatch.setattr(
        warehouse_bootstrap_flow,
        "ensure_station_overrides_table",
        lambda _engine, **_kwargs: calls.append("station_overrides"),
    )
    # Steps later changes add after respira_control (DATA 03 views, registry
    # seed table); stubbed so this test only exercises the bootstrap wiring.
    for name in (
        "ensure_respira_control_views",
        "ensure_station_registry_seed_table",
        "ensure_respira_gold_backend_grants",
        "ensure_backend_migration_reads",
    ):
        if hasattr(warehouse_bootstrap_flow, name):
            monkeypatch.setattr(
                warehouse_bootstrap_flow,
                name,
                lambda _engine, _n=name, **_kwargs: calls.append(_n),
            )


def test_warehouse_bootstrap_provisions_respira_control(monkeypatch):
    calls: list[str] = []
    _patch_bootstrap(monkeypatch, calls)
    captured: dict[str, object] = {}

    def _ensure(_engine, *, backend_role, backend_private_role):
        calls.append("respira_control")
        captured["backend_role"] = backend_role
        captured["backend_private_role"] = backend_private_role

    monkeypatch.setattr(warehouse_bootstrap_flow, "ensure_respira_control", _ensure)

    _run_bootstrap()

    assert calls.index("ops") < calls.index("respira_control")
    assert captured["backend_role"]
    assert captured["backend_private_role"]
    assert captured["backend_role"] != captured["backend_private_role"]


def test_warehouse_bootstrap_fails_when_respira_control_cannot_be_provisioned(
    monkeypatch,
):
    calls: list[str] = []
    _patch_bootstrap(monkeypatch, calls)

    def _raise(_engine, **_kwargs):
        raise RuntimeError("respira_control DDL failed")

    monkeypatch.setattr(warehouse_bootstrap_flow, "ensure_respira_control", _raise)

    with pytest.raises(RuntimeError):
        _run_bootstrap()

    assert calls[-1] == "dispose"
