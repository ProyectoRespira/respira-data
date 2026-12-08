"""Run 05_respira_control.sql against a real PostgreSQL and attack its grants.

The string tests in test_respira_control_provisioning.py pin the SQL text;
these check what the database actually does with it: that the bootstrap
refuses every way the public credential could reach respira_private, or the
private one could write, including routes a revoke cannot undo (membership
usable only through SET ROLE, column privileges, predefined roles,
superuser).

Skipped unless RESPIRA_PG_TEST_DSN points at a disposable PostgreSQL server
as a superuser, e.g.

    docker run -d --rm --name respira-pg-test -e POSTGRES_PASSWORD=x \\
        -e POSTGRES_USER=su -p 55432:5432 postgres:16
    RESPIRA_PG_TEST_DSN=postgresql+psycopg://su:x@localhost:55432/postgres \\
        pytest tests/test_respira_control_db.py

Each test creates its own database and roles (with a random suffix) and drops
them afterwards.
"""

from __future__ import annotations

import os
import secrets
from collections.abc import Iterator
from dataclasses import dataclass, field

import pytest
from pipelines.tasks import db

DSN = os.environ.get("RESPIRA_PG_TEST_DSN")

pytestmark = pytest.mark.skipif(
    not DSN, reason="RESPIRA_PG_TEST_DSN is not set (needs a disposable PostgreSQL)"
)

if DSN:
    from sqlalchemy import create_engine, text
    from sqlalchemy.engine import make_url

PASSWORD = "respira_test"


@dataclass
class Warehouse:
    suffix: str
    admin: object  # superuser engine on the test database, autocommit
    owner: object  # the bootstrap user's engine
    owner_role: str
    backend_role: str
    private_role: str
    server_version: int
    extra_roles: list[str] = field(default_factory=list)

    def su(self, sql: str) -> None:
        with self.admin.connect() as conn:
            conn.execute(text(sql))

    def as_owner(self, sql: str) -> None:
        with self.owner.begin() as conn:
            conn.execute(text(sql))

    def role(self, name: str) -> str:
        full = f"{name}_{self.suffix}"
        self.su(f"create role {full}")
        self.extra_roles.append(full)
        return full

    def bootstrap(
        self, backend_role: str | None = None, private_role: str | None = None
    ):
        db.ensure_respira_control(
            self.owner,
            backend_role=backend_role or self.backend_role,
            backend_private_role=private_role or self.private_role,
        )

    def bootstrap_fails(self, match: str) -> None:
        with pytest.raises(RuntimeError) as excinfo:
            self.bootstrap()
        assert match in str(excinfo.value.__cause__)


@pytest.fixture
def warehouse() -> Iterator[Warehouse]:
    suffix = secrets.token_hex(4)
    server_url = make_url(DSN)
    server = create_engine(server_url, isolation_level="AUTOCOMMIT")
    owner_role = f"rc_owner_{suffix}"
    backend_role = f"rc_backend_{suffix}"
    private_role = f"rc_private_{suffix}"
    database = f"rc_test_{suffix}"

    with server.connect() as conn:
        version = conn.execute(text("show server_version_num")).scalar_one()
        conn.execute(text(f"create role {owner_role} login password '{PASSWORD}'"))
        conn.execute(text(f"create role {backend_role} login password '{PASSWORD}'"))
        conn.execute(text(f"create role {private_role} login password '{PASSWORD}'"))
        conn.execute(text(f"create database {database}"))
        conn.execute(text(f"grant create on database {database} to {owner_role}"))

    admin = create_engine(
        server_url.set(database=database), isolation_level="AUTOCOMMIT"
    )
    owner = create_engine(
        server_url.set(username=owner_role, password=PASSWORD, database=database)
    )
    wh = Warehouse(
        suffix=suffix,
        admin=admin,
        owner=owner,
        owner_role=owner_role,
        backend_role=backend_role,
        private_role=private_role,
        server_version=int(version),
    )
    try:
        yield wh
    finally:
        owner.dispose()
        admin.dispose()
        with server.connect() as conn:
            conn.execute(text(f"drop database if exists {database} with (force)"))
            for role in [*wh.extra_roles, backend_role, private_role, owner_role]:
                conn.execute(text(f"drop role if exists {role}"))
        server.dispose()


def _needs_pg16(wh: Warehouse) -> None:
    if wh.server_version < 160000:
        pytest.skip("GRANT ... WITH INHERIT FALSE needs PostgreSQL 16")


def _set_role_only(wh: Warehouse, granted: str, member: str) -> None:
    """Make `member` able to SET ROLE to `granted` without inheriting from it."""
    if wh.server_version >= 160000:
        wh.su(f"grant {granted} to {member} with inherit false")
    else:
        wh.su(f"alter role {member} noinherit")
        wh.su(f"grant {granted} to {member}")


# ---------------------------------------------------------------------------
# The happy path
# ---------------------------------------------------------------------------


def test_bootstrap_applies_the_contract_and_reruns(warehouse):
    wh = warehouse
    wh.bootstrap()
    wh.as_owner("create table respira_private.readings (x int)")
    wh.bootstrap()  # re-run with a relation in respira_private

    with wh.admin.connect() as conn:

        def has(sql: str) -> bool:
            return conn.execute(text(f"select {sql}")).scalar_one()

        b, p = wh.backend_role, wh.private_role
        assert has(f"has_table_privilege('{p}', 'respira_private.readings', 'SELECT')")
        assert not has(
            f"has_table_privilege('{p}', 'respira_private.readings', 'INSERT')"
        )
        assert not has(f"has_schema_privilege('{b}', 'respira_private', 'USAGE')")
        assert not has(f"has_schema_privilege('{p}', 'respira_control', 'USAGE')")
        assert has(
            f"has_table_privilege('{b}', "
            "'respira_control.station_publication_policy', 'INSERT')"
        )
        assert not has(
            f"has_table_privilege('{b}', 'respira_control.station_id_registry', 'INSERT')"
        )


def test_bootstrap_without_the_backend_roles_still_succeeds(warehouse):
    # Local and CI databases have no backend roles: grants are skipped.
    warehouse.bootstrap(
        backend_role=f"absent_{warehouse.suffix}",
        private_role=f"absent_private_{warehouse.suffix}",
    )


# ---------------------------------------------------------------------------
# Misconfigured roles, caught before the grants
# ---------------------------------------------------------------------------


def test_superuser_backend_role_fails(warehouse):
    warehouse.su(f"alter role {warehouse.backend_role} superuser")
    warehouse.bootstrap_fails("is a superuser")


def test_superuser_private_role_fails(warehouse):
    warehouse.su(f"alter role {warehouse.private_role} superuser")
    warehouse.bootstrap_fails("is a superuser")


def test_backend_role_equal_to_the_bootstrap_user_fails(warehouse):
    with pytest.raises(RuntimeError) as excinfo:
        warehouse.bootstrap(backend_role=warehouse.owner_role)
    assert "must not name the user running the bootstrap" in str(
        excinfo.value.__cause__
    )


@pytest.mark.parametrize("set_role_only", [False, True])
def test_backend_role_member_of_the_owner_fails(warehouse, set_role_only):
    if set_role_only:
        _set_role_only(warehouse, warehouse.owner_role, warehouse.backend_role)
    else:
        warehouse.su(f"grant {warehouse.owner_role} to {warehouse.backend_role}")
    warehouse.bootstrap_fails("which owns respira_private")


def test_private_role_member_of_the_owner_fails(warehouse):
    _set_role_only(warehouse, warehouse.owner_role, warehouse.private_role)
    warehouse.bootstrap_fails("would be able to write")


# ---------------------------------------------------------------------------
# Access through a third role, caught by the outcome check
# ---------------------------------------------------------------------------


PUBLIC_DENIED = "can reach respira_private or write the registry"
PRIVATE_DENIED = "can do more than read respira_private"


@pytest.mark.parametrize("set_role_only", [False, True])
def test_public_role_reading_private_through_another_role_fails(
    warehouse, set_role_only
):
    wh = warehouse
    wh.bootstrap()
    wh.as_owner("create table respira_private.readings (x int)")
    analytics = wh.role("analytics")
    wh.as_owner(f"grant usage on schema respira_private to {analytics}")
    wh.as_owner(f"grant select on respira_private.readings to {analytics}")
    if set_role_only:
        _set_role_only(wh, analytics, wh.backend_role)
    else:
        wh.su(f"grant {analytics} to {wh.backend_role}")
    wh.bootstrap_fails(PUBLIC_DENIED)


def test_public_role_with_pg_read_all_data_fails(warehouse):
    warehouse.su(f"grant pg_read_all_data to {warehouse.backend_role}")
    warehouse.bootstrap_fails(PUBLIC_DENIED)


@pytest.mark.parametrize(
    "grant",
    [
        "insert on respira_control.station_id_registry",
        "update (name) on respira_control.station_catalog",
        "references (run_id) on respira_control.station_routing_run",
        "trigger on respira_control.station_routing",
        "usage on sequence respira_control.station_id_seq",
    ],
)
def test_public_role_writing_control_through_another_role_fails(warehouse, grant):
    wh = warehouse
    wh.bootstrap()
    writer = wh.role("writer")
    wh.as_owner(f"grant usage on schema respira_control to {writer}")
    wh.as_owner(f"grant {grant} to {writer}")
    _set_role_only(wh, writer, wh.backend_role)
    wh.bootstrap_fails(PUBLIC_DENIED)


@pytest.mark.parametrize(
    "grant",
    [
        "insert on respira_private.readings",
        "insert (x) on respira_private.readings",
        "update (x) on respira_private.readings",
        "references (x) on respira_private.readings",
        "trigger on respira_private.readings",
        "truncate on respira_private.readings",
        "usage on sequence respira_private.readings_seq",
    ],
)
def test_private_role_writing_through_another_role_fails(warehouse, grant):
    wh = warehouse
    wh.bootstrap()
    wh.as_owner("create table respira_private.readings (x int primary key)")
    wh.as_owner("create sequence respira_private.readings_seq")
    writer = wh.role("writer")
    wh.as_owner(f"grant usage on schema respira_private to {writer}")
    wh.as_owner(f"grant {grant} to {writer}")
    _set_role_only(wh, writer, wh.private_role)
    wh.bootstrap_fails(PRIVATE_DENIED)


def test_private_role_with_pg_write_all_data_fails(warehouse):
    warehouse.bootstrap()
    warehouse.as_owner("create table respira_private.readings (x int)")
    warehouse.su(f"grant pg_write_all_data to {warehouse.private_role}")
    warehouse.bootstrap_fails(PRIVATE_DENIED)


def test_private_role_reaching_control_through_another_role_fails(warehouse):
    wh = warehouse
    wh.bootstrap()
    reader = wh.role("reader")
    wh.as_owner(f"grant usage on schema respira_control to {reader}")
    _set_role_only(wh, reader, wh.private_role)
    wh.bootstrap_fails(PRIVATE_DENIED)


def test_set_role_bypass_is_real_without_the_check(warehouse):
    """The route the outcome check closes does exist in PostgreSQL."""
    _needs_pg16(warehouse)
    wh = warehouse
    wh.bootstrap()
    wh.as_owner("create table respira_private.readings (x int)")
    wh.as_owner("insert into respira_private.readings values (1)")
    analytics = wh.role("analytics")
    wh.as_owner(f"grant usage on schema respira_private to {analytics}")
    wh.as_owner(f"grant select on respira_private.readings to {analytics}")
    wh.su(f"grant {analytics} to {wh.backend_role} with inherit false")

    backend = create_engine(
        make_url(DSN).set(
            username=wh.backend_role, password=PASSWORD, database=wh.admin.url.database
        )
    )
    try:
        with backend.connect() as conn:
            assert not conn.execute(
                text("select has_schema_privilege('respira_private', 'USAGE')")
            ).scalar_one()
            conn.execute(text(f"set role {analytics}"))
            assert (
                conn.execute(
                    text("select count(*) from respira_private.readings")
                ).scalar_one()
                == 1
            )
    finally:
        backend.dispose()
    wh.bootstrap_fails(PUBLIC_DENIED)


# ---------------------------------------------------------------------------
# Routing runs: only an enforce run is ever applied
# ---------------------------------------------------------------------------

_INSERT_RUN = (
    "insert into respira_control.station_routing_run "
    "(run_id, mode, public_count, private_count, default_private_count{extra}) "
    "values ('{run_id}', '{mode}', 0, 0, 0{extra_value})"
)


def _insert_run(wh: Warehouse, run_id: str, mode: str, applied: bool = False) -> None:
    wh.as_owner(
        _INSERT_RUN.format(
            run_id=run_id,
            mode=mode,
            extra=", applied_at" if applied else "",
            extra_value=", now()" if applied else "",
        )
    )


def test_only_enforce_runs_can_be_applied(warehouse):
    wh = warehouse
    wh.bootstrap()
    _insert_run(wh, "report-1", "report")
    _insert_run(wh, "enforce-1", "enforce")

    with pytest.raises(Exception, match="is a report run"):
        wh.as_owner(
            "update respira_control.station_routing_run set applied_at = now() "
            "where run_id = 'report-1'"
        )
    wh.as_owner(
        "update respira_control.station_routing_run set applied_at = now() "
        "where run_id = 'enforce-1'"
    )
    with pytest.raises(Exception, match="station_routing_run_applied_only_enforce"):
        _insert_run(wh, "report-2", "report", applied=True)


def test_constraint_is_added_to_an_existing_table(warehouse):
    wh = warehouse
    wh.bootstrap()
    wh.as_owner(
        "alter table respira_control.station_routing_run "
        "drop constraint station_routing_run_applied_only_enforce"
    )
    wh.bootstrap()
    with pytest.raises(Exception, match="station_routing_run_applied_only_enforce"):
        _insert_run(wh, "report-2", "report", applied=True)


def test_stored_violation_fails_the_bootstrap(warehouse):
    wh = warehouse
    wh.bootstrap()
    wh.as_owner(
        "alter table respira_control.station_routing_run "
        "drop constraint station_routing_run_applied_only_enforce"
    )
    _insert_run(wh, "report-applied", "report", applied=True)
    wh.bootstrap_fails("station_routing_run_applied_only_enforce")
