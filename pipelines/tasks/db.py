from __future__ import annotations

import logging
import re
from pathlib import Path

from sqlalchemy import create_engine
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import SQLAlchemyError

from pipelines.config.projects import ProjectConfig

PIPELINES_ROOT = Path(__file__).resolve().parents[1]
SQL_DIR = PIPELINES_ROOT / "sql"
OPS_AUDIT_SQL = SQL_DIR / "02_ops_audit.sql"
INFERENCE_TABLES_SQL = SQL_DIR / "03_inference_tables.sql"
STATION_OVERRIDES_SQL = SQL_DIR / "04_station_overrides_table.sql"
RESPIRA_CONTROL_SQL = SQL_DIR / "05_respira_control.sql"
RESPIRA_CONTROL_VIEWS_SQL = SQL_DIR / "06_respira_control_views.sql"
STATION_REGISTRY_SEED_SQL = SQL_DIR / "07_station_registry_seed.sql"
RESPIRA_GOLD_BACKEND_GRANTS_SQL = SQL_DIR / "08_respira_gold_backend_grants.sql"
BACKEND_MIGRATION_READS_SQL = SQL_DIR / "09_backend_migration_reads.sql"
logger = logging.getLogger(__name__)
_DOLLAR_QUOTE_RE = re.compile(r"\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$")


def get_engine(settings) -> Engine:
    dsn = (
        settings.database_dsn()
        if hasattr(settings, "database_dsn")
        else settings.DB_DSN
    )
    if not dsn:
        raise ValueError("Database DSN is required.")
    return create_engine(dsn, pool_pre_ping=True)


def _split_sql_statements(sql: str) -> list[str]:
    statements: list[str] = []
    current: list[str] = []
    in_single_quote = False
    in_double_quote = False
    in_line_comment = False
    block_comment_depth = 0
    dollar_quote: str | None = None
    index = 0

    while index < len(sql):
        char = sql[index]
        following = sql[index + 1] if index + 1 < len(sql) else ""

        if in_line_comment:
            current.append(char)
            if char == "\n":
                in_line_comment = False
            index += 1
            continue

        if block_comment_depth:
            if char == "/" and following == "*":
                current.extend((char, following))
                block_comment_depth += 1
                index += 2
                continue
            if char == "*" and following == "/":
                current.extend((char, following))
                block_comment_depth -= 1
                index += 2
                continue
            current.append(char)
            index += 1
            continue

        if dollar_quote is not None:
            if sql.startswith(dollar_quote, index):
                current.append(dollar_quote)
                index += len(dollar_quote)
                dollar_quote = None
            else:
                current.append(char)
                index += 1
            continue

        if in_single_quote:
            current.append(char)
            if char == "'":
                if following == "'":
                    current.append(following)
                    index += 2
                    continue
                in_single_quote = False
            index += 1
            continue

        if in_double_quote:
            current.append(char)
            if char == '"':
                if following == '"':
                    current.append(following)
                    index += 2
                    continue
                in_double_quote = False
            index += 1
            continue

        if char == "-" and following == "-":
            current.extend((char, following))
            in_line_comment = True
            index += 2
            continue

        if char == "/" and following == "*":
            current.extend((char, following))
            block_comment_depth = 1
            index += 2
            continue

        if char == "'":
            current.append(char)
            in_single_quote = True
            index += 1
            continue

        if char == '"':
            current.append(char)
            in_double_quote = True
            index += 1
            continue

        if char == "$":
            match = _DOLLAR_QUOTE_RE.match(sql, index)
            if match is not None:
                dollar_quote = match.group(0)
                current.append(dollar_quote)
                index = match.end()
                continue

        if char == ";":
            statement = "".join(current).strip()
            if statement:
                statements.append(statement)
            current = []
            index += 1
            continue

        current.append(char)
        index += 1

    if in_single_quote or in_double_quote or block_comment_depth or dollar_quote:
        raise ValueError("SQL file contains an unterminated quoted string or comment.")

    statement = "".join(current).strip()
    if statement:
        statements.append(statement)
    return statements


def read_sql_statements(path: str | Path) -> list[str]:
    sql_path = Path(path)
    if not sql_path.exists():
        raise FileNotFoundError(f"SQL file not found: {sql_path}")

    sql = sql_path.read_text(encoding="utf-8")
    return _split_sql_statements(sql)


def execute_sql_file_on_connection(connection: Connection, path: str | Path) -> None:
    for statement in read_sql_statements(path):
        connection.exec_driver_sql(statement)


def execute_sql_file(engine: Engine, path: str) -> None:
    statements = read_sql_statements(path)

    with engine.begin() as connection:
        for statement in statements:
            connection.exec_driver_sql(statement)


def execute_statements(engine: Engine, statements: list[str]) -> None:
    with engine.begin() as connection:
        for statement in statements:
            connection.exec_driver_sql(statement)


def ensure_ops_audit_tables(engine: Engine, *, strict: bool = False) -> None:
    try:
        execute_sql_file(engine, str(OPS_AUDIT_SQL))
    except SQLAlchemyError as exc:
        if strict:
            raise
        logger.warning("Unable to ensure ops audit tables: %s", exc)


def _render_sql_template(path: Path, **kwargs: str) -> list[str]:
    sql = path.read_text(encoding="utf-8")
    rendered = sql.format(**kwargs)
    return [stmt.strip() for stmt in rendered.split(";") if stmt.strip()]


def ensure_project_inference_tables(engine: Engine, project: ProjectConfig) -> None:
    # A project without inference has no table names to render, and must not
    # get ML tables (or the schema, which the template also creates) from here.
    if not project.inference_enabled:
        logger.info(
            "Inference disabled for project %s; skipping inference tables",
            project.project_code,
        )
        return

    statements = _render_sql_template(
        INFERENCE_TABLES_SQL,
        schema_name=project.schema_name,
        inference_runs_table=project.inference_runs_table,
        inference_results_table=project.inference_results_table,
    )

    try:
        execute_statements(engine, statements)
    except SQLAlchemyError as exc:
        logger.warning(
            "Unable to ensure inference tables for project %s: %s",
            project.project_code,
            exc,
        )


def ensure_station_overrides_table(engine: Engine, *, backend_role: str) -> None:
    """Provision respira_gold.station_overrides and grant the backend CRUD on it.

    Unlike the two functions above, a failure here is never swallowed: the
    pipeline reads this table through the ``respira_webapp`` dbt source, so a
    bootstrap that could not establish it has not done its job. Logging a
    warning and letting the Prefect flow finish green is exactly the deployment
    gap this provisioning exists to close — the pipeline would be deployed
    against a relation that does not exist.
    """
    _validate_role_name(backend_role, "BACKEND_DB_ROLE")

    sql = STATION_OVERRIDES_SQL.read_text(encoding="utf-8")
    # Rendered with str.format, then split by the dollar-quote-aware splitter:
    # the file contains `do $$ ... $$` blocks, which a naive split on ";" would
    # tear apart mid-body.
    statements = _split_sql_statements(sql.format(backend_role=backend_role))

    try:
        execute_statements(engine, statements)
    except SQLAlchemyError as exc:
        raise RuntimeError(
            "Unable to ensure respira_gold.station_overrides; the pipeline "
            "depends on this table through the respira_webapp dbt source."
        ) from exc


# Unquoted identifiers fold to lower case, so a role name with capitals would
# be granted under a different name than the one pg_roles is checked for. A
# dollar sign is excluded too: the names are rendered inside `do $$ ... $$`
# bodies, where `$$` would close the quote. 63 is PostgreSQL's identifier limit.
_ROLE_NAME_RE = re.compile(r"[a-z_][a-z0-9_]{0,62}")


def _validate_role_name(role: str, setting_name: str) -> str:
    """Reject anything that is not a bare, lower-case SQL identifier.

    Role names are interpolated into GRANT statements rather than bound as
    parameters — PostgreSQL accepts no placeholder for a role — so they are
    checked here instead of trusting the setting.
    """
    if not _ROLE_NAME_RE.fullmatch(role):
        raise ValueError(
            f"{setting_name} must be a bare lower-case SQL identifier, got {role!r}."
        )
    return role


def validate_backend_roles(
    backend_role: str,
    backend_private_role: str,
    migration_role: str | None = None,
) -> None:
    """Check both backend role settings before the bootstrap runs any SQL.

    warehouse_bootstrap calls this first, so a bad setting fails the flow before
    the ops tables or station_overrides are committed, instead of leaving the
    warehouse half bootstrapped when ensure_respira_control rejects it later.
    Whether a role is the bootstrap user itself is checked in the database,
    which is the only place that knows current_user.
    """
    _validate_role_name(backend_role, "BACKEND_DB_ROLE")
    _validate_role_name(backend_private_role, "BACKEND_PRIVATE_DB_ROLE")
    if backend_role == backend_private_role:
        # One role cannot both read respira_private and be kept out of it.
        raise ValueError(
            "BACKEND_DB_ROLE and BACKEND_PRIVATE_DB_ROLE must be different roles, "
            f"both are {backend_role!r}."
        )
    if migration_role is not None:
        _validate_role_name(migration_role, "BACKEND_MIGRATION_DB_ROLE")
        if migration_role in (backend_role, backend_private_role):
            # The migrator's failsafe would refuse every grant the backend
            # roles need, and the backend roles' failsafes the migrator's.
            raise ValueError(
                "BACKEND_MIGRATION_DB_ROLE must differ from BACKEND_DB_ROLE and "
                f"BACKEND_PRIVATE_DB_ROLE, got {migration_role!r}."
            )


def ensure_respira_control(
    engine: Engine, *, backend_role: str, backend_private_role: str
) -> None:
    """Provision respira_control and respira_private and their role grants.

    respira_control holds station identity, publication policies and routing
    snapshots; respira_private is the empty schema the private dbt output is
    built into. Both are owned by the user this runs as. See
    docs/respira-control-contract.md for what each role may do.

    Like ensure_station_overrides_table, a failure is never swallowed: the
    routing and identity steps depend on these relations, and a bootstrap that
    reports success without them, or with the grants half applied, would hide
    exactly the gap it exists to close. The statements run in one transaction,
    so a failure leaves nothing half applied either.
    """
    validate_backend_roles(backend_role, backend_private_role)

    sql = RESPIRA_CONTROL_SQL.read_text(encoding="utf-8")
    # Same rendering as ensure_station_overrides_table: str.format, then the
    # dollar-quote-aware splitter, because the file holds `do $$ ... $$` blocks
    # and function bodies that a naive split on ";" would tear apart.
    statements = _split_sql_statements(
        sql.format(
            backend_role=backend_role,
            backend_private_role=backend_private_role,
        )
    )

    try:
        execute_statements(engine, statements)
    except SQLAlchemyError as exc:
        raise RuntimeError(
            "Unable to ensure respira_control and respira_private; station "
            "identity, publication policy and routing depend on them."
        ) from exc


def ensure_respira_control_views(engine: Engine, *, backend_role: str) -> None:
    """Create or replace the respira_control views and grant the backend SELECT.

    Must run after the respira_control tables exist (ensure_respira_control):
    the views select from them. Like ensure_station_overrides_table, a failure
    raises: both the pipeline and respira-webapp resolve station publication
    through effective_station_policy, so a bootstrap that could not create it
    has left both without a policy.
    """
    _validate_role_name(backend_role, "BACKEND_DB_ROLE")

    sql = RESPIRA_CONTROL_VIEWS_SQL.read_text(encoding="utf-8")
    statements = _split_sql_statements(sql.format(backend_role=backend_role))

    try:
        execute_statements(engine, statements)
    except SQLAlchemyError as exc:
        raise RuntimeError(
            "Unable to create respira_control.effective_station_policy; it "
            "needs the respira_control tables from ensure_respira_control."
        ) from exc


def ensure_station_registry_seed_table(engine: Engine) -> None:
    """Create respira_control.station_id_registry_seed if it is missing.

    Must run after ensure_respira_control, which creates the schema. Raises on
    failure: without the table, the registry sync cannot tell a seeded registry
    from an unseeded one and refuses every project run.
    """
    sql = STATION_REGISTRY_SEED_SQL.read_text(encoding="utf-8")
    try:
        execute_statements(engine, _split_sql_statements(sql))
    except SQLAlchemyError as exc:
        raise RuntimeError(
            "Unable to create respira_control.station_id_registry_seed; it "
            "needs the respira_control schema from ensure_respira_control."
        ) from exc


def ensure_respira_gold_backend_grants(engine: Engine, *, backend_role: str) -> None:
    """Limit the public backend role to the serving relations of respira_gold.

    respira_gold's int_* views and measurements_silver_wide cover every
    station, private ones included; the backend must read only the serving
    relations respira-webapp maps. Revokes the rest, removes the default
    privileges that granted it every new relation, grants SELECT on the
    serving ones, and fails if the outcome still lets the backend read a
    non-serving relation. Must run as the user dbt builds with: default
    privileges are per creating role. Raises on failure, like the other
    grant steps: a bootstrap that reports success with the backend still able
    to read private stations would hide the gap it closes.
    """
    _validate_role_name(backend_role, "BACKEND_DB_ROLE")

    sql = RESPIRA_GOLD_BACKEND_GRANTS_SQL.read_text(encoding="utf-8")
    statements = _split_sql_statements(sql.format(backend_role=backend_role))

    try:
        execute_statements(engine, statements)
    except SQLAlchemyError as exc:
        raise RuntimeError(
            "Unable to limit the backend role to the serving relations of "
            "respira_gold; it may still read private stations through the "
            "internal views."
        ) from exc


def ensure_backend_migration_reads(engine: Engine, *, migration_role: str) -> None:
    """Let the webapp's migration role read the two relations its gate needs.

    respira-webapp's station_code cutover gate (migration 0038) reads
    respira_gold.stations and respira_control.station_id_registry as the role
    Django migrates with, which otherwise owns only django_admin. Grants
    SELECT on those two and USAGE on their schemas, and fails if the outcome
    lets the role read anything else in respira_gold, respira_control or
    respira_private, write there, or create relations. Must run after the
    respira_control tables exist. Skipped with a notice when the role does not
    exist. Raises on failure, like the other grant steps.
    """
    _validate_role_name(migration_role, "BACKEND_MIGRATION_DB_ROLE")

    sql = BACKEND_MIGRATION_READS_SQL.read_text(encoding="utf-8")
    statements = _split_sql_statements(sql.format(migration_role=migration_role))

    try:
        execute_statements(engine, statements)
    except SQLAlchemyError as exc:
        raise RuntimeError(
            "Unable to grant the webapp migration role its reads of "
            "respira_gold.stations and respira_control.station_id_registry, or "
            "it can reach more than those."
        ) from exc
