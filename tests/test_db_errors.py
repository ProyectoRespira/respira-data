"""Database errors from statements that bind station codes must not leak them.

A SQLAlchemy error prints its bound parameters and the driver's message can
quote the offending value; either would carry a private station's code into
Prefect logs and Slack. These run without a database.
"""

from __future__ import annotations

import traceback
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from pipelines.tasks import station_registry as registry_mod
from pipelines.tasks.db_errors import describe_database_error, sanitize_database_errors
from sqlalchemy.exc import DataError, IntegrityError, ResourceClosedError

PRIVATE_CODE = "PRIV-SECRET-42"


class _DriverError(Exception):
    """Stands in for a psycopg error: sqlstate plus a diag with names."""

    sqlstate: str | None = None

    def __init__(self, message, *, sqlstate=None, constraint=None, table=None):
        super().__init__(message)
        self.sqlstate = sqlstate
        self.diag = SimpleNamespace(
            constraint_name=constraint,
            schema_name="respira_control" if table else None,
            table_name=table,
        )


class UniqueViolation(_DriverError):
    pass


class StringDataRightTruncation(_DriverError):
    pass


def _integrity_error() -> IntegrityError:
    return IntegrityError(
        "insert into respira_control.station_catalog (station_code) values (%s)",
        {"station_code": PRIVATE_CODE},
        UniqueViolation(
            "duplicate key value violates unique constraint "
            f'"station_catalog_station_id_key"\nDETAIL: Key ({PRIVATE_CODE}) exists.',
            sqlstate="23505",
            constraint="station_catalog_station_id_key",
            table="station_catalog",
        ),
    )


def _data_error() -> DataError:
    return DataError(
        "insert into respira_control.station_id_registry (station_code) ...",
        {"codes": [PRIVATE_CODE]},
        StringDataRightTruncation(
            f'value too long for type character varying(255): "{PRIVATE_CODE}"',
            sqlstate="22001",
            table="station_id_registry",
        ),
    )


def _assert_sanitized(exc: BaseException) -> None:
    assert PRIVATE_CODE not in str(exc)
    assert exc.__cause__ is None
    assert exc.__context__ is None
    # Whatever Prefect would print: the formatted traceback, chain included.
    rendered = "".join(traceback.format_exception(exc))
    assert PRIVATE_CODE not in rendered


# --------------------------------------------------------------------------
# describe_database_error / sanitize_database_errors
# --------------------------------------------------------------------------


def test_description_keeps_class_sqlstate_constraint_and_relation_only():
    description = describe_database_error(_integrity_error())

    assert description == (
        "UniqueViolation, SQLSTATE 23505, "
        "constraint station_catalog_station_id_key, "
        "relation respira_control.station_catalog"
    )


def test_description_of_a_raw_driver_error_drops_its_message():
    description = describe_database_error(_data_error().orig)

    assert description == (
        "StringDataRightTruncation, SQLSTATE 22001, "
        "relation respira_control.station_id_registry"
    )


def test_description_of_an_error_without_a_driver_error_is_the_class_only():
    assert describe_database_error(ResourceClosedError("closed")) == (
        "ResourceClosedError"
    )


@pytest.mark.parametrize("make_error", [_integrity_error, _data_error])
def test_wrapped_function_raises_a_clean_error_without_chain(make_error):
    @sanitize_database_errors(RuntimeError, "Sync failed")
    def _fails():
        raise make_error()

    with pytest.raises(RuntimeError) as exc_info:
        _fails()

    assert str(exc_info.value).startswith("Sync failed: ")
    _assert_sanitized(exc_info.value)


def test_wrapped_function_passes_other_errors_and_results_through():
    @sanitize_database_errors(RuntimeError, "Sync failed")
    def _refuses():
        raise ValueError("count only")

    @sanitize_database_errors(RuntimeError, "Sync failed")
    def _works():
        return 3

    with pytest.raises(ValueError, match="count only"):
        _refuses()
    assert _works() == 3


# --------------------------------------------------------------------------
# station_registry helpers
# --------------------------------------------------------------------------


def _engine_failing_with(error: Exception) -> MagicMock:
    connection = MagicMock()
    connection.execution_options.return_value = connection
    connection.execute.side_effect = error
    engine = MagicMock()
    engine.connect.return_value.__enter__.return_value = connection
    engine.begin.return_value.__enter__.return_value = connection
    return engine


@pytest.mark.parametrize("make_error", [_integrity_error, _data_error])
@pytest.mark.parametrize(
    "sync",
    [
        registry_mod.sync_station_inventory,
        registry_mod.sync_station_id_registry,
        registry_mod.sync_station_catalog,
    ],
)
def test_registry_and_catalog_syncs_never_leak_bound_codes(sync, make_error):
    engine = _engine_failing_with(make_error())

    with pytest.raises(registry_mod.StationInventoryError) as exc_info:
        sync(engine, schema_name="respira_gold")

    assert "SQLSTATE" in str(exc_info.value)
    _assert_sanitized(exc_info.value)


@pytest.mark.parametrize(
    "call",
    [
        lambda conn: registry_mod.assign_station_ids(conn, [PRIVATE_CODE]),
        lambda conn: registry_mod.sync_station_id_registry_on_connection(
            conn, schema_name="respira_gold"
        ),
        lambda conn: registry_mod.sync_station_catalog_on_connection(
            conn, schema_name="respira_gold"
        ),
        lambda conn: registry_mod.load_station_registry_from_gold(
            conn, schema_name="respira_gold", dry_run=False
        ),
    ],
)
def test_connection_level_helpers_never_leak_bound_codes(call):
    connection = MagicMock()
    connection.execute.side_effect = _data_error()

    with pytest.raises(registry_mod.StationInventoryError) as exc_info:
        call(connection)

    _assert_sanitized(exc_info.value)


def test_refusals_keep_their_own_message():
    connection = MagicMock()
    connection.execute.return_value.scalar.return_value = False

    with pytest.raises(RuntimeError, match="station_registry_initial_load") as exc:
        registry_mod.sync_station_id_registry_on_connection(
            connection, schema_name="respira_gold"
        )

    assert not isinstance(exc.value, registry_mod.StationInventoryError)
