"""Unit tests for the per-run station routing snapshot.

The snapshot gates every project run, so the properties pinned here are the
ones whose failure would publish the wrong stations or leak private ones: what
rejects a snapshot, that a rejected or unreadable snapshot writes nothing, that
a retried flow run keeps its first decision, and that nothing reported to
Prefect names a private station.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pytest
from pipelines.tasks import routing
from pipelines.tasks.routing import (
    RoutingSnapshot,
    RoutingSnapshotError,
    count_decisions,
    resolve_run_id,
    take_routing_snapshot,
    validate_decisions,
)
from sqlalchemy.exc import OperationalError, ProgrammingError

PUBLISH_FROM = datetime(2026, 1, 1, tzinfo=UTC)


def _row(
    code: str,
    station_id: int,
    *,
    is_public: bool = False,
    publish_from: datetime | None = None,
    decision_source: str = "default",
) -> dict:
    return {
        "station_code": code,
        "station_id": station_id,
        "is_public": is_public,
        "publish_from": publish_from,
        "decision_source": decision_source,
    }


def _valid_rows() -> list[dict]:
    return [
        _row(
            "FIUNA-1",
            1,
            is_public=True,
            publish_from=PUBLISH_FROM,
            decision_source="source",
        ),
        _row(
            "FIUNA-2",
            2,
            is_public=True,
            publish_from=PUBLISH_FROM,
            decision_source="station",
        ),
        _row("PRIV-SECRET-1", 3, decision_source="station"),
        _row("PRIV-SECRET-2", 4),
    ]


class _FakeConnection:
    """Answers the snapshot's queries by statement and records the inserts."""

    def __init__(self, rows, unknown_public_codes=(), existing_run=None, drift=None):
        self.rows = rows
        self.unknown_public_codes = list(unknown_public_codes)
        self.existing_run = existing_run
        self.drift = drift or {"stations_added": 0, "stations_removed": 0}
        self.inserts: list[tuple[str, object]] = []
        self.isolation_level: str | None = None
        self.committed = False

    def execution_options(self, **options):
        self.isolation_level = options.get("isolation_level")
        return self

    def begin(self):
        connection = self

        class _Transaction:
            def __enter__(self):
                return connection

            def __exit__(self, exc_type, *_):
                connection.committed = exc_type is None
                return False

        return _Transaction()

    def execute(self, statement, params=None):
        result = MagicMock()
        if statement is routing._EXISTING_RUN_SQL:
            result.mappings.return_value.first.return_value = self.existing_run
        elif statement is routing._REUSED_SNAPSHOT_DRIFT_SQL:
            assert params == {"run_id": "flow-run-1"}
            result.mappings.return_value.first.return_value = self.drift
        elif statement is routing._EFFECTIVE_POLICY_SQL:
            result.mappings.return_value.all.return_value = self.rows
        elif statement is routing._UNKNOWN_PUBLIC_CODES_SQL:
            result.scalars.return_value = iter(self.unknown_public_codes)
        elif statement is routing._INSERT_RUN_SQL:
            self.inserts.append(("run", params))
        elif statement is routing._INSERT_STATION_SQL:
            self.inserts.append(("stations", params))
        else:  # pragma: no cover - a new statement must be wired in here
            raise AssertionError(f"unexpected statement: {statement}")
        return result


def _engine_for(connection) -> MagicMock:
    engine = MagicMock()
    engine.connect.return_value.__enter__.return_value = connection
    return engine


def test_valid_rows_become_decisions_and_counts():
    decisions = validate_decisions(_valid_rows(), [])

    assert [d.station_code for d in decisions] == [
        "FIUNA-1",
        "FIUNA-2",
        "PRIV-SECRET-1",
        "PRIV-SECRET-2",
    ]
    # private_count includes the default-private station.
    assert count_decisions(decisions) == (2, 2, 1)


def test_public_with_future_publish_from_is_still_valid():
    future = datetime(2099, 1, 1, tzinfo=UTC)
    rows = [
        _row("A", 1, is_public=True, publish_from=future, decision_source="station")
    ]

    assert validate_decisions(rows, [])[0].publish_from == future


@pytest.mark.parametrize(
    ("rows", "expected"),
    [
        (
            [_row("PRIV-SECRET-1", 1), _row("PRIV-SECRET-1", 2)],
            "1 station_code value(s) appear more than once",
        ),
        (
            [_row("PRIV-SECRET-1", 7), _row("PRIV-SECRET-2", 7)],
            "1 station_id value(s) appear more than once",
        ),
        (
            [_row("PRIV-SECRET-1", 1, is_public=True, decision_source="source")],
            "1 public station(s) without publish_from (decision_source=source)",
        ),
        (
            [_row("PRIV-SECRET-1", 1, is_public=True, publish_from=PUBLISH_FROM)],
            "public by default",
        ),
        (
            [_row("PRIV-SECRET-1", 1, decision_source="admin")],
            "unknown decision_source",
        ),
        ([_row("", 1)], "without station_code or id"),
        ([], "returned no stations"),
    ],
)
def test_invalid_rows_reject_the_snapshot_without_naming_stations(rows, expected):
    with pytest.raises(RoutingSnapshotError) as exc_info:
        validate_decisions(rows, [])

    message = str(exc_info.value)
    assert expected in message
    assert "the project's models were not run" in message
    assert "PRIV-SECRET" not in message


def test_unknown_public_codes_reject_the_snapshot_and_are_named():
    with pytest.raises(RoutingSnapshotError) as exc_info:
        validate_decisions(_valid_rows(), ["TYPO-1", "TYPO-2"])

    # Declared public by an operator, so naming them is safe and is what makes
    # the error actionable.
    assert "missing from station_catalog: TYPO-1, TYPO-2" in str(exc_info.value)


def test_all_problems_are_reported_together():
    rows = [_row("A", 1), _row("A", 1)]

    with pytest.raises(RoutingSnapshotError) as exc_info:
        validate_decisions(rows, ["TYPO-1"])

    message = str(exc_info.value)
    assert "station_code value(s)" in message
    assert "station_id value(s)" in message
    assert "TYPO-1" in message


def test_resolve_run_id_keeps_prefect_ids_and_makes_local_ones_unique():
    assert resolve_run_id("0b9d-flow-run") == "0b9d-flow-run"

    local_ids = {resolve_run_id("local"), resolve_run_id(None), resolve_run_id("")}
    assert len(local_ids) == 3
    assert all(run_id.startswith("local-") for run_id in local_ids)


def test_snapshot_writes_run_and_stations_in_one_repeatable_read_transaction():
    connection = _FakeConnection(_valid_rows())

    snapshot = take_routing_snapshot(
        _engine_for(connection), run_id="flow-run-1", mode="report"
    )

    assert snapshot == RoutingSnapshot(
        run_id="flow-run-1",
        mode="report",
        public_count=2,
        private_count=2,
        default_private_count=1,
    )
    assert snapshot.dbt_vars() == {"routing_run_id": "flow-run-1"}
    assert connection.isolation_level == "REPEATABLE READ"
    assert connection.committed is True

    (run_kind, run_params), (stations_kind, station_params) = connection.inserts
    assert run_kind == "run"
    assert run_params == {
        "run_id": "flow-run-1",
        "mode": "report",
        "public_count": 2,
        "private_count": 2,
        "default_private_count": 1,
    }
    assert stations_kind == "stations"
    assert [p["station_code"] for p in station_params] == [
        "FIUNA-1",
        "FIUNA-2",
        "PRIV-SECRET-1",
        "PRIV-SECRET-2",
    ]
    assert {p["run_id"] for p in station_params} == {"flow-run-1"}
    assert station_params[0]["publish_from"] == PUBLISH_FROM
    assert station_params[3]["decision_source"] == "default"


def test_rejected_snapshot_writes_nothing():
    connection = _FakeConnection([_row("A", 1), _row("A", 2)])

    with pytest.raises(RoutingSnapshotError):
        take_routing_snapshot(_engine_for(connection), run_id="r", mode="report")

    assert connection.inserts == []
    assert connection.committed is False


def test_retried_flow_run_reuses_its_snapshot_instead_of_rereading_policy():
    connection = _FakeConnection(
        rows=[],  # would be rejected if read again
        existing_run={
            "mode": "report",
            "public_count": 5,
            "private_count": 4,
            "default_private_count": 3,
        },
    )

    snapshot = take_routing_snapshot(
        _engine_for(connection), run_id="flow-run-1", mode="report"
    )

    assert snapshot.reused is True
    assert snapshot.mode == "report"
    assert (snapshot.public_count, snapshot.private_count) == (5, 4)
    assert snapshot.has_drift is False
    assert connection.inserts == []


def test_reused_snapshot_reports_how_far_the_catalog_moved(caplog):
    connection = _FakeConnection(
        rows=[],
        existing_run={
            "mode": "report",
            "public_count": 2,
            "private_count": 2,
            "default_private_count": 1,
        },
        drift={"stations_added": 1, "stations_removed": 2},
    )

    logger = logging.getLogger("test-routing-drift")
    with (
        patch.object(routing, "_publish_artifact"),
        patch.object(routing, "get_run_logger", return_value=logger),
        caplog.at_level("WARNING", logger="test-routing-drift"),
    ):
        snapshot = getattr(
            routing.snapshot_station_routing, "fn", routing.snapshot_station_routing
        )(_engine_for(connection), flow_run_id="flow-run-1", mode="report")

    # The retry still routes by its first snapshot; it only says so.
    assert snapshot.reused is True
    assert (snapshot.stations_added_since, snapshot.stations_removed_since) == (1, 2)
    assert connection.inserts == []
    assert "stations_added=1 stations_removed=2" in caplog.text
    markdown = routing._snapshot_markdown(snapshot)
    assert "1 station(s) joined the catalog and 2 left it" in markdown


class _DriverError(Exception):
    """Stands in for a psycopg error: class name, SQLSTATE and diagnostics."""

    def __init__(self, message, *, sqlstate=None, constraint=None, table=None):
        super().__init__(message)
        self.sqlstate = sqlstate
        self.diag = MagicMock(
            constraint_name=constraint,
            schema_name="respira_control" if table else None,
            table_name=table,
        )


class UndefinedTable(_DriverError):
    pass


class InvalidTextRepresentation(_DriverError):
    pass


def test_unreadable_control_fails_without_leaking_bound_parameters():
    engine = MagicMock()
    engine.connect.side_effect = OperationalError(
        "select 1", {"station_code": "PRIV-SECRET-1"}, Exception("connection refused")
    )

    with pytest.raises(RoutingSnapshotError) as exc_info:
        take_routing_snapshot(engine, run_id="r", mode="report")

    message = str(exc_info.value)
    assert "Unable to read or write respira_control" in message
    assert "PRIV-SECRET" not in message
    # Neither chained nor carried as context: Prefect would print the original
    # error, parameters included.
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__context__ is None


def test_database_error_message_drops_the_values_the_driver_quotes():
    connection = _FakeConnection(_valid_rows())

    def _bad_cast(statement, params=None):
        if statement is routing._EXISTING_RUN_SQL:
            return MagicMock(**{"mappings.return_value.first.return_value": None})
        raise ProgrammingError(
            statement,
            params,
            InvalidTextRepresentation(
                'invalid input syntax for type bigint: "PRIV-SECRET-9"',
                sqlstate="22P02",
                constraint="station_routing_station_fk",
                table="station_routing",
            ),
        )

    connection.execute = _bad_cast

    with pytest.raises(RoutingSnapshotError) as exc_info:
        take_routing_snapshot(_engine_for(connection), run_id="r", mode="report")

    message = str(exc_info.value)
    assert "PRIV-SECRET" not in message
    assert "invalid input syntax" not in message
    assert (
        "InvalidTextRepresentation, SQLSTATE 22P02, "
        "constraint station_routing_station_fk, "
        "relation respira_control.station_routing"
    ) in message
    assert exc_info.value.__context__ is None


def test_missing_control_relation_fails_the_snapshot():
    connection = _FakeConnection(_valid_rows())

    def _missing_view(statement, params=None):
        if statement is routing._EXISTING_RUN_SQL:
            raise ProgrammingError(
                statement,
                params,
                UndefinedTable(
                    'relation "respira_control.station_routing_run" does not exist',
                    sqlstate="42P01",
                ),
            )
        raise AssertionError("nothing else may run")

    connection.execute = _missing_view

    with pytest.raises(RoutingSnapshotError, match="UndefinedTable, SQLSTATE 42P01"):
        take_routing_snapshot(_engine_for(connection), run_id="r", mode="report")


@pytest.mark.parametrize("mode", ["shadow", "Report", "enforce"])
def test_unsupported_mode_is_rejected_before_touching_the_database(mode):
    engine = MagicMock()

    with pytest.raises(ValueError, match="ROUTING_MODE"):
        take_routing_snapshot(engine, run_id="r", mode=mode)

    engine.connect.assert_not_called()


def test_enforce_is_rejected_until_the_models_act_on_it():
    with pytest.raises(ValueError, match="DATA 06"):
        routing.validate_routing_mode("enforce")
    assert routing.validate_routing_mode("report") == "report"


def test_task_reports_counts_only(caplog):
    connection = _FakeConnection(_valid_rows())

    logger = logging.getLogger("test-routing")
    with (
        patch.object(routing, "_publish_artifact") as mock_artifact,
        patch.object(routing, "get_run_logger", return_value=logger),
    ):
        with caplog.at_level("INFO", logger="test-routing"):
            snapshot = getattr(
                routing.snapshot_station_routing,
                "fn",
                routing.snapshot_station_routing,
            )(_engine_for(connection), flow_run_id="flow-run-1", mode="report")

    logged = caplog.text
    assert "public=2 private=2 default_private=1" in logged
    assert "PRIV-SECRET" not in logged
    mock_artifact.assert_called_once()
    markdown = routing._snapshot_markdown(snapshot)
    assert "| 4 | 2 | 2 | 1 |" in markdown
    assert "PRIV-SECRET" not in markdown
