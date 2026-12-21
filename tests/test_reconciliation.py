"""Unit tests for the gold visibility reconciliation plan (DATA 07).

The database behaviour (deletes, rebuilds, verification, retries) is covered
against PostgreSQL and dbt in tests/test_gold_reconciliation_postgres.py.
"""

from __future__ import annotations

from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest
from pipelines.config.projects import get_project_config
from pipelines.tasks import reconciliation
from pipelines.tasks.reconciliation import (
    ReconciliationError,
    ReconciliationPlan,
    prepare_gold_reconciliation,
)
from pipelines.tasks.routing import RoutingSnapshot

T0 = datetime(2026, 1, 1, tzinfo=UTC)
T1 = datetime(2026, 2, 1, tzinfo=UTC)
T2 = datetime(2026, 3, 1, tzinfo=UTC)


def test_plan_without_windows_adds_no_dbt_var():
    # The gold build then renders exactly as an enforce build without a
    # reconciliation would.
    assert ReconciliationPlan(routing_run_id="r").dbt_vars() == {}


def test_plan_windows_become_the_gold_rebuild_var():
    plan = ReconciliationPlan(
        routing_run_id="r",
        station_windows=((5, T0),),
        region_windows=((-3, T0, T1),),
    )
    assert plan.dbt_vars() == {
        "gold_rebuild": {
            "stations": [[5, "2026-01-01T00:00:00+00:00"]],
            "regions": [[-3, "2026-01-01T00:00:00+00:00", "2026-02-01T00:00:00+00:00"]],
        }
    }


def test_windows_merge_to_one_per_station_and_region():
    stations, regions = reconciliation._merge_windows(
        [(5, T1), (5, T0), (6, T2)],
        [(1, T1, T2), (1, T0, T1), (2, T0, T0)],
    )
    assert stations == ((5, T0), (6, T2))
    assert regions == ((1, T0, T2), (2, T0, T0))


def test_log_line_carries_counts_only():
    plan = ReconciliationPlan(
        routing_run_id="r",
        stations_removed=2,
        deleted_rows={"station_readings_gold": 10},
        first_enforce_run=True,
    )
    line = plan.log_line()
    assert "stations_removed=2" in line
    assert "station_readings_gold=10" in line
    assert "first_enforce_run=true" in line


def test_reconciliation_refuses_a_report_snapshot():
    engine = MagicMock()
    snapshot = RoutingSnapshot(
        run_id="r",
        mode="report",
        public_count=1,
        private_count=0,
        default_private_count=0,
    )
    with pytest.raises(ReconciliationError, match="enforce"):
        prepare_gold_reconciliation(
            engine, get_project_config("respira_gold"), snapshot
        )
    engine.begin.assert_not_called()
