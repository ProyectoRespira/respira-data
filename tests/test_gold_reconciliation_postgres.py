"""Gold visibility reconciliation (DATA 07) on a real PostgreSQL, through dbt.

Skipped unless RESPIRA_PG_TEST_DSN (or RESPIRA_TEST_PG_DSN) points at a
disposable PostgreSQL server and dbt is installed. Each test gets its own
database (tests/gold_routing_harness.py).

Three air-quality stations in one region, 72 hours of hourly PM each, so the
oldest day lies outside the incremental models' two-day lookback and can only
change through a targeted rebuild:

* A: public from long before the data (PM 10).
* B: public from long before the data (PM 300), made private later.
* C: no policy at first, so private (PM 200); published later.

With constant PM per station, every region-hour average is simply the mean of
the stations gold counts at that hour.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from pipelines.config.projects import get_project_config
from pipelines.tasks.reconciliation import (
    apply_gold_reconciliation,
    prepare_gold_reconciliation,
)

from gold_routing_harness import DSN, GoldWarehouse, dbt_executable, hour_floor

pytestmark = pytest.mark.skipif(
    not DSN or not dbt_executable(),
    reason="needs RESPIRA_PG_TEST_DSN (disposable PostgreSQL) and dbt",
)

NOW = hour_floor(datetime.now(UTC))
DATA_START = NOW - timedelta(hours=72)
LONG_AGO = NOW - timedelta(days=365)
PM = {"A": 10.0, "B": 300.0, "C": 200.0}
GOLD = get_project_config("respira_gold")


@pytest.fixture()
def warehouse(tmp_path):
    wh = GoldWarehouse(DSN, tmp_path)
    try:
        wh.bootstrap()
        wh.add_station("A", "fiuna_airbyte", longitude=-57.60)
        wh.add_station("B", "airelibre_airbyte", longitude=-57.58)
        wh.add_station("C", "respira_airbyte", longitude=-57.56)
        for code, pm25 in PM.items():
            wh.add_hourly_pm(code, start=DATA_START, hours=72, pm25=pm25)
        wh.sync_inventory()
        wh.set_station_policy("A", is_public=True, publish_from=LONG_AGO)
        wh.set_station_policy("B", is_public=True, publish_from=LONG_AGO)
        # Gold as report mode leaves it today: every station, full history.
        wh.build_gold(wh.snapshot("report"), full_refresh=True)
        assert wh.gold_station_codes() == {"A", "B", "C"}
        yield wh
    finally:
        wh.drop()


def _applied_at(wh: GoldWarehouse, run_id: str):
    return wh.scalar(
        "select applied_at from respira_control.station_routing_run "
        "where run_id = :run_id",
        run_id=run_id,
    )


def _assert_clean(wh: GoldWarehouse, snapshot) -> None:
    assert wh.test_gold_routing(snapshot).returncode == 0


def test_first_enforce_run_removes_private_history_and_its_contribution(warehouse):
    assert set(warehouse.region_avgs()) == {170.0}  # (10 + 300 + 200) / 3
    warehouse.add_forecast("C", as_of=NOW - timedelta(hours=60), aqi=250)
    snapshot = warehouse.snapshot("enforce")

    plan = warehouse.reconcile_and_build(snapshot)

    assert plan.first_enforce_run
    assert plan.stations_removed == 1
    assert warehouse.gold_station_codes() == {"A", "B"}
    assert warehouse.reading_bounds("C")[2] == 0
    assert warehouse.forecast_count("C") == 0
    # Every region-hour, including the ones older than the two-day lookback,
    # no longer counts C.
    assert set(warehouse.region_avgs()) == {155.0}
    assert set(
        round(float(r["a"]), 6)
        for r in warehouse.rows(
            "select pm2_5_region_avg as a from respira_gold.station_inference_features"
        )
    ) == {155.0}
    assert _applied_at(warehouse, snapshot.run_id) is not None
    assert (
        warehouse.scalar(
            "select count(*) from ops.gold_visibility_reconciliation "
            "where applied_at is null"
        )
        == 0
    )
    _assert_clean(warehouse, snapshot)


def test_public_to_private_removes_rows_forecasts_and_aggregate_contribution(
    warehouse,
):
    warehouse.reconcile_and_build(warehouse.snapshot("enforce"))
    # Forecasts inside B's history: B's own, and A's, whose features carried
    # the region aggregate B fed.
    warehouse.add_forecast("A", as_of=NOW - timedelta(hours=30), aqi=50)
    warehouse.add_forecast("B", as_of=NOW - timedelta(hours=30), aqi=400)
    warehouse.set_station_policy("B", is_public=False, publish_from=None)
    snapshot = warehouse.snapshot("enforce")

    plan = warehouse.reconcile_and_build(snapshot)

    assert not plan.first_enforce_run
    assert plan.region_windows
    assert warehouse.gold_station_codes() == {"A"}
    assert warehouse.reading_bounds("B")[2] == 0
    assert warehouse.forecast_count("B") == 0
    assert warehouse.forecast_count("A") == 0  # invalidated
    assert set(warehouse.region_avgs()) == {10.0}
    assert (
        warehouse.scalar(
            "select count(*) from respira_gold.station_inference_features "
            "where station_id = :sid",
            sid=warehouse.station_id("B"),
        )
        == 0
    )
    assert _applied_at(warehouse, snapshot.run_id) is not None
    _assert_clean(warehouse, snapshot)


def test_a_retry_after_a_failed_build_gives_the_same_result(warehouse):
    warehouse.reconcile_and_build(warehouse.snapshot("enforce"))
    warehouse.set_station_policy("B", is_public=False, publish_from=None)

    # Run 1: the deletes commit, then the gold build fails. Nothing is applied.
    failed = warehouse.snapshot("enforce")
    plan = prepare_gold_reconciliation(warehouse.engine, GOLD, failed)
    assert plan.region_windows
    assert _applied_at(warehouse, failed.run_id) is None
    # B's rows are gone, so they can no longer say which regions and dates to
    # rebuild: the pending work-log record must.
    assert warehouse.reading_bounds("B")[2] == 0
    assert set(warehouse.region_avgs()) == {155.0}  # not rebuilt yet

    # Run 2 (Prefect retry of the same flow run: same snapshot) rebuilds the
    # pending windows and applies.
    second = warehouse.reconcile_and_build(failed)
    assert second.stations_removed == 0
    assert second.pending_ids == plan.pending_ids
    assert set(warehouse.region_avgs()) == {10.0}
    assert _applied_at(warehouse, failed.run_id) is not None
    after_first_success = warehouse.gold_fingerprint()

    # Run 3: the same again changes nothing.
    third = warehouse.reconcile_and_build(failed)
    assert third.stations_removed == 0
    assert third.pending_ids == ()
    assert warehouse.gold_fingerprint() == after_first_success

    # A later scheduled run with a fresh snapshot of the same policy, too.
    warehouse.reconcile_and_build(warehouse.snapshot("enforce"))
    assert warehouse.gold_fingerprint() == after_first_success


def test_private_to_public_backfills_only_from_publish_from(warehouse):
    warehouse.reconcile_and_build(warehouse.snapshot("enforce"))
    assert warehouse.reading_bounds("C")[2] == 0
    # Further back than the two-day lookback: only a backfill can reach it.
    publish_from = NOW - timedelta(hours=60)
    warehouse.set_station_policy("C", is_public=True, publish_from=publish_from)
    snapshot = warehouse.snapshot("enforce")

    plan = warehouse.reconcile_and_build(snapshot)

    assert plan.stations_backfilled == 1
    first, last, count = warehouse.reading_bounds("C")
    assert first == publish_from
    assert count == int((last - first).total_seconds() // 3600) + 1
    rows = warehouse.rows(
        "select date_utc, pm2_5_region_avg as a "
        "from respira_gold.region_readings_gold order by date_utc"
    )
    for row in rows:
        expected = 170.0 if row["date_utc"] >= publish_from else 155.0
        assert round(float(row["a"]), 6) == expected, row
    _assert_clean(warehouse, snapshot)


def test_verification_failure_leaves_the_snapshot_unapplied(warehouse):
    snapshot = warehouse.snapshot("enforce")
    plan = prepare_gold_reconciliation(warehouse.engine, GOLD, snapshot)
    # Something writes a forbidden row back before the snapshot is applied.
    warehouse.add_forecast("C", as_of=NOW, aqi=300)

    with pytest.raises(RuntimeError, match="does not allow"):
        apply_gold_reconciliation(warehouse.engine, GOLD, snapshot, plan)

    assert _applied_at(warehouse, snapshot.run_id) is None
    assert (
        warehouse.scalar(
            "select count(*) from ops.gold_visibility_reconciliation "
            "where applied_at is null"
        )
        == 1
    )


def test_social_is_blocked_until_gold_is_reconciled(warehouse):
    from unittest.mock import MagicMock, patch

    from pipelines.tasks import social

    warehouse.add_forecast("A", as_of=NOW, aqi=40)
    extract = social.extract_social_snapshot.fn

    def _extract():
        with patch.object(social, "get_run_logger", return_value=MagicMock()):
            return extract(warehouse.engine, "respira_gold", routing_mode="enforce")

    # Enforce on, but no snapshot applied yet.
    warehouse.snapshot("enforce")
    with pytest.raises(social.SocialPublicationBlocked):
        _extract()

    # Reconciling invalidates that forecast (C's removal touched the region);
    # the next inference run writes a newer one.
    warehouse.reconcile_and_build(warehouse.snapshot("enforce"))
    warehouse.add_forecast("A", as_of=NOW + timedelta(minutes=1), aqi=40)
    assert _extract()["regions"][0]["station_count"] == 1

    # B made private in the Admin: blocked until the next run reconciles.
    warehouse.set_station_policy("B", is_public=False, publish_from=None)
    with pytest.raises(social.SocialPublicationBlocked):
        _extract()

    warehouse.reconcile_and_build(warehouse.snapshot("enforce"))
    warehouse.add_forecast("A", as_of=NOW + timedelta(minutes=2), aqi=40)
    assert _extract()["regions"][0]["max_aqi"] == 40
