"""respira_gold routing (DATA 06) on a real PostgreSQL, through dbt.

Skipped unless RESPIRA_PG_TEST_DSN (or RESPIRA_TEST_PG_DSN) points at a
disposable PostgreSQL server and dbt is installed. The harness creates and
drops its own database (tests/gold_routing_harness.py).

Four air-quality stations in one region, 72 hours of hourly PM each:

* PUB: public since long before the data starts.
* PRIV: neither a station nor a source policy, so private by default.
  (No source policy is loaded here; the source it comes from is irrelevant.)
* FUTURE: public, but from a date that has not come yet.
* LATE: public from 24 hours ago; it has data from 72 hours ago.

PRIV has a far higher PM than the others, so its contribution to a regional
aggregate is obvious.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text

from gold_routing_harness import DSN, GoldWarehouse, dbt_executable, hour_floor

pytestmark = pytest.mark.skipif(
    not DSN or not dbt_executable(),
    reason="needs RESPIRA_PG_TEST_DSN (disposable PostgreSQL) and dbt",
)

NOW = hour_floor(datetime.now(UTC))
DATA_START = NOW - timedelta(hours=72)
LATE_FROM = NOW - timedelta(hours=24)
PM = {"PUB": 10.0, "PRIV": 300.0, "FUTURE": 20.0, "LATE": 30.0}


@pytest.fixture(scope="module")
def warehouse(tmp_path_factory):
    wh = GoldWarehouse(DSN, tmp_path_factory.mktemp("gold_routing"))
    try:
        wh.bootstrap()
        wh.add_station("PUB", "fiuna_airbyte", longitude=-57.60)
        wh.add_station("PRIV", "respira_airbyte", longitude=-57.58)
        wh.add_station("FUTURE", "fiuna_airbyte", longitude=-57.56)
        wh.add_station("LATE", "airelibre_airbyte", longitude=-57.54)
        for code, pm25 in PM.items():
            wh.add_hourly_pm(code, start=DATA_START, hours=72, pm25=pm25)
        wh.sync_inventory()
        wh.set_station_policy(
            "PUB", is_public=True, publish_from=NOW - timedelta(days=365)
        )
        wh.set_station_policy(
            "FUTURE", is_public=True, publish_from=NOW + timedelta(days=10)
        )
        wh.set_station_policy("LATE", is_public=True, publish_from=LATE_FROM)
        yield wh
    finally:
        wh.drop()


def _region_avgs(wh: GoldWarehouse) -> set[float]:
    return {
        round(float(row["avg"]), 6)
        for row in wh.rows(
            "select distinct pm2_5_region_avg as avg "
            "from respira_gold.region_readings_gold"
        )
    }


def test_report_mode_publishes_every_station_as_before(warehouse):
    snapshot = warehouse.snapshot("report")

    warehouse.build_gold(snapshot, full_refresh=True)

    assert warehouse.gold_station_codes() == {"PUB", "PRIV", "FUTURE", "LATE"}
    first, _last, _n = warehouse.reading_bounds("LATE")
    assert first < LATE_FROM
    # The routing tests have nothing to check in report mode.
    assert warehouse.test_gold_routing(snapshot).returncode == 0


def test_enforce_publishes_only_public_stations_from_publish_from(warehouse):
    snapshot = warehouse.snapshot("enforce")
    assert snapshot.public_count == 3  # PUB, FUTURE, LATE

    warehouse.build_gold(snapshot, full_refresh=True)

    # PRIV is private by default; FUTURE's date has not come.
    assert warehouse.gold_station_codes() == {"PUB", "LATE"}
    for code in ("PRIV", "FUTURE"):
        assert warehouse.reading_bounds(code)[2] == 0
        assert (
            warehouse.scalar(
                "select count(*) from respira_gold.station_inference_features "
                "where station_id = :sid",
                sid=warehouse.station_id(code),
            )
            == 0
        )
    first, _last, count = warehouse.reading_bounds("LATE")
    assert first >= LATE_FROM
    assert count > 0
    assert (
        warehouse.scalar(
            "select min(date_utc) from respira_gold.station_inference_features "
            "where station_id = :sid",
            sid=warehouse.station_id("LATE"),
        )
        >= LATE_FROM
    )

    # The aggregates only ever average PUB and LATE: never PRIV's 300.
    averages = _region_avgs(warehouse)
    assert averages
    assert max(averages) <= max(PM["PUB"], PM["LATE"]) * 1.0001

    # The raw wide view follows the same rule.
    wide_codes = {
        row["station"]
        for row in warehouse.rows(
            "select distinct station from respira_gold.measurements_silver_wide"
        )
    }
    assert wide_codes == {"PUB", "LATE"}
    assert (
        warehouse.scalar(
            "select min(timestamp) from respira_gold.measurements_silver_wide "
            "where station = 'LATE'"
        )
        >= LATE_FROM
    )

    assert warehouse.test_gold_routing(snapshot).returncode == 0


def test_enforce_without_a_snapshot_id_fails_and_leaves_gold_as_it_was(warehouse):
    good = warehouse.snapshot("enforce")
    warehouse.build_gold(good, full_refresh=True)
    before = warehouse.gold_station_codes()

    # The deployment's ROUTING_MODE reaches dbt even when the caller passes no
    # vars, as a backfill or a manual run would.
    result = warehouse.dbt(
        "run",
        "--selector",
        "project_respira_gold",
        env_extra={"ROUTING_MODE": "enforce"},
        check=False,
    )

    assert result.returncode != 0
    assert "routing_run_id" in result.stdout
    assert warehouse.gold_station_codes() == before


@pytest.mark.parametrize("kind", ["unknown", "report"])
def test_enforce_with_an_unusable_snapshot_fails_closed(warehouse, kind):
    good = warehouse.snapshot("enforce")
    warehouse.build_gold(good, full_refresh=True)
    before = warehouse.gold_station_codes()

    run_id = "never-taken" if kind == "unknown" else warehouse.snapshot("report").run_id
    result = warehouse.dbt(
        "run",
        "--selector",
        "project_respira_gold",
        vars_payload={"routing_run_id": run_id, "routing_mode": "enforce"},
        check=False,
    )

    assert result.returncode != 0
    # Nothing new was published and nothing was emptied.
    assert warehouse.gold_station_codes() == before


def test_incremental_enforce_alone_does_not_delete_old_rows(warehouse):
    """What DATA 06 alone does not do: physical removal is DATA 07.

    After a report build, the first enforce build drops PRIV from `stations`
    and from every row it writes, but the incremental tables keep the rows
    earlier runs wrote, and the routing tests say so.
    """
    warehouse.build_gold(warehouse.snapshot("report"), full_refresh=True)
    snapshot = warehouse.snapshot("enforce")

    warehouse.build_gold(snapshot)

    assert warehouse.gold_station_codes() == {"PUB", "LATE"}
    assert warehouse.reading_bounds("PRIV")[2] > 0
    assert warehouse.test_gold_routing(snapshot).returncode != 0


def test_social_in_enforce_mode_only_uses_published_stations(warehouse):
    from unittest.mock import MagicMock, patch

    from pipelines.tasks import social

    snapshot = warehouse.snapshot("enforce")
    warehouse.reset_gold_incrementals()
    # Social only posts from a gold reconciled to a snapshot (DATA 07).
    warehouse.reconcile_and_build(snapshot)
    pub, priv = warehouse.station_id("PUB"), warehouse.station_id("PRIV")
    with warehouse.engine.begin() as conn:
        conn.execute(
            text(
                """
                insert into respira_gold.inference_runs (
                    id, flow_run_id, as_of, window_hours, min_points,
                    model_6h_version, model_12h_version, started_at, status
                ) values (
                    gen_random_uuid(), 'social-test', now(), 24, 18, 'x', 'x',
                    now(), 'success'
                )
                """
            )
        )
        # A forecast for PRIV as if gold still listed it (a failed build):
        # the snapshot filter alone must keep it out.
        conn.execute(
            text(
                """
                insert into respira_gold.inference_results (
                    id, inference_run_id, station_id, forecast_6h, forecast_12h,
                    aqi_input
                )
                select gen_random_uuid(), r.id, s.sid, '[]'::jsonb,
                       jsonb_build_array(jsonb_build_object(
                           'value', s.aqi, 'timestamp', now()::text)),
                       '[]'::jsonb
                from respira_gold.inference_runs r
                cross join (values (:pub, 40), (:priv, 400)) as s(sid, aqi)
                where r.flow_run_id = 'social-test'
                """
            ),
            {"pub": pub, "priv": priv},
        )
        conn.execute(
            text(
                """
                insert into respira_gold.stations (
                    id, station_code, name, region_id, is_station_on,
                    is_pattern_station
                )
                select :priv, 'PRIV', 'PRIV', region_id, true, false
                from respira_gold.stations limit 1
                """
            ),
            {"priv": priv},
        )

    with patch.object(social, "get_run_logger", return_value=MagicMock()):
        extract = getattr(social.extract_social_snapshot, "fn")
        report = extract(warehouse.engine, "respira_gold", routing_mode="report")
        enforced = extract(warehouse.engine, "respira_gold", routing_mode="enforce")

    assert report["regions"][0]["max_aqi"] == 400
    assert enforced["regions"][0]["max_aqi"] == 40
    assert enforced["regions"][0]["station_count"] == 1
