"""DATA 08's dbt integrity tests against a respira_gold built by dbt in enforce.

Enable after rebasing on DATA 06: this uses its harness
(tests/gold_routing_harness.py), which builds the real gold project on a
disposable PostgreSQL with ROUTING_MODE=enforce. Until that file exists the
module is skipped. test_publication_integrity_dbt_postgres.py already runs the
same tests, rendered outside dbt, against a gold stand-in; this one proves
they pass on a gold that routing built correctly and fail once a private
station or its contribution gets in.

Skipped unless RESPIRA_PG_TEST_DSN (or RESPIRA_TEST_PG_DSN) is set and dbt is
installed.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text

gold_routing_harness = pytest.importorskip(
    "gold_routing_harness",
    reason="needs DATA 06's tests/gold_routing_harness.py; enable after rebasing",
)
DSN = gold_routing_harness.DSN
GoldWarehouse = gold_routing_harness.GoldWarehouse

pytestmark = pytest.mark.skipif(
    not DSN or not gold_routing_harness.dbt_executable(),
    reason="needs RESPIRA_PG_TEST_DSN (disposable PostgreSQL) and dbt",
)

INTEGRITY_TESTS = (
    "publication_integrity_gold_holds_only_published_stations",
    "publication_integrity_region_aggregates_have_no_unpublished_contribution",
    "publication_integrity_gold_ids_are_registry_ids",
)
NOW = gold_routing_harness.hour_floor(datetime.now(UTC))
DATA_START = NOW - timedelta(hours=48)


@pytest.fixture(scope="module")
def warehouse(tmp_path_factory):
    wh = GoldWarehouse(DSN, tmp_path_factory.mktemp("publication_integrity"))
    try:
        wh.bootstrap()
        wh.add_station("PUB", "fiuna_airbyte", longitude=-57.60)
        wh.add_station("PRIV", "respira_airbyte", longitude=-57.58)
        for code, pm25 in {"PUB": 10.0, "PRIV": 300.0}.items():
            wh.add_hourly_pm(code, start=DATA_START, hours=48, pm25=pm25)
        wh.sync_inventory()
        wh.set_station_policy(
            "PUB", is_public=True, publish_from=NOW - timedelta(days=365)
        )
        yield wh
    finally:
        wh.drop()


def _integrity(wh, snapshot):
    return wh.dbt(
        "test",
        "--select",
        *INTEGRITY_TESTS,
        vars_payload=snapshot.dbt_vars(),
        check=False,
    )


def test_enforce_gold_passes_and_a_private_station_fails(warehouse):
    snapshot = warehouse.snapshot("enforce")
    warehouse.build_gold(snapshot, full_refresh=True)
    clean = _integrity(warehouse, snapshot)
    assert clean.returncode == 0, clean.stdout[-4000:]

    priv = warehouse.station_id("PRIV")
    with warehouse.engine.begin() as conn:
        conn.execute(
            text(
                "insert into respira_gold.station_readings_gold "
                "(station_id, date_localtime, pm2_5) values (:id, :at, 300)"
            ),
            {"id": priv, "at": NOW},
        )
        conn.execute(
            text(
                "update respira_gold.region_readings_gold "
                "set pm2_5_region_max = 300, pm2_5_region_avg = 155 "
                "where date_utc = (select max(date_utc) "
                "from respira_gold.region_readings_gold)"
            )
        )
    dirty = _integrity(warehouse, snapshot)
    assert dirty.returncode != 0
    assert "publication_integrity_gold_holds_only_published_stations" in dirty.stdout
    assert (
        "publication_integrity_region_aggregates_have_no_unpublished_contribution"
        in dirty.stdout
    )


def test_report_gold_only_warns(warehouse):
    snapshot = warehouse.snapshot("report")
    warehouse.build_gold(snapshot, full_refresh=True)
    result = _integrity(warehouse, snapshot)
    # PRIV is in gold by design in report mode: a warning, not a failure.
    assert result.returncode == 0, result.stdout[-4000:]
    assert "WARN" in result.stdout
