"""The dbt publication integrity tests, rendered and run on PostgreSQL.

DATA 08 (#115). The singular tests in dbt/tests/respira_gold/
publication_integrity are rendered outside dbt by the harness
(tests/publication_integrity_harness.py) against a gold stand-in, so what
they catch is pinned without building the whole project. Rendering also
checks the severity each mode gives them: error in enforce, warn in report.

Skipped unless RESPIRA_PG_TEST_DSN or RESPIRA_TEST_PG_DSN is set.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from publication_integrity_harness import (
    DSN,
    GOLD,
    IntegrityWarehouse,
    compiler_error,
    render_dbt_test,
)

pytestmark = pytest.mark.skipif(
    not DSN, reason="RESPIRA_PG_TEST_DSN / RESPIRA_TEST_PG_DSN not set"
)

STATIONS_TEST = "publication_integrity_gold_holds_only_published_stations"
AGGREGATES_TEST = (
    "publication_integrity_region_aggregates_have_no_unpublished_contribution"
)
IDS_TEST = "publication_integrity_gold_ids_are_registry_ids"
LONG_AGO = datetime(2024, 1, 1, tzinfo=UTC)
HOUR = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)


@pytest.fixture
def wh():
    warehouse = IntegrityWarehouse(DSN)
    try:
        warehouse.bootstrap()
        for source in ("fiuna_airbyte", "respira_airbyte"):
            warehouse.source_policy(source, True, LONG_AGO)
        warehouse.add_station("PUB_A", ["fiuna_airbyte"])
        warehouse.add_station("PUB_B", ["fiuna_airbyte"])
        warehouse.add_station("PRIV", ["respira_airbyte"])
        warehouse.station_policy("PRIV", False)
        warehouse.add_station("DFLT", ["brand_new_airbyte"])
        yield warehouse
    finally:
        warehouse.drop()


def _run(wh, name, *, run_id=None, mode="enforce", env=None, **extra_vars):
    dbt_vars = dict(extra_vars)
    if run_id is not None:
        dbt_vars["routing_run_id"] = run_id
    if mode is not None:
        dbt_vars["routing_mode"] = mode
    rendered = render_dbt_test(name, dbt_vars=dbt_vars, env=env)
    return rendered, wh.rows(rendered.sql)


def _clean_gold(wh):
    wh.publish("PUB_A", readings=[(HOUR, 10.0)])
    wh.publish("PUB_B", readings=[(HOUR, 20.0)])
    wh.region_row(1, HOUR, avg=15.0, max_=20.0)


# ---------------------------------------------------------------------------
# Severity by mode
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("name", [STATIONS_TEST, AGGREGATES_TEST])
@pytest.mark.parametrize(
    ("dbt_vars", "env", "severity"),
    [
        ({"routing_mode": "enforce"}, {}, "error"),
        ({}, {"ROUTING_MODE": "enforce"}, "error"),
        ({}, {}, "warn"),
        ({"routing_mode": "report"}, {"ROUTING_MODE": "enforce"}, "warn"),
        # An unknown mode is read as the stricter one.
        ({"routing_mode": "shadow"}, {}, "error"),
    ],
)
def test_severity_follows_the_routing_mode(name, dbt_vars, env, severity):
    assert render_dbt_test(name, dbt_vars=dbt_vars, env=env).severity == severity


def test_ids_test_is_an_error_in_every_mode():
    assert render_dbt_test(IDS_TEST).severity == "error"


def test_an_invalid_run_id_is_never_interpolated():
    with pytest.raises(compiler_error(), match="not a valid routing snapshot id"):
        render_dbt_test(
            STATIONS_TEST, dbt_vars={"routing_run_id": "x'; drop table y; --"}
        )


# ---------------------------------------------------------------------------
# Stations, readings and features
# ---------------------------------------------------------------------------


def test_clean_gold_passes_in_enforce(wh):
    run_id = wh.snapshot("enforce")
    _clean_gold(wh)
    for name in (STATIONS_TEST, AGGREGATES_TEST, IDS_TEST):
        _, rows = _run(wh, name, run_id=run_id)
        assert rows == [], name


def test_private_station_in_gold_fails_and_names_no_code(wh):
    run_id = wh.snapshot("enforce")
    _clean_gold(wh)
    wh.publish("PRIV", readings=[(HOUR, 300.0)], features=True)
    wh.publish("DFLT")

    _, rows = _run(wh, STATIONS_TEST, run_id=run_id)
    found = {(r["problem"], r["relation"], r["station_id"]) for r in rows}
    priv, dflt = wh.station_id("PRIV"), wh.station_id("DFLT")
    assert found == {
        ("not published", "stations", priv),
        ("not published", "station_readings_gold", priv),
        ("not published", "station_inference_features", priv),
        ("not published", "stations", dflt),
    }
    assert set(rows[0]) == {"problem", "relation", "station_id"}

    wh.unpublish("PRIV")
    wh.unpublish("DFLT")
    assert _run(wh, STATIONS_TEST, run_id=run_id)[1] == []


def test_future_publish_from_and_early_readings_fail(wh):
    soon = datetime.now(UTC) + timedelta(days=3)
    late_from = HOUR - timedelta(hours=2)
    wh.station_policy("PUB_A", True, soon)
    wh.station_policy("PUB_B", True, late_from)
    run_id = wh.snapshot("enforce")
    wh.publish("PUB_A")
    wh.publish(
        "PUB_B",
        readings=[(late_from, 1.0), (late_from - timedelta(hours=1), 2.0)],
        features=True,
    )

    _, rows = _run(wh, STATIONS_TEST, run_id=run_id)
    found = {(r["problem"], r["relation"], r["station_id"]) for r in rows}
    assert found == {
        ("not published", "stations", wh.station_id("PUB_A")),
        ("before publish_from", "station_readings_gold", wh.station_id("PUB_B")),
        ("before publish_from", "station_inference_features", wh.station_id("PUB_B")),
    }


def test_report_mode_previews_what_enforce_would_remove(wh):
    run_id = wh.snapshot("report")
    _clean_gold(wh)
    wh.publish("PRIV", readings=[(HOUR, 300.0)])

    rendered, rows = _run(wh, STATIONS_TEST, run_id=run_id, mode="report")
    assert rendered.severity == "warn"
    assert {r["station_id"] for r in rows} == {wh.station_id("PRIV")}


def test_without_a_run_id_enforce_fails_and_report_returns_nothing(wh):
    assert _run(wh, STATIONS_TEST, mode="report")[1] == []
    assert _run(wh, STATIONS_TEST, mode="enforce")[1] == [
        {"problem": "routing_run_id missing", "relation": None, "station_id": None}
    ]


def test_unknown_snapshot_fails(wh):
    _clean_gold(wh)
    _, rows = _run(wh, STATIONS_TEST, run_id="not-a-taken-snapshot")
    assert {"routing snapshot missing"} <= {r["problem"] for r in rows}


# ---------------------------------------------------------------------------
# Region aggregates
# ---------------------------------------------------------------------------


def test_aggregate_with_a_private_contribution_fails(wh):
    run_id = wh.snapshot("enforce")
    _clean_gold(wh)
    # Recomputed with PRIV's 300: max 300, avg 110. PRIV's readings are
    # already gone from gold (reconciled), its contribution to the
    # aggregate is not.
    wh.execute(
        f"update {GOLD}.region_readings_gold set pm2_5_region_avg = 110, "
        "pm2_5_region_max = 300"
    )
    _, rows = _run(wh, AGGREGATES_TEST, run_id=run_id)
    assert {r["problem"] for r in rows} == {
        "pm2_5 max above every published reading",
        "pm2_5 average outside the published range",
    }
    assert {r["region_id"] for r in rows} == {1}


def test_aggregate_built_only_from_unpublished_stations_fails(wh):
    run_id = wh.snapshot("enforce")
    _clean_gold(wh)
    wh.region_row(2, HOUR, avg=300.0, max_=300.0)
    _, rows = _run(wh, AGGREGATES_TEST, run_id=run_id)
    assert rows == [
        {"region_id": 2, "date_utc": HOUR, "problem": "no published reading in window"}
    ]


def test_aggregate_outside_the_lookback_is_only_checked_on_request(wh):
    run_id = wh.snapshot("enforce")
    old = HOUR - timedelta(days=10)
    wh.publish("PUB_A", readings=[(old, 10.0)])
    wh.region_row(1, old, avg=150.0, max_=300.0)

    assert _run(wh, AGGREGATES_TEST, run_id=run_id)[1] == []
    _, rows = _run(
        wh, AGGREGATES_TEST, run_id=run_id, publication_integrity_lookback_days=0
    )
    assert {r["date_utc"] for r in rows} == {old}


def test_aggregates_are_not_checked_in_report_mode(wh):
    run_id = wh.snapshot("report")
    _clean_gold(wh)
    wh.region_row(2, HOUR, avg=300.0, max_=300.0)
    assert _run(wh, AGGREGATES_TEST, run_id=run_id, mode="report")[1] == []


# ---------------------------------------------------------------------------
# Ids
# ---------------------------------------------------------------------------


def _seed_registry(wh, next_station_id: int) -> None:
    # What station_registry_initial_load records: ids below next_station_id
    # may predate the registry in gold history.
    wh.execute(
        "insert into respira_control.station_id_registry_seed "
        "(pairs_loaded, next_station_id) values (4, :next)",
        {"next": next_station_id},
    )


def test_gold_id_that_disagrees_with_the_registry_fails(wh):
    _seed_registry(wh, 50)
    _clean_gold(wh)
    assert _run(wh, IDS_TEST)[1] == []

    wh.execute(
        f"update {GOLD}.stations set id = id + 1000 where station_code = 'PUB_B'"
    )
    wh.execute(
        f"insert into {GOLD}.station_readings_gold values (99999, :at, 1.0)",
        {"at": HOUR},
    )
    _, rows = _run(wh, IDS_TEST)
    assert {(r["relation"], r["station_id"]) for r in rows} == {
        ("stations", wh.station_id("PUB_B") + 1000),
        ("station_readings_gold", 99999),
    }


def test_history_from_before_the_registry_is_not_an_id_error(wh):
    # Old row_number() ids of stations that left before the registry was
    # seeded; the initial load moved the sequence past them.
    _seed_registry(wh, 50)
    _clean_gold(wh)
    wh.execute(
        f"insert into {GOLD}.station_readings_gold values (30, :at, 1.0)",
        {"at": HOUR},
    )
    assert _run(wh, IDS_TEST)[1] == []
    # It is still not a published station: enforce must not publish it.
    run_id = wh.snapshot("enforce")
    _, rows = _run(wh, STATIONS_TEST, run_id=run_id)
    assert {(r["relation"], r["station_id"]) for r in rows} == {
        ("station_readings_gold", 30)
    }


def test_without_a_seed_only_stations_ids_are_checked(wh):
    _clean_gold(wh)
    wh.execute(
        f"insert into {GOLD}.station_readings_gold values (99999, :at, 1.0)",
        {"at": HOUR},
    )
    assert _run(wh, IDS_TEST)[1] == []
