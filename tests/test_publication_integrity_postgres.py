"""Publication policy, routing snapshots, ids and the integrity gate on PostgreSQL.

DATA 08 (#115). Skipped unless RESPIRA_PG_TEST_DSN or RESPIRA_TEST_PG_DSN
points at a disposable PostgreSQL server as a superuser; each test gets its own
database (tests/publication_integrity_harness.py).

What is pinned here, against the real DDL, view and routing code:

* transitions in both directions, at the policy (effective_station_policy) and
  the snapshot (station_routing) level: public -> private, private -> public,
  a station policy over its source policy either way, an unknown source;
* the product decision of 2026-12-21: the four known sources start public,
  privacy is set per station, and nothing in the warehouse hard-codes a source
  as private;
* publish_from boundaries: a future date stays public in the view and the
  snapshot but is not publishable yet; the snapshot time is the inclusive
  boundary;
* ids: the registry refuses to change, reuse or delete one, and no policy
  transition touches them;
* the gate: in enforce mode a private station, a reading before publish_from or
  a reconciliation left pending fails the run; report mode only counts;
* logs, artifacts and errors carry no station code, coordinate or measurement.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import pytest
from pipelines.tasks import publication_integrity as pi
from pipelines.tasks.publication_integrity import (
    PublicationIntegrityError,
    check_publication_integrity,
    collect_publication_metrics,
)
from sqlalchemy.exc import IntegrityError, ProgrammingError

from publication_integrity_harness import DSN, GOLD, IntegrityWarehouse

pytestmark = pytest.mark.skipif(
    not DSN, reason="RESPIRA_PG_TEST_DSN / RESPIRA_TEST_PG_DSN not set"
)

KNOWN_SOURCES = (
    "fiuna_airbyte",
    "airelibre_airbyte",
    "mades_open_airbyte",
    "respira_airbyte",
)
LONG_AGO = datetime(2024, 1, 1, tzinfo=UTC)


@pytest.fixture
def wh():
    warehouse = IntegrityWarehouse(DSN)
    try:
        warehouse.bootstrap()
        yield warehouse
    finally:
        warehouse.drop()


def _known_sources_public(wh: IntegrityWarehouse) -> None:
    for source in KNOWN_SOURCES:
        wh.source_policy(source, True, LONG_AGO)


def _metrics(wh: IntegrityWarehouse, run_id: str) -> pi.PublicationMetrics:
    return collect_publication_metrics(wh.engine, run_id=run_id, schema_name=GOLD)


# ---------------------------------------------------------------------------
# Product decision: known sources public, privacy per station, unknown private
# ---------------------------------------------------------------------------


def test_fresh_bootstrap_hard_codes_no_source_and_everything_is_private(wh):
    # The DDL loads no policy: until the rollout loads them, every station is
    # private by default, whatever its source.
    assert (
        wh.scalar("select count(*) from respira_control.source_publication_policy") == 0
    )
    for source in (*KNOWN_SOURCES, "brand_new_airbyte"):
        wh.add_station(f"S-{source}", [source])
    assert {row["decision_source"] for row in wh.effective().values()} == {"default"}
    assert not any(row["is_public"] for row in wh.effective().values())


def test_known_sources_public_unknown_source_private(wh):
    _known_sources_public(wh)
    for source in KNOWN_SOURCES:
        wh.add_station(f"S-{source}", [source])
    wh.add_station("S-UNKNOWN", ["brand_new_airbyte"])
    wh.add_station("S-MIXED", ["fiuna_airbyte", "brand_new_airbyte"])

    effective = wh.effective()
    for source in KNOWN_SOURCES:
        row = effective[f"S-{source}"]
        assert (row["is_public"], row["decision_source"]) == (True, "source")
        assert row["publish_from"] == LONG_AGO
    for code in ("S-UNKNOWN", "S-MIXED"):
        assert effective[code]["is_public"] is False
        assert effective[code]["publish_from"] is None
        assert effective[code]["decision_source"] == "default"

    routing = wh.routing(wh.snapshot())
    assert routing["S-UNKNOWN"]["is_public"] is False
    assert routing["S-UNKNOWN"]["decision_source"] == "default"
    assert routing["S-respira_airbyte"]["is_public"] is True


# ---------------------------------------------------------------------------
# Transitions, both directions, policy and snapshot level
# ---------------------------------------------------------------------------


def test_station_override_privatizes_and_republishes_a_public_source_station(wh):
    _known_sources_public(wh)
    sid = wh.add_station("ST", ["respira_airbyte"])

    run_public = wh.snapshot()
    wh.station_policy("ST", False)
    assert wh.effective()["ST"]["decision_source"] == "station"
    run_private = wh.snapshot()
    republish_from = datetime(2026, 6, 1, tzinfo=UTC)
    wh.station_policy("ST", True, republish_from)
    run_republished = wh.snapshot()
    wh.clear_station_policy("ST")
    run_back_to_source = wh.snapshot()

    decisions = [
        wh.routing(run)["ST"]
        for run in (run_public, run_private, run_republished, run_back_to_source)
    ]
    assert [d["is_public"] for d in decisions] == [True, False, True, True]
    assert [d["decision_source"] for d in decisions] == [
        "source",
        "station",
        "station",
        "source",
    ]
    assert [d["publish_from"] for d in decisions] == [
        LONG_AGO,
        None,
        republish_from,
        LONG_AGO,
    ]
    # No transition touches the id.
    assert {d["station_id"] for d in decisions} == {sid}
    # Earlier snapshots are immutable: re-reading them gives the old decision.
    assert wh.routing(run_public)["ST"]["is_public"] is True


def test_station_override_publishes_a_station_whose_source_is_private(wh):
    wh.source_policy("respira_airbyte", False)
    wh.add_station("ST", ["respira_airbyte"])
    before = wh.routing(wh.snapshot())["ST"]
    wh.station_policy("ST", True, LONG_AGO)
    after = wh.routing(wh.snapshot())["ST"]

    assert (before["is_public"], before["decision_source"]) == (False, "source")
    assert (after["is_public"], after["decision_source"]) == (True, "station")
    assert after["publish_from"] == LONG_AGO


def test_station_override_publishes_a_station_of_an_unknown_source(wh):
    wh.add_station("ST", ["brand_new_airbyte"])
    wh.station_policy("ST", True, LONG_AGO)
    assert wh.routing(wh.snapshot())["ST"]["is_public"] is True


def test_source_privatized_then_republished(wh):
    _known_sources_public(wh)
    wh.add_station("A", ["airelibre_airbyte"])
    wh.add_station("KEEP", ["airelibre_airbyte"])
    wh.station_policy("KEEP", True, LONG_AGO)

    wh.source_policy("airelibre_airbyte", False)
    hidden = wh.routing(wh.snapshot())
    later = datetime(2026, 12, 1, tzinfo=UTC)
    wh.source_policy("airelibre_airbyte", True, later)
    shown = wh.routing(wh.snapshot())

    assert (hidden["A"]["is_public"], hidden["A"]["decision_source"]) == (
        False,
        "source",
    )
    # A station policy wins over its source in both directions.
    assert hidden["KEEP"]["is_public"] is True
    assert (shown["A"]["is_public"], shown["A"]["publish_from"]) == (True, later)


def test_unknown_source_gaining_a_policy_moves_from_default(wh):
    wh.add_station("NEW", ["brand_new_airbyte"])
    first = wh.routing(wh.snapshot())["NEW"]
    wh.source_policy("brand_new_airbyte", True, LONG_AGO)
    second = wh.routing(wh.snapshot())["NEW"]

    assert (first["is_public"], first["decision_source"]) == (False, "default")
    assert (second["is_public"], second["decision_source"]) == (True, "source")


def test_snapshot_counts_match_its_rows(wh):
    _known_sources_public(wh)
    wh.add_station("PUB", ["fiuna_airbyte"])
    wh.add_station("PRIV", ["fiuna_airbyte"])
    wh.station_policy("PRIV", False)
    wh.add_station("DFLT", ["brand_new_airbyte"])
    run_id = wh.snapshot()

    metrics = _metrics(wh, run_id)
    assert (metrics.public, metrics.private, metrics.default_private) == (1, 2, 1)
    assert metrics.stations == 3


# ---------------------------------------------------------------------------
# publish_from boundaries
# ---------------------------------------------------------------------------


def test_future_publish_from_is_public_but_not_publishable_yet(wh):
    future = datetime.now(UTC) + timedelta(days=10)
    wh.add_station("SOON", ["fiuna_airbyte"])
    wh.station_policy("SOON", True, future)

    # The view and the snapshot state the decision; consumers apply the date.
    assert wh.effective()["SOON"]["is_public"] is True
    assert wh.effective()["SOON"]["publish_from"] == future
    run_id = wh.snapshot("enforce")
    assert wh.routing(run_id)["SOON"]["publish_from"] == future

    metrics = _metrics(wh, run_id)
    assert (metrics.public, metrics.publishable, metrics.public_pending) == (1, 0, 1)

    wh.publish("SOON")
    with pytest.raises(PublicationIntegrityError, match="1 station"):
        check_publication_integrity(_metrics(wh, run_id))


def test_snapshot_time_is_the_inclusive_publish_from_boundary(wh):
    wh.add_station("EDGE", ["fiuna_airbyte"])
    wh.add_station("AFTER", ["fiuna_airbyte"])
    wh.station_policy("EDGE", True, LONG_AGO)
    wh.station_policy("AFTER", True, LONG_AGO)
    run_id = wh.snapshot("enforce")
    taken = wh.snapshot_time(run_id)
    # Move both dates onto the boundary and one microsecond past it, in the
    # snapshot itself: the boundary depends on its created_at, not on now().
    wh.execute(
        "alter table respira_control.station_routing "
        "disable trigger station_routing_append_only"
    )
    wh.execute(
        "update respira_control.station_routing set publish_from = :at "
        "where run_id = :r and station_code = 'EDGE'",
        {"at": taken, "r": run_id},
    )
    wh.execute(
        "update respira_control.station_routing set publish_from = :at "
        "where run_id = :r and station_code = 'AFTER'",
        {"at": taken + timedelta(microseconds=1), "r": run_id},
    )
    wh.execute(
        "alter table respira_control.station_routing "
        "enable trigger station_routing_append_only"
    )

    metrics = _metrics(wh, run_id)
    assert (metrics.publishable, metrics.public_pending) == (1, 1)


def test_readings_before_publish_from_fail_enforce(wh):
    publish_from = datetime(2026, 12, 1, tzinfo=UTC)
    wh.add_station("LATE", ["fiuna_airbyte"])
    wh.station_policy("LATE", True, publish_from)
    run_id = wh.snapshot("enforce")

    wh.publish("LATE", readings=[(publish_from, 10.0)], features=True)
    assert _metrics(wh, run_id).leaks == 0
    check_publication_integrity(_metrics(wh, run_id))

    wh.publish(
        "LATE", readings=[(publish_from - timedelta(seconds=1), 11.0)], features=True
    )
    metrics = _metrics(wh, run_id)
    assert metrics.gold_readings_before_publish_from == 1
    assert metrics.gold_features_before_publish_from == 1
    with pytest.raises(PublicationIntegrityError, match="before their station"):
        check_publication_integrity(metrics)


# ---------------------------------------------------------------------------
# ID stability
# ---------------------------------------------------------------------------


def test_registry_refuses_to_change_or_delete_an_id(wh):
    sid = wh.add_station("A", ["fiuna_airbyte"])
    wh.add_station("B", ["fiuna_airbyte"])

    with pytest.raises(ProgrammingError, match="mappings are permanent"):
        wh.execute(
            "update respira_control.station_id_registry set station_id = :id + 100 "
            "where station_code = 'A'",
            {"id": sid},
        )
    with pytest.raises(ProgrammingError, match="mappings are permanent"):
        wh.execute(
            "update respira_control.station_id_registry set station_code = 'A2' "
            "where station_code = 'A'",
            {},
        )
    with pytest.raises(ProgrammingError, match="rows are permanent"):
        wh.execute(
            "delete from respira_control.station_id_registry where station_code = 'B'",
            {},
        )
    # Another code can never take an id that was handed out.
    with pytest.raises(IntegrityError, match="station_id_registry_station_id_key"):
        wh.execute(
            "insert into respira_control.station_id_registry "
            "(station_code, station_id) values ('C', :id)",
            {"id": sid},
        )
    # Retiring is the only change allowed, and the id stays reserved.
    wh.execute(
        "update respira_control.station_id_registry set retired_at = now() "
        "where station_code = 'B'",
        {},
    )
    assert wh.station_id("A") == sid


def test_new_stations_get_new_ids_and_existing_ones_keep_theirs(wh):
    before = {code: wh.add_station(code, ["fiuna_airbyte"]) for code in ("M", "Z")}
    wh.execute(
        "update respira_control.station_id_registry set retired_at = now() "
        "where station_code = 'Z'",
        {},
    )
    added = wh.add_station("A", ["fiuna_airbyte"])

    assert {code: wh.station_id(code) for code in before} == before
    assert added > max(before.values())


def test_policy_changes_never_change_ids_in_view_or_snapshots(wh):
    _known_sources_public(wh)
    ids = {code: wh.add_station(code, ["fiuna_airbyte"]) for code in ("A", "B", "C")}
    runs = [wh.snapshot()]
    wh.station_policy("B", False)
    runs.append(wh.snapshot())
    wh.source_policy("fiuna_airbyte", False)
    runs.append(wh.snapshot())
    wh.station_policy("C", True, LONG_AGO)
    runs.append(wh.snapshot())

    assert {c: r["station_id"] for c, r in wh.effective().items()} == ids
    for run_id in runs:
        assert {c: r["station_id"] for c, r in wh.routing(run_id).items()} == ids


# ---------------------------------------------------------------------------
# The gate
# ---------------------------------------------------------------------------


def _public_and_private(wh: IntegrityWarehouse, mode: str) -> str:
    _known_sources_public(wh)
    wh.add_station("PUB", ["fiuna_airbyte"])
    wh.add_station("PRIV", ["respira_airbyte"])
    wh.station_policy("PRIV", False)
    run_id = wh.snapshot(mode)
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    wh.publish("PUB", readings=[(now, 10.0)])
    return run_id


def test_clean_enforce_run_passes(wh):
    run_id = _public_and_private(wh, "enforce")
    metrics = _metrics(wh, run_id)
    assert metrics.leaks == 0
    assert (metrics.gold_stations, metrics.publishable) == (1, 1)
    assert metrics.publishable_missing_from_gold == 0
    check_publication_integrity(metrics)


def test_private_station_in_gold_fails_enforce_until_reconciled(wh):
    run_id = _public_and_private(wh, "enforce")
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    wh.publish("PRIV", readings=[(now, 300.0)], features=True)

    metrics = _metrics(wh, run_id)
    assert metrics.gold_stations_not_publishable == 1
    assert metrics.gold_reading_stations_not_publishable == 1
    assert metrics.gold_feature_stations_not_publishable == 1
    with pytest.raises(PublicationIntegrityError) as excinfo:
        check_publication_integrity(metrics)
    assert "PRIV" not in str(excinfo.value)

    wh.unpublish("PRIV")
    check_publication_integrity(_metrics(wh, run_id))


def test_readings_of_a_private_station_alone_fail_enforce(wh):
    # Removed from stations but its incremental readings stayed behind.
    run_id = _public_and_private(wh, "enforce")
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    wh.execute(
        f"insert into {GOLD}.station_readings_gold values (:id, :at, 300.0)",
        {"id": wh.station_id("PRIV"), "at": now},
    )
    with pytest.raises(PublicationIntegrityError, match="with readings"):
        check_publication_integrity(_metrics(wh, run_id))


def test_report_mode_counts_but_never_fails(wh):
    run_id = _public_and_private(wh, "report")
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    wh.publish("PRIV", readings=[(now, 300.0)])

    metrics = _metrics(wh, run_id)
    assert metrics.mode == "report"
    assert metrics.gold_stations_not_publishable == 1
    check_publication_integrity(metrics)
    # A failed blocking dbt test only blocks enforce, too.
    check_publication_integrity(metrics, ["publication_integrity_x"])


def test_reconciliation_left_pending_fails_enforce(wh):
    run_id = _public_and_private(wh, "enforce")
    # DATA 07's work log: a reconciliation stays pending until a gold build
    # rebuilt and verified its windows.
    wh.execute(
        "insert into ops.gold_visibility_reconciliation "
        "(project_code, routing_run_id, removed_station_ids) "
        "values ('pi_gold', :r, array[:id]::bigint[])",
        {"r": run_id, "id": wh.station_id("PRIV")},
    )
    metrics = _metrics(wh, run_id)
    assert metrics.reconciliations_pending == 1
    with pytest.raises(PublicationIntegrityError, match="still pending"):
        check_publication_integrity(metrics)

    wh.execute("update ops.gold_visibility_reconciliation set applied_at = now()")
    check_publication_integrity(_metrics(wh, run_id))


def test_other_projects_pending_reconciliations_do_not_count(wh):
    run_id = _public_and_private(wh, "enforce")
    wh.execute(
        "insert into ops.gold_visibility_reconciliation "
        "(project_code, routing_run_id) values ('other_project', :r)",
        {"r": run_id},
    )
    assert _metrics(wh, run_id).reconciliations_pending == 0


def test_without_the_reconciliation_work_log_nothing_is_pending(wh):
    run_id = _public_and_private(wh, "enforce")
    wh.execute("drop table ops.gold_visibility_reconciliation")
    metrics = _metrics(wh, run_id)
    assert metrics.reconciliations_pending == 0
    assert metrics.missing_relations == ("ops.gold_visibility_reconciliation",)


def test_missing_snapshot_fails(wh):
    with pytest.raises(PublicationIntegrityError, match="does not exist"):
        _metrics(wh, "never-taken")


def test_missing_gold_relations_are_counted_not_fatal(wh):
    run_id = _public_and_private(wh, "enforce")
    wh.execute(f"drop table {GOLD}.station_inference_features")
    metrics = _metrics(wh, run_id)
    assert metrics.missing_relations == (f"{GOLD}.station_inference_features",)
    check_publication_integrity(metrics)


# ---------------------------------------------------------------------------
# Nothing sensitive reaches the logs, the artifact or the error
# ---------------------------------------------------------------------------

SECRET_CODE = "PRIV-SECRET-CLINIC"
SECRET_NAME = "Clinica Confidencial"
SECRET_LAT, SECRET_LON = -25.28714, -57.64731
SECRET_PM = 417.25


def test_task_output_carries_counts_only(wh, caplog):
    _known_sources_public(wh)
    wh.add_station("PUB", ["fiuna_airbyte"])
    wh.add_station(SECRET_CODE, ["respira_airbyte"], name=SECRET_NAME)
    wh.station_policy(SECRET_CODE, False)
    run_id = wh.snapshot("enforce")
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    wh.publish("PUB", readings=[(now, 10.0)])
    wh.publish(
        SECRET_CODE,
        readings=[(now, SECRET_PM)],
        latitude=SECRET_LAT,
        longitude=SECRET_LON,
    )

    logger = logging.getLogger("test-publication-integrity")
    artifacts: list[str] = []
    with (
        patch.object(pi, "get_run_logger", return_value=logger),
        patch.object(
            pi,
            "_publish_artifact",
            side_effect=lambda metrics, _: artifacts.append(
                pi.metrics_markdown(metrics)
            ),
        ),
        caplog.at_level("DEBUG", logger="test-publication-integrity"),
        pytest.raises(PublicationIntegrityError) as excinfo,
    ):
        getattr(pi.report_publication_integrity, "fn", pi.report_publication_integrity)(
            wh.engine, routing_run_id=run_id, schema_name=GOLD
        )

    outputs = [record.getMessage() for record in caplog.records]
    outputs += artifacts + [str(excinfo.value)]
    assert any(line.startswith("publication_metrics ") for line in outputs)
    sensitive = [
        SECRET_CODE,
        "SECRET",
        SECRET_NAME,
        str(SECRET_LAT),
        str(SECRET_LON),
        "25.28",
        "57.64",
        str(SECRET_PM),
    ]
    for output in outputs:
        for value in sensitive:
            assert value not in output, (value, output)
    assert excinfo.value.__cause__ is None
