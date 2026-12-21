"""Unit tests for the publication integrity gate and metrics (DATA 08, #115).

The database side is in test_publication_integrity_postgres.py. Pinned here:
what fails a run in each mode, which dbt test results block, and that every
line the module writes to the logs, the artifact or an error carries counts,
the run id and the mode only.
"""

from __future__ import annotations

import logging
import re
from dataclasses import fields, replace
from unittest.mock import MagicMock, patch

import pytest
from pipelines.tasks import publication_integrity as pi
from pipelines.tasks.publication_integrity import (
    PublicationIntegrityError,
    PublicationMetrics,
    blocking_test_failures,
    check_publication_integrity,
    integrity_problems,
    metrics_log_line,
    metrics_markdown,
)


def _metrics(**overrides) -> PublicationMetrics:
    values = {
        "run_id": "0b6f6f9e-4a0e-4c9b-9a51-2f4d0c1f8a10",
        "mode": "enforce",
        "stations": 10,
        "public": 7,
        "private": 3,
        "default_private": 1,
        "publishable": 6,
        "public_pending": 1,
        "gold_stations": 6,
        "gold_stations_not_publishable": 0,
        "publishable_missing_from_gold": 0,
        "gold_reading_stations_not_publishable": 0,
        "gold_readings_before_publish_from": 0,
        "gold_feature_stations_not_publishable": 0,
        "gold_features_before_publish_from": 0,
        "reconciliations_pending": 0,
    }
    values.update(overrides)
    return PublicationMetrics(**values)


LEAK_FIELDS = (
    "gold_stations_not_publishable",
    "gold_reading_stations_not_publishable",
    "gold_readings_before_publish_from",
    "gold_feature_stations_not_publishable",
    "gold_features_before_publish_from",
)


# ---------------------------------------------------------------------------
# What fails a run
# ---------------------------------------------------------------------------


def test_clean_metrics_pass_in_both_modes():
    check_publication_integrity(_metrics())
    check_publication_integrity(_metrics(mode="report"))


@pytest.mark.parametrize("leak", LEAK_FIELDS)
def test_any_leak_fails_enforce(leak):
    with pytest.raises(PublicationIntegrityError, match="routing run"):
        check_publication_integrity(_metrics(**{leak: 2}))


@pytest.mark.parametrize("leak", LEAK_FIELDS)
def test_report_mode_never_fails_on_what_gold_publishes(leak):
    metrics = _metrics(mode="report", **{leak: 5})
    assert metrics.leaks == 5
    assert integrity_problems(metrics, ["publication_integrity_x"]) == []


def test_pending_reconciliation_fails_enforce_only():
    with pytest.raises(PublicationIntegrityError, match="1 gold visibility"):
        check_publication_integrity(_metrics(reconciliations_pending=1))
    check_publication_integrity(_metrics(mode="report", reconciliations_pending=1))


def test_blocking_dbt_tests_fail_enforce():
    with pytest.raises(PublicationIntegrityError, match="routing_no_x"):
        check_publication_integrity(_metrics(), ["routing_no_x"])


def test_every_problem_is_reported_at_once():
    problems = integrity_problems(
        _metrics(**dict.fromkeys(LEAK_FIELDS, 1), reconciliations_pending=1),
        ["publication_integrity_a"],
    )
    assert len(problems) == len(LEAK_FIELDS) + 2


def _result(unique_id: str, status: str) -> dict:
    return {"unique_id": unique_id, "status": status, "message": "Got 3 results"}


def test_blocking_test_failures_reads_run_results():
    run_results = {
        "results": [
            _result("test.respira_data.publication_integrity_gold_ids", "fail"),
            _result(
                "test.respira_data.routing_no_unpublished_station_in_gold", "error"
            ),
            # warn is report mode's severity: never blocks.
            _result("test.respira_data.publication_integrity_aggregates", "warn"),
            _result("test.respira_data.publication_integrity_stations", "pass"),
            # Not an integrity test.
            _result("test.respira_data.unique_stations_id.abc123", "fail"),
            # Not a test.
            _result("model.respira_data.publication_integrity_view", "error"),
        ]
    }
    assert blocking_test_failures(run_results) == [
        "publication_integrity_gold_ids",
        "routing_no_unpublished_station_in_gold",
    ]
    assert blocking_test_failures(None) == []
    assert blocking_test_failures({}) == []


# ---------------------------------------------------------------------------
# Counts only, everywhere
# ---------------------------------------------------------------------------

_LOG_LINE = re.compile(
    r"^publication_metrics run_id=(?P<run_id>[A-Za-z0-9][A-Za-z0-9_.:-]*) "
    r"mode=(?P<mode>report|enforce)(?P<counts>( [a-z_]+=\d+)+)$"
)


def test_metrics_log_line_is_run_id_mode_and_integers():
    metrics = _metrics(missing_relations=("respira_gold.station_inference_features",))
    line = metrics_log_line(metrics)
    match = _LOG_LINE.fullmatch(line)
    assert match, line
    keys = [pair.split("=")[0] for pair in match["counts"].split()]
    numeric_fields = [
        f.name for f in fields(PublicationMetrics) if f.name not in ("run_id", "mode")
    ]
    assert set(keys) <= set(numeric_fields)
    # Every count is in the line; relation names are not, only how many.
    assert set(keys) == set(numeric_fields)
    assert "station_inference_features" not in line


def test_metrics_log_line_refuses_a_run_id_that_is_not_one():
    with pytest.raises(ValueError):
        metrics_log_line(_metrics(run_id="PRIV-SECRET lat=-25.3"))


def test_metrics_line_mode_is_one_of_two_words():
    assert " mode=enforce " in metrics_log_line(_metrics(mode="shadow"))


def test_markdown_has_counts_only():
    markdown = metrics_markdown(_metrics(missing_relations=("respira_gold.x",)))
    table = [line for line in markdown.splitlines() if line.startswith("| ")]
    assert table[0] == "| metric | count |"
    for row in table[1:]:
        assert re.fullmatch(r"\| [a-z_]+ \| \d+ \|", row), row
    assert "respira_gold.x" not in markdown


# ---------------------------------------------------------------------------
# The task
# ---------------------------------------------------------------------------


def _run_task(metrics: PublicationMetrics, caplog, test_run_results=None):
    logger = logging.getLogger("test-pi-task")
    with (
        patch.object(pi, "collect_publication_metrics", return_value=metrics),
        patch.object(pi, "_publish_artifact") as artifact,
        patch.object(pi, "get_run_logger", return_value=logger),
        caplog.at_level("DEBUG", logger="test-pi-task"),
    ):
        task = getattr(
            pi.report_publication_integrity, "fn", pi.report_publication_integrity
        )
        try:
            return task(
                MagicMock(),
                routing_run_id=metrics.run_id,
                schema_name="respira_gold",
                test_run_results=test_run_results,
            )
        finally:
            artifact.assert_called_once()


def test_task_logs_metrics_and_passes_a_clean_run(caplog):
    metrics = _metrics()
    assert _run_task(metrics, caplog) == metrics
    assert caplog.records[0].getMessage() == metrics_log_line(metrics)


def test_task_fails_enforce_on_a_leak_after_logging_it(caplog):
    with pytest.raises(PublicationIntegrityError):
        _run_task(_metrics(gold_stations_not_publishable=1), caplog)
    assert caplog.records[0].getMessage().startswith("publication_metrics ")


def test_task_fails_enforce_on_a_blocking_dbt_test(caplog):
    run_results = {
        "results": [_result("test.respira_data.publication_integrity_ids", "fail")]
    }
    with pytest.raises(PublicationIntegrityError, match="publication_integrity_ids"):
        _run_task(_metrics(), caplog, run_results)


def test_task_warns_in_report_mode_with_counts_only(caplog):
    metrics = replace(_metrics(mode="report"), gold_stations_not_publishable=4)
    _run_task(metrics, caplog)
    messages = [record.getMessage() for record in caplog.records]
    assert messages[0] == metrics_log_line(metrics)
    assert "enforce would remove them" in messages[1]
    for message in messages:
        # Nothing but the run id, the mode, words and integers.
        stripped = message.replace(metrics.run_id, "")
        assert not re.search(r"\d+\.\d+", stripped), message
