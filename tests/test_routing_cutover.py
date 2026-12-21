"""DATA 09 rollout tooling without a database: input rules, planning, wiring.

The database behaviour (writes, audit rows, the checks themselves) is in
test_routing_cutover_postgres.py.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pipelines.tasks.source_policy_load import (
    ACTION_CONFLICT,
    ACTION_INSERT,
    ACTION_OVERWRITE,
    ACTION_UNCHANGED,
    DEFAULT_PUBLISH_FROM,
    INITIAL_PUBLIC_SOURCES,
    SourcePolicyLoadError,
    normalize_source_codes,
    parse_publish_from,
    plan_actions,
    validate_request,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_initial_sources_are_the_four_known_ones():
    assert INITIAL_PUBLIC_SOURCES == (
        "airelibre_airbyte",
        "fiuna_airbyte",
        "mades_open_airbyte",
        "respira_airbyte",
    )
    assert DEFAULT_PUBLISH_FROM == datetime(2000, 1, 1, tzinfo=UTC)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, DEFAULT_PUBLISH_FROM),
        ("", DEFAULT_PUBLISH_FROM),
        ("2001-02-03T04:05:06+00:00", datetime(2001, 2, 3, 4, 5, 6, tzinfo=UTC)),
        ("2001-02-03T04:05:06Z", datetime(2001, 2, 3, 4, 5, 6, tzinfo=UTC)),
    ],
)
def test_publish_from_parsing(value, expected):
    assert parse_publish_from(value) == expected


@pytest.mark.parametrize("value", ["2001-02-03T04:05:06", "yesterday"])
def test_publish_from_needs_an_offset_and_a_valid_timestamp(value):
    with pytest.raises(SourcePolicyLoadError):
        parse_publish_from(value)


def test_future_publish_from_is_refused():
    with pytest.raises(SourcePolicyLoadError, match="future"):
        validate_request(
            source_codes=None,
            publish_from=datetime.now(UTC) + timedelta(days=1),
            reason=None,
            actor="a@b.c",
        )


@pytest.mark.parametrize("actor", [None, "", "   ", "x" * 255])
def test_actor_is_required_and_fits_the_column(actor):
    with pytest.raises(SourcePolicyLoadError, match="actor"):
        validate_request(source_codes=None, publish_from=None, reason=None, actor=actor)


def test_blank_reason_is_refused():
    with pytest.raises(SourcePolicyLoadError, match="reason"):
        validate_request(source_codes=None, publish_from=None, reason="  ", actor="a")


@pytest.mark.parametrize(
    "codes", [[], [""], ["Fiuna"], ["x" * 65], ["a b"], ["dup", "dup"]]
)
def test_invalid_source_codes_are_refused(codes):
    with pytest.raises(SourcePolicyLoadError):
        normalize_source_codes(codes)


def test_source_codes_are_sorted_and_trimmed():
    assert normalize_source_codes([" b_src", "a_src "]) == ("a_src", "b_src")


def test_plan_actions():
    old = datetime(2010, 1, 1, tzinfo=UTC)
    existing = {
        "same": (True, DEFAULT_PUBLISH_FROM),
        "later": (True, old),
        "private": (False, None),
    }
    codes = ["new", "same", "later", "private"]
    stations = {code: 1 for code in codes}

    planned = plan_actions(
        codes, stations, existing, publish_from=DEFAULT_PUBLISH_FROM, force=False
    )
    assert [a.action for a in planned] == [
        ACTION_INSERT,
        ACTION_UNCHANGED,
        ACTION_CONFLICT,
        ACTION_CONFLICT,
    ]
    assert planned[2].previous_publish_from == old

    forced = plan_actions(
        codes, stations, existing, publish_from=DEFAULT_PUBLISH_FROM, force=True
    )
    assert [a.action for a in forced] == [
        ACTION_INSERT,
        ACTION_UNCHANGED,
        ACTION_OVERWRITE,
        ACTION_OVERWRITE,
    ]


def test_same_instant_in_another_offset_is_unchanged():
    other_offset = DEFAULT_PUBLISH_FROM.astimezone(
        datetime.fromisoformat("2000-01-01T00:00:00-03:00").tzinfo
    )
    planned = plan_actions(
        ["s"],
        {"s": 1},
        {"s": (True, other_offset)},
        publish_from=DEFAULT_PUBLISH_FROM,
        force=False,
    )
    assert planned[0].action == ACTION_UNCHANGED


def _read(relative: str) -> str:
    return (REPO_ROOT / relative).read_text(encoding="utf-8")


def _deploy_block(script: str, name: str) -> str:
    return script.split(f'"{name}"', maxsplit=1)[1].split("deploy_flow", maxsplit=1)[0]


@pytest.mark.parametrize(
    ("entrypoint", "name"),
    [
        (
            "pipelines/flows/source_policy_initial_load.py:source_policy_initial_load",
            "source-policy-initial-load",
        ),
        (
            "pipelines/flows/routing_cutover_check.py:routing_cutover_check",
            "routing-cutover-check",
        ),
    ],
)
def test_rollout_flows_are_registered_as_manual_deployments(entrypoint, name):
    script = _read("scripts/prefect_worker_start.sh")
    assert entrypoint in script
    block = _deploy_block(script, name)
    assert '"${PREFECT_CANONICAL_WORK_POOL}"' in block
    assert '""' in block  # no schedule
    assert "--concurrency-limit 1" in block

    deployment = _read(f"pipelines/deployments/{name.replace('-', '_')}.yaml")
    assert f"name: {name}" in deployment
    assert f"entrypoint: {entrypoint}" in deployment
    assert "schedules:" not in deployment


def test_policy_load_deployment_defaults_to_a_dry_run():
    deployment = _read("pipelines/deployments/source_policy_initial_load.yaml")
    assert "dry_run: true" in deployment
    assert "force: false" in deployment
    assert "actor:" not in deployment.split("parameters:")[1].split("concurrency")[0]
