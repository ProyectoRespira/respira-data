"""One-off rollout step: load the initial source publication policies (DATA 09).

Makes ``airelibre_airbyte``, ``fiuna_airbyte``, ``mades_open_airbyte`` and
``respira_airbyte`` public from an early ``publish_from`` (default
2000-01-01 UTC), so switching ``ROUTING_MODE`` to ``enforce`` changes nothing
visible. Writes each policy and its audit row the way the respira-webapp Admin
does; see ``pipelines/tasks/source_policy_load.py`` for the rules, and
docs/routing-cutover-runbook.md for where this sits in the rollout.

Defaults to a dry run that reports what would change and rolls back. With
``dry_run=False`` it writes. It is idempotent: a source whose policy already
says the same is skipped without an audit row. A source whose policy differs
(set in the Admin) is a conflict and fails the run, dry or not, unless
``force`` is set. A source that feeds no catalog station fails the run.

``actor`` is required: the email of the person running the load, recorded as
``updated_by`` and in the audit.

Locally or in the app container:
``python -m pipelines.flows.source_policy_initial_load --actor you@example.org
[--apply] [--force] [--publish-from ISO8601] [--source CODE ...] [--reason TEXT]``.
Exit status 0 on success, 1 when the load is refused.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Callable

from pipelines.compat import flow, get_run_logger
from pipelines.config.settings import get_settings
from pipelines.tasks.db import get_engine
from pipelines.tasks.source_policy_load import (
    DEFAULT_PUBLISH_FROM,
    INITIAL_PUBLIC_SOURCES,
    SourcePolicyConflictError,
    SourcePolicyLoadError,
    SourcePolicyLoadResult,
    load_source_policies,
)


def run_source_policy_load(
    *,
    actor: str,
    dry_run: bool,
    force: bool,
    source_codes: list[str] | None,
    publish_from: str | None,
    reason: str | None,
    emit: Callable[[str], None],
) -> SourcePolicyLoadResult:
    """Run the load and emit its report; raise if it was refused."""
    engine = get_engine(get_settings())
    try:
        result = load_source_policies(
            engine,
            actor=actor,
            source_codes=source_codes,
            publish_from=publish_from,
            reason=reason,
            dry_run=dry_run,
            force=force,
        )
    except SourcePolicyConflictError as exc:
        for line in exc.result.report_lines():
            emit(line)
        raise
    finally:
        engine.dispose()

    for line in result.report_lines():
        emit(line)
    if result.conflicts:
        # Dry run: report everything, then fail like the apply would.
        raise SourcePolicyConflictError(result)
    return result


@flow(name="source_policy_initial_load")
def source_policy_initial_load(
    actor: str,
    dry_run: bool = True,
    force: bool = False,
    source_codes: list[str] | None = None,
    publish_from: str | None = None,
    reason: str | None = None,
) -> dict:
    logger = get_run_logger()
    mode = "dry run" if dry_run else "apply"
    result = run_source_policy_load(
        actor=actor,
        dry_run=dry_run,
        force=force,
        source_codes=source_codes,
        publish_from=publish_from,
        reason=reason,
        emit=lambda line: logger.info("source policy load (%s): %s", mode, line),
    )
    return {
        "dry_run": result.dry_run,
        "force": result.force,
        "publish_from": result.publish_from.isoformat(),
        "written": [a.source_code for a in result.writes],
        "unchanged": [a.source_code for a in result.actions if a.action == "unchanged"],
        "public_after": result.after.public,
        "default_private_after": result.after.default_private,
    }


def _main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--actor",
        required=True,
        help="Email of the person running the load (updated_by and audit actor).",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Write the policies. Without it the load only reports and rolls back.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Overwrite existing policies that differ (audited with the old value).",
    )
    parser.add_argument(
        "--source",
        dest="source_codes",
        action="append",
        default=None,
        help=(
            "Source code to make public; repeat for several. Default: "
            + ", ".join(INITIAL_PUBLIC_SOURCES)
        ),
    )
    parser.add_argument(
        "--publish-from",
        default=None,
        help=f"ISO 8601 with offset. Default: {DEFAULT_PUBLISH_FROM.isoformat()}",
    )
    parser.add_argument("--reason", default=None, help="Reason stored with the policy.")
    args = parser.parse_args(argv)
    try:
        run_source_policy_load(
            actor=args.actor,
            dry_run=not args.apply,
            force=args.force,
            source_codes=args.source_codes,
            publish_from=args.publish_from,
            reason=args.reason,
            emit=print,
        )
    except SourcePolicyLoadError as exc:
        print(f"REFUSED: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(_main())
