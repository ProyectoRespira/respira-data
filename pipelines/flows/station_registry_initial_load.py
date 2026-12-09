"""One-off cutover: seed respira_control.station_id_registry from gold.

Run once per environment, after DATA 01's tables exist and before the first
project_pipeline run that reads the registry (that run refuses to start while
the registry is empty and gold already has stations). It reads the
``station_code -> id`` pairs ``respira_gold.stations`` exposes today straight
from the database, so no code or id is ever written to Git, and keeps them as
the permanent ids.

Defaults to a dry run that only reports. With ``dry_run=False`` it inserts the
missing pairs, moves station_id_seq past the largest station id stored in any
project table (and past ``min_next_station_id - 1`` when given), and writes the
station_id_registry_seed row the registry sync requires. Any ambiguity -- a
repeated or missing code or id in gold, or a pair that contradicts the
registry -- aborts the run without writing anything. An empty gold
``stations`` is refused unless ``confirm_empty_gold`` is set (fresh
environments only).

Locally: ``python -m pipelines.flows.station_registry_initial_load [--apply]
[--confirm-empty-gold] [--min-next-station-id N]``.
"""

from __future__ import annotations

import argparse

from pipelines.compat import flow, get_run_logger
from pipelines.config.projects import get_project_config
from pipelines.config.settings import get_settings
from pipelines.tasks.db import get_engine
from pipelines.tasks.station_registry import (
    InitialLoadAmbiguityError,
    load_station_registry_from_gold,
)


@flow(name="station_registry_initial_load")
def station_registry_initial_load(
    dry_run: bool = True,
    project_code: str = "respira_gold",
    confirm_empty_gold: bool = False,
    min_next_station_id: int | None = None,
) -> dict:
    logger = get_run_logger()
    settings = get_settings()
    project = get_project_config(project_code)
    engine = get_engine(settings)
    mode = "dry run" if dry_run else "apply"

    try:
        with engine.begin() as connection:
            result = load_station_registry_from_gold(
                connection,
                schema_name=project.schema_name,
                dry_run=dry_run,
                confirm_empty_gold=confirm_empty_gold,
                min_next_station_id=min_next_station_id,
            )
    except InitialLoadAmbiguityError as exc:
        for line in exc.plan.report_lines():
            logger.error("station registry initial load (%s): %s", mode, line)
        raise
    finally:
        engine.dispose()

    for line in result.plan.report_lines():
        logger.info("station registry initial load (%s): %s", mode, line)
    logger.info(
        "station registry initial load (%s): largest station id in use=%s",
        mode,
        result.max_id_in_use,
    )
    if not dry_run:
        logger.info(
            "station registry initial load applied; next new station_id=%s",
            result.next_station_id,
        )

    return {
        "dry_run": dry_run,
        "to_insert": len(result.plan.to_insert),
        "already_registered": len(result.plan.already_registered),
        "registry_only": len(result.plan.registry_only),
        "max_id_in_use": result.max_id_in_use,
        "next_station_id": result.next_station_id,
    }


def _main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Write the registry. Without it the flow only reports.",
    )
    parser.add_argument("--project-code", default="respira_gold")
    parser.add_argument(
        "--confirm-empty-gold",
        action="store_true",
        help="Fresh environment only: seed the registry although gold stations is empty.",
    )
    parser.add_argument(
        "--min-next-station-id",
        type=int,
        default=None,
        help="Lowest id a new station may get, e.g. above ids only the webapp still uses.",
    )
    args = parser.parse_args()
    station_registry_initial_load(
        dry_run=not args.apply,
        project_code=args.project_code,
        confirm_empty_gold=args.confirm_empty_gold,
        min_next_station_id=args.min_next_station_id,
    )


if __name__ == "__main__":
    _main()
