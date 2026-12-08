from __future__ import annotations

import shlex
import subprocess

from pipelines.compat import flow, get_run_logger
from pipelines.config.projects import list_project_configs
from pipelines.config.settings import get_settings
from pipelines.tasks.db import get_engine
from pipelines.tasks.station_registry import sync_station_inventory


def _run_dbt(cmd: list[str], settings, logger) -> None:
    logger.info("Running command: %s", shlex.join(cmd))
    completed = subprocess.run(
        cmd,
        cwd=settings.DBT_PROJECT_DIR,
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.stdout:
        logger.info("stdout (tail): %s", completed.stdout[-3000:])
    if completed.stderr:
        logger.warning("stderr (tail): %s", completed.stderr[-3000:])
    if completed.returncode != 0:
        raise RuntimeError(f"dbt_build failed running: {shlex.join(cmd)}")


@flow(name="dbt_build")
def dbt_build() -> None:
    logger = get_run_logger()
    settings = get_settings()

    for cmd in (
        ["dbt", "deps"],
        ["dbt", "seed", "--full-refresh"],
        ["dbt", "run", "--selector", "canonical_core"],
        ["dbt", "run", "--selector", "canonical_silver"],
    ):
        _run_dbt(cmd, settings, logger)

    engine = get_engine(settings)
    try:
        # Upstream before downstream: respira_private reads gold's
        # int_station_id_map, so it is built after gold.
        for project in list_project_configs():
            # Same order as project_pipeline: stations get their registry id
            # before the project's models read int_station_id_map.
            if project.dbt_station_inventory_selector:
                _run_dbt(
                    [
                        "dbt",
                        "run",
                        "--selector",
                        project.dbt_station_inventory_selector,
                    ],
                    settings,
                    logger,
                )
                inventory = sync_station_inventory(
                    engine, schema_name=project.schema_name
                )
                logger.info(inventory.log_line())
            _run_dbt(
                ["dbt", "run", "--selector", project.dbt_selector], settings, logger
            )
    finally:
        engine.dispose()


if __name__ == "__main__":
    dbt_build()
