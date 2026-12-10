from __future__ import annotations

import re
from dataclasses import dataclass

from pipelines.config.selectors import (
    SELECTOR_PROJECT_RESPIRA_GOLD,
    SELECTOR_PROJECT_RESPIRA_GOLD_STATION_INVENTORY,
    SELECTOR_PROJECT_RESPIRA_GOLD_TESTS,
    SELECTOR_PROJECT_RESPIRA_PRIVATE,
    SELECTOR_PROJECT_RESPIRA_PRIVATE_TESTS,
)

_SAFE_SQL_IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_.]*$")
_INFERENCE_TABLE_FIELDS = (
    "inference_source_table",
    "inference_runs_table",
    "inference_results_table",
)


@dataclass(frozen=True)
class ProjectConfig:
    project_code: str
    dbt_selector: str
    dbt_tests_selector: str
    schema_name: str
    inference_enabled: bool
    # Only meaningful when inference_enabled: they are interpolated into the
    # inference SQL and the 03_inference_tables.sql DDL. A project without
    # inference leaves them unset, so nothing can provision ML tables in its
    # schema by accident.
    inference_source_table: str | None = None
    inference_runs_table: str | None = None
    inference_results_table: str | None = None
    dbt_seed_selector: str | None = None
    dbt_seed_tests_selector: str | None = None
    # Views the station registry and catalog sync read. When set,
    # project_pipeline builds them, assigns station ids and refreshes
    # respira_control.station_catalog before the project's dbt run.
    dbt_station_inventory_selector: str | None = None
    # Projects that project_pipeline builds right after this one, in the same
    # flow run and from the same routing snapshot. Used for projects that read
    # this one's models.
    downstream_projects: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        for field_name in ("schema_name", *_INFERENCE_TABLE_FIELDS):
            value = getattr(self, field_name)
            if value is None and field_name != "schema_name":
                continue
            if not _SAFE_SQL_IDENTIFIER.match(value):
                raise ValueError(
                    f"ProjectConfig.{field_name} contains unsafe SQL identifier: {value!r}"
                )

        if self.inference_enabled:
            missing = [
                name for name in _INFERENCE_TABLE_FIELDS if getattr(self, name) is None
            ]
            if missing:
                raise ValueError(
                    f"ProjectConfig {self.project_code!r} enables inference but "
                    f"does not set: {', '.join(missing)}"
                )

        if self.project_code in self.downstream_projects:
            raise ValueError(
                f"ProjectConfig {self.project_code!r} lists itself as downstream"
            )


PROJECTS: dict[str, ProjectConfig] = {
    "respira_gold": ProjectConfig(
        project_code="respira_gold",
        dbt_selector=SELECTOR_PROJECT_RESPIRA_GOLD,
        dbt_tests_selector=SELECTOR_PROJECT_RESPIRA_GOLD_TESTS,
        schema_name="respira_gold",
        inference_enabled=True,
        inference_source_table="respira_gold.station_inference_features",
        inference_runs_table="respira_gold.inference_runs",
        inference_results_table="respira_gold.inference_results",
        dbt_station_inventory_selector=SELECTOR_PROJECT_RESPIRA_GOLD_STATION_INVENTORY,
        # No project-scoped seeds: station_status_seed.csv was the only one, and
        # the backoffice's respira_webapp.station_overrides table replaced it.
        # project_pipeline skips the seed stage while these are None.
        #
        # respira_private takes its station ids from gold's int_station_id_map
        # (the registry), so it is built in the same flow run, after gold.
        downstream_projects=("respira_private",),
    ),
    # Institutional serving: regions, stations and station_readings_gold for
    # every air-quality station, public and private, under the same ids as
    # gold, plus station_environment_readings (CO2, VOC, NOx, temperature,
    # humidity), which is never published. No inference, forecasts or regional aggregates. No station
    # inventory selector either: gold's sync already registers every
    # air-quality station, so running it again would only repeat that work.
    "respira_private": ProjectConfig(
        project_code="respira_private",
        dbt_selector=SELECTOR_PROJECT_RESPIRA_PRIVATE,
        dbt_tests_selector=SELECTOR_PROJECT_RESPIRA_PRIVATE_TESTS,
        schema_name="respira_private",
        inference_enabled=False,
    ),
}


def get_project_config(project_code: str) -> ProjectConfig:
    try:
        return PROJECTS[project_code]
    except KeyError as exc:
        supported = ", ".join(sorted(PROJECTS))
        raise ValueError(
            f"Unknown project_code '{project_code}'. Supported values: {supported}"
        ) from exc


def list_project_configs() -> list[ProjectConfig]:
    """Every registered project, upstream before downstream.

    Callers that rebuild every project (canonical_measurement_backfill's
    trailing project run) rely on this order: respira_private reads gold's
    models, so gold has to come first.
    """
    return list(PROJECTS.values())
