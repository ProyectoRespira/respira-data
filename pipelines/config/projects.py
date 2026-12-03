from __future__ import annotations

import re
from dataclasses import dataclass

_SAFE_SQL_IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_.]*$")


@dataclass(frozen=True)
class ProjectConfig:
    project_code: str
    dbt_selector: str
    dbt_tests_selector: str
    schema_name: str
    inference_enabled: bool
    inference_source_table: str
    inference_runs_table: str
    inference_results_table: str
    dbt_seed_selector: str | None = None
    dbt_seed_tests_selector: str | None = None
    # Views the station registry and catalog sync read. When set,
    # project_pipeline builds them, assigns station ids and refreshes
    # respira_control.station_catalog before the project's dbt run.
    dbt_station_inventory_selector: str | None = None

    def __post_init__(self) -> None:
        for field_name in (
            "schema_name",
            "inference_source_table",
            "inference_runs_table",
            "inference_results_table",
        ):
            value = getattr(self, field_name)
            if not _SAFE_SQL_IDENTIFIER.match(value):
                raise ValueError(
                    f"ProjectConfig.{field_name} contains unsafe SQL identifier: {value!r}"
                )


PROJECTS: dict[str, ProjectConfig] = {
    "respira_gold": ProjectConfig(
        project_code="respira_gold",
        dbt_selector="project_respira_gold",
        dbt_tests_selector="project_respira_gold_tests",
        schema_name="respira_gold",
        inference_enabled=True,
        inference_source_table="respira_gold.station_inference_features",
        inference_runs_table="respira_gold.inference_runs",
        inference_results_table="respira_gold.inference_results",
        dbt_station_inventory_selector="project_respira_gold_station_inventory",
        # No project-scoped seeds: station_status_seed.csv was the only one, and
        # the backoffice's respira_webapp.station_overrides table replaced it.
        # project_pipeline skips the seed stage while these are None.
    )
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
    return list(PROJECTS.values())
