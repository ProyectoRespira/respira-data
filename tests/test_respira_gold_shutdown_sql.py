from __future__ import annotations

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


def _read_model(relative_path: str) -> str:
    return (REPO_ROOT / relative_path).read_text(encoding="utf-8")


def test_station_readings_gold_filters_inactive_air_quality_stations():
    # The model body is shared with respira_private through a macro; the gold
    # model file only calls it for its own project.
    model = _read_model(
        "dbt/models/projects/respira_gold/gold/station_readings_gold.sql"
    )
    sql = _read_model("dbt/macros/project_serving/station_readings_gold.sql")

    # Gold keeps the default only_active_stations=true; it only adds routing.
    assert "project_serving_station_readings_gold('respira_gold'," in model
    assert "only_active_stations" not in model
    assert "project_ref(project_code, 'int_air_quality_stations')" in sql
    assert "where status = 'active'" in sql
    assert "join active_air_quality_stations active_stations" in sql


def test_region_readings_gold_excludes_stations_that_are_off():
    sql = _read_model("dbt/models/projects/respira_gold/gold/region_readings_gold.sql")

    assert "from {{ ref('stations') }}" in sql
    assert "and is_station_on" in sql
