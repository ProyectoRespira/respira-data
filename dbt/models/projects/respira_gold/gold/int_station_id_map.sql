{{ config(materialized='view') }}

-- Canonical station -> the id exposed as stations.id.
--
-- The id comes from respira_control.station_id_registry, which the pipeline
-- fills before this project runs (pipelines/tasks/station_registry.py). It used
-- to be a row_number() over station_code, which renumbered every station sorted
-- after a newly added one: links, backend associations and the incremental
-- station_readings_gold rows keyed on station_id all drifted with it.
--
-- The join is inner on purpose. A station without a registry row is left out
-- here instead of being given a made-up or null id, so it never reaches gold
-- (a null station_id would be merged into station_readings_gold as new rows on
-- every run). The relationships test on int_air_quality_stations.code makes
-- that gap fail the project tests rather than pass silently.

with stations as (
  select
    id as core_station_id,
    code as station_code
  from {{ ref('int_air_quality_stations') }}
),

registry as (
  select
    station_code,
    station_id
  from {{ source('respira_control', 'station_id_registry') }}
)

select
  s.core_station_id,
  s.station_code,
  r.station_id::bigint as project_station_id
from stations s
join registry r
  on r.station_code = s.station_code
