{{ config(materialized='view') }}

-- Station inventory that pipelines/tasks/station_registry.py copies into
-- respira_control.station_catalog (DATA 03), the one list of air-quality
-- stations that both this pipeline and respira-webapp resolve publication
-- policy against (respira_control.effective_station_policy).
--
-- One row per canonical air-quality station of the project: the same set as
-- int_air_quality_stations, so weather stations (Meteostat) never appear and a
-- policy can never be set on them. Coordinates are left out on purpose: the
-- webapp does not need them, and for a private station they are sensitive.
--
-- station_id is the registry id; it is null only if the registry sync did not
-- run, and the NOT NULL on station_catalog.station_id then fails the copy.

with stations as (
  select
    id,
    code,
    name,
    properties
  from {{ ref('int_air_quality_stations') }}
),

-- Canonical status, before project-level operator holds
-- (int_station_status_overrides). A hold is a gold publishing decision that the
-- webapp already sees in station_overrides, not a property of the station.
canonical_stations as (
  select
    id,
    status
  from {{ ref('dim_stations') }}
),

-- Sources a station's streams come from. Policy resolution needs all of them:
-- a station only inherits publication when every one of its sources is public.
station_sources as (
  select
    streams.station_id,
    array_agg(
      distinct sources.data_source_name::text
      order by sources.data_source_name::text
    ) as source_codes
  from {{ ref('int_project_streams') }} streams
  join {{ ref('int_project_data_sources') }} sources
    on sources.data_source_id = streams.data_source_id
  group by streams.station_id
),

registry as (
  select
    station_code,
    station_id
  from {{ source('respira_control', 'station_id_registry') }}
),

regions as (
  select
    station_code,
    region_code
  from {{ ref('int_station_regions') }}
)

select
  s.code::varchar(255) as station_code,
  r.station_id::bigint as station_id,
  ({{ station_display_name('s.properties', 's.name') }})::text as name,
  coalesce(ss.source_codes, array[]::text[]) as source_codes,
  reg.region_code::text as region_code,
  coalesce(cs.status = 'active', false) as is_active
from stations s
left join canonical_stations cs
  on cs.id = s.id
left join station_sources ss
  on ss.station_id = s.id
left join registry r
  on r.station_code = s.code
left join regions reg
  on reg.station_code = s.code
