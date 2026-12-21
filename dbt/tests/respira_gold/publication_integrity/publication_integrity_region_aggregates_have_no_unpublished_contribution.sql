-- ROUTING_MODE=enforce: no region aggregate in respira_gold carries the
-- contribution of a station the run's routing snapshot does not publish
-- (DATA 08).
--
-- region_readings_gold averages, per region and hour, the latest reading of
-- each of the region's stations within region_station_freshness_hours. So in
-- a clean gold every value that went into a row is a reading of a published
-- station of that region, dated in that window and not before its
-- publish_from. This test bounds each row by those readings:
--
-- * a row with no such reading at all was built from unpublished stations
--   only;
-- * a region max above the highest such reading, or an average outside their
--   range, needs a value from somewhere else: an unpublished station.
--
-- These are necessary conditions, not a full recomputation: a private value
-- that happens to fall inside the published range is not caught. Recomputing
-- exactly is not possible from current tables, because region_readings_gold
-- keeps rows computed while other stations were on, and turning a station off
-- is not a privacy change. The reconciliation (DATA 07) recomputes the
-- aggregates it touches; this test catches the rows it missed.
--
-- Bounded to the last publication_integrity_lookback_days days (default 3,
-- longer than the model's 2-day incremental lookback) so it is cheap enough
-- for every run; pass 0 to check the whole history, e.g. after a
-- reconciliation. Report mode returns nothing: gold aggregates include every
-- station there by design. Rows report region ids and hours only.

{%- set mode = publication_integrity_mode() | trim -%}
{%- set run_id = publication_integrity_run_id() | trim -%}
{%- set freshness_hours = var('region_station_freshness_hours', 6) | int -%}
{%- set lookback_days = var('publication_integrity_lookback_days', 3) | int -%}
{{ config(severity=('error' if mode == 'enforce' else 'warn')) }}

{% if mode != 'enforce' or not run_id %}
-- Without a run id in enforce mode the stations test already fails the run.
select
  null::bigint as region_id,
  null::timestamptz as date_utc,
  null::text as problem
where false
{% else %}
with published as (
  {{ publication_integrity_published_stations(run_id) }}
),

published_regions as (
  select s.id as station_id, s.region_id, p.publish_from
  from {{ ref('stations') }} s
  join published p
    on p.station_id = s.id
  where s.region_id is not null
),

region_rows as (
  select region_id, date_utc, pm2_5_region_avg, pm2_5_region_max
  from {{ ref('region_readings_gold') }}
  {% if lookback_days > 0 %}
  where date_utc >= now() - interval '{{ lookback_days }} days'
  {% endif %}
),

bounds as (
  select
    rr.region_id,
    rr.date_utc,
    rr.pm2_5_region_avg,
    rr.pm2_5_region_max,
    count(sr.station_id) as published_readings,
    min(sr.pm2_5) as published_pm2_5_min,
    max(sr.pm2_5) as published_pm2_5_max
  from region_rows rr
  left join published_regions pr
    on pr.region_id = rr.region_id
  left join {{ ref('station_readings_gold') }} sr
    on sr.station_id = pr.station_id
   and sr.date_localtime <= rr.date_utc
   and sr.date_localtime >= rr.date_utc - interval '{{ freshness_hours }} hours'
   and sr.date_localtime >= pr.publish_from
  group by 1, 2, 3, 4
)

select region_id, date_utc, 'no published reading in window' as problem
from bounds
where published_readings = 0

union all

select region_id, date_utc, 'pm2_5 max above every published reading'
from bounds
where published_readings > 0
  and pm2_5_region_max is not null
  and (
    published_pm2_5_max is null
    or pm2_5_region_max > published_pm2_5_max + 1e-6 * greatest(1, abs(published_pm2_5_max))
  )

union all

select region_id, date_utc, 'pm2_5 average outside the published range'
from bounds
where published_readings > 0
  and pm2_5_region_avg is not null
  and (
    published_pm2_5_max is null
    or pm2_5_region_avg > published_pm2_5_max + 1e-6 * greatest(1, abs(published_pm2_5_max))
    or pm2_5_region_avg < published_pm2_5_min - 1e-6 * greatest(1, abs(published_pm2_5_min))
  )
{% endif %}
