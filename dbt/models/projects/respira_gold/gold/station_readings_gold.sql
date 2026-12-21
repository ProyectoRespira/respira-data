{{ config(
  materialized='incremental',
  unique_key=['station_id','date_localtime'],
  incremental_strategy='merge'
) }}

{{ project_serving_station_readings_gold('respira_gold',
  published_only=gold_routing_enforced(),
  rebuild_stations=gold_rebuild_windows()['stations']
) }}
