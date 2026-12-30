{{ config(
  materialized='incremental',
  unique_key=['station_id','date_localtime'],
  incremental_strategy='merge',
  indexes=[
    {'columns': ['station_id', 'date_localtime']}
  ]
) }}

{{ project_serving_station_readings_gold('respira_gold') }}
