{{ config(materialized='view') }}

{{ project_serving_int_station_hourly_aqi('respira_private') }}
