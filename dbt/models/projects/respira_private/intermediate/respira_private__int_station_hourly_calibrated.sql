{{ config(materialized='view') }}

{{ project_serving_int_station_hourly_calibrated('respira_private') }}
