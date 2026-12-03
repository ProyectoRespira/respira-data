{{ config(materialized='view') }}

{{ project_serving_int_station_status_overrides('respira_private') }}
