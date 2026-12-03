{{ config(materialized='view') }}

{{ project_serving_int_measurements_hourly('respira_private') }}
