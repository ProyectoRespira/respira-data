{{ config(materialized='view') }}

{{ project_serving_int_air_quality_stations('respira_private') }}
