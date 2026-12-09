{{ config(materialized='view') }}

{{ project_serving_int_project_stations('respira_private') }}
