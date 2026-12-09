{{ config(materialized='view') }}

{{ project_serving_int_project_data_sources('respira_private') }}
