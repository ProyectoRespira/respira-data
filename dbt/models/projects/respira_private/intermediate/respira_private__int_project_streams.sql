{{ config(materialized='view') }}

{{ project_serving_int_project_streams('respira_private') }}
