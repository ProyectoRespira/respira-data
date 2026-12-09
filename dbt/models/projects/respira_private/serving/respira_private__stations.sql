{{ config(
  materialized='table',
  pre_hook="{{ assert_station_id_registry_not_empty() }}"
) }}

{{ project_serving_stations('respira_private') }}
