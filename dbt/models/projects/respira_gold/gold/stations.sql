{{ config(
  materialized='table',
  pre_hook=[
    "{{ assert_station_id_registry_not_empty() }}",
    "{{ assert_gold_routing_snapshot() }}",
  ]
) }}

{{ project_serving_stations('respira_gold', published_only=gold_routing_enforced()) }}
