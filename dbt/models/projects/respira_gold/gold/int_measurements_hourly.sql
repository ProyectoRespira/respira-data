{{ config(materialized='view') }}

{{ project_serving_int_measurements_hourly('respira_gold', published_only=gold_routing_enforced()) }}
