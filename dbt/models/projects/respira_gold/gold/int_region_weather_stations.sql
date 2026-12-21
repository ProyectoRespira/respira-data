{{ config(materialized='view') }}

{{ project_serving_int_region_weather_stations('respira_gold', published_only=gold_routing_enforced()) }}
