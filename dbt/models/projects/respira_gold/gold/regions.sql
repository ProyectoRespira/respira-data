{{ config(materialized='table') }}

{{ project_serving_regions('respira_gold', published_only=gold_routing_enforced()) }}
