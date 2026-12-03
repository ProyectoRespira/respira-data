{{ config(materialized='view') }}

{{ project_serving_int_weather_stations('respira_private') }}
