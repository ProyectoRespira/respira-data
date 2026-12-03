{% macro project_serving_int_station_hourly_wide(project_code) -%}
select
  station_id,
  station_code,
  date_hour as date_localtime,
  avg(case when variable_code = 'pm1' then value_hourly end) as pm1,
  avg(case when variable_code = 'pm25' then value_hourly end) as pm2_5,
  avg(case when variable_code = 'pm10' then value_hourly end) as pm10,
  avg(case when variable_code = 'temperature_c' then value_hourly end) as temperature_c,
  avg(case when variable_code = 'hum' then value_hourly end) as humidity,
  avg(case when variable_code = 'pres' then value_hourly end) as pressure,
  avg(case when variable_code = 'wspd' then value_hourly end) as wind_speed,
  avg(case when variable_code = 'wdir' then value_hourly end) as wind_dir,
  -- Environment variables for the private-sensor panel. Only AirGradient
  -- (respira_airbyte) stations report them. They stop here on purpose:
  -- int_station_hourly_filled and int_weather_hourly_filled pick their columns
  -- by name, so these are neither interpolated, calibrated nor passed to
  -- station_readings_gold or the inference features. Hours without a reading
  -- stay null instead of getting an invented value.
  avg(case when variable_code = 'co2' then value_hourly end) as co2,
  avg(case when variable_code = 'tvoc_index' then value_hourly end) as tvoc_index,
  avg(case when variable_code = 'nox_index' then value_hourly end) as nox_index
from {{ project_ref(project_code, 'int_measurements_hourly') }}
group by 1,2,3
{%- endmacro %}
