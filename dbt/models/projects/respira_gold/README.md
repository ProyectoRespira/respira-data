# Tables in respira_gold

## Backend contract tables

Table respira_gold.regions {
  id integer [primary key]
  name varchar
  region_code varchar [unique]
  bbox varchar
  has_weather_data bool
  has_pattern_data bool

}

Table respira_gold.stations {
  id integer [primary key]
  station_code varchar [unique]
  name varchar
  latitude float
  longitude float
  region_id varchar [ref: > regions.id]
  is_station_on bool
  is_pattern_station bool
}

Table respira_gold.weather_stations {
  id integer [primary key]
  name varchar
  latitude float
  longitude float
  region_id varchar [ref: > regions.id]
}

Table respira_gold.station_readings_gold {
  id serial [primary key]
  station_id integer [ref: > stations.id]
  airnow_id integer [ref: - airnow_readings_silver.id]
  date_localtime timestamptz
  pm_calibrated bool
  pm1 float
  pm2_5 float
  pm10 float
  pm2_5_avg_6h float
  pm2_5_max_6h float
  pm2_5_skew_6h float
  pm2_5_std_6h float
  aqi_pm2_5 float
  aqi_pm10 float
  aqi_level integer
  aqi_pm2_5_max_24h float
  aqi_pm2_5_skew_24h float
  aqi_pm2_5_std_24h float

  Indexes {
    (station_id, date_localtime) [unique]
  }

  Note {
    " Frequency for readings should be 1 hour"
    " AQI columns are derived from rolling 24-hour PM averages."
  }

}

Table respira_gold.inference_runs {
  id uuid [primary key]
  flow_run_id text
  deployment text
  as_of timestamptz
  window_hours integer
  min_points integer
  model_6h_version text
  model_12h_version text
  model_6h_path text
  model_12h_path text
  started_at timestamptz
  ended_at timestamptz
  duration_s integer
  status text
  stations_total integer
  stations_success integer
  stations_skipped integer
  stations_failed integer
  error_summary text
  created_at timestamptz
}

Table respira_gold.inference_results {
  id uuid [primary key]
  inference_run_id uuid [ref: > inference_runs.id]
  station_id integer [ref: > stations.id]
  forecast_6h jsonb
  forecast_12h jsonb
  aqi_input jsonb
  created_at timestamptz
}

### Internal (not part of backend contract)
- `int_region_weather_stations`: assigns each region its nearest available weather feed using the centroid of assigned air-quality stations, or the region bbox center when no stations are assigned.
- `station_inference_features`: wide feature set for inference (station + region + weather).

## Implementation notes (dbt)

### Shared with respira_private
- The project-scoped models that respira_private also builds (the `int_project_*` scope, the hourly station chain, regions, `stations`, `station_readings_gold`) keep their SQL in `dbt/macros/project_serving/<model>.sql`. The files in `gold/` only call the macro with `'respira_gold'`; edit the macro to change either project.
- `int_station_id_map` is not duplicated: respira_private reads this one, so station ids match across both schemas.

### Publication routing (DATA 06)
- `int_published_stations` lists the stations gold may publish in this run: public in the run's routing snapshot (`respira_control.station_routing`, var `routing_run_id`) with `publish_from` not later than the snapshot time.
- `ROUTING_MODE=report` (var `routing_mode`, falling back to the `ROUTING_MODE` environment variable): every model renders the SQL it rendered before routing existed; nothing reads `int_published_stations`.
- `ROUTING_MODE=enforce`: `stations`, `station_readings_gold` (and `int_measurements_hourly` under it, so even the 24-hour AQI never sees data from before `publish_from`), `regions.has_pattern_data`, `int_region_weather_stations` and `measurements_silver_wide` read their stations from `int_published_stations`. `region_readings_gold`, `station_inference_features`, inference and social read those, so they follow. Weather stations are not routed.
- Fail closed: in enforce mode a gold model compiled without `routing_run_id` raises, and the pre-hook of `int_published_stations` (and of `stations`) raises when the snapshot does not exist or was not taken in enforce mode, so `stations` is never replaced by an empty table.
- What the models alone do not do: incremental tables keep the rows earlier runs wrote. Rows of a station that became private, or that predate a later `publish_from`, are removed by the reconciliation step (DATA 07, below); if it has not run, `routing_no_unpublished_station_in_gold` / `routing_no_reading_before_publish_from` fail.

### Visibility reconciliation (DATA 07)
- Enforce mode only, inside `project_pipeline`, around the gold build (`pipelines/tasks/reconciliation.py`).
- Before the build, in one transaction: rows in `stations`, `station_readings_gold`, `station_inference_features` and `inference_results` that the snapshot does not allow (station not published, or dated before its `publish_from`) are found from gold's contents, the regions and dates they fed are recorded in `ops.gold_visibility_reconciliation`, and they are deleted. Forecasts of the affected regions over the affected dates are deleted too (their features carried the removed station's contribution); the inference after the build writes current ones. Stations that became public since the last applied snapshot, or whose `publish_from` moved earlier, get a backfill window from `publish_from`.
- The build receives every pending window as the `gold_rebuild` var (`macros/project_serving/gold_rebuild.sql`): `station_readings_gold` recomputes the listed stations from their start, `region_readings_gold` deletes and recomputes the listed regions over their range (pre-hook), and `station_inference_features` recomputes both. No full refresh.
- After a successful build, gold is verified against the snapshot; only then are the pending records and `respira_control.station_routing_run.applied_at` set. A failure leaves them pending: the next run (or a Prefect retry) rebuilds the same windows, so a retry gives the same result.
- Social posts in enforce mode are blocked until a snapshot is applied, while a record is pending, and while a station of the last applied snapshot is no longer public in the live policy.
- The `int_*` views in this schema (`int_air_quality_stations`, `int_station_id_map`, `int_station_catalog`, ...) list every station, private ones included: the inventory sync and respira_private need them. They are not part of the backend contract.

### Region generation
- If `regions_seed` is empty, each air-quality station becomes its own region.
- `station_region_seed` can override station → region assignments (and can include weather stations too).
- `bbox` format: `min_lon,min_lat,max_lon,max_lat` (degrees).
- Region weather aggregation uses `int_region_weather_stations`; the public `weather_stations` table keeps each weather station's home-region assignment from `int_weather_station_regions`.

### Manual station shutdowns
- The kill switch for eligible air-quality stations is `respira_webapp.station_overrides`, a table written by the **Django backoffice** in respira-webapp (Station Administration → Stations → Activate / Deactivate). It replaced the `station_status_seed` CSV seed; the retired file is kept under `dbt/archive/station_status_seed.csv` for reference.
- `int_station_status_overrides` is still the single project relation consumed downstream. It reads the table as `source('respira_webapp', 'station_overrides')` and emits **only** the rows that hold a station off (`field='is_station_on'` and `value='inactive'`), because downstream a row being present means "force inactive".
- To shut a station down, an operator deactivates it in the backoffice. The next scheduled `project_pipeline` run rebuilds the project models and turns the station off — no deploy, no code change.
- Reactivating in the backoffice writes `value='active'`, which drops the row out of this model. The station's normal derived status applies again on the next run, so it comes back **only if** its source still reports it active and it has reported recently — an override can hold a station off, but cannot bring a silent sensor back.
- `processed` on the table is not used for filtering: an override is a desired state, not an event, so it has to keep applying on every run.
- **DDL ownership.** This pipeline provisions the table; respira-webapp operates it. `warehouse_bootstrap` runs `pipelines/sql/04_station_overrides_table.sql` as `dbtuser`, creating `respira_gold.station_overrides` and granting the backend role (`BACKEND_DB_ROLE`, default `backenduser`) SELECT/INSERT/UPDATE/DELETE plus schema USAGE — never CREATE. That split is deliberate: the pipeline establishes its own runtime dependency before the backend is deployed, and the backend never needs schema-wide table-creation privileges. Failure to provision fails the bootstrap rather than warning, so the flow cannot finish green with the relation missing.
- The SQL definition must stay compatible with Django's `StationOverride` model — columns, types, nullability, constraint and index names. It was derived from `manage.py sqlmigrate api 0005_stationoverride`, not written by hand, and `tests/test_station_overrides_provisioning.py` pins the contract. Note `id` is an IDENTITY column (Django 4.2 emits `GENERATED BY DEFAULT AS IDENTITY`), so there is no separate sequence to grant on.
- `stations.station_code` is exposed on the gold table so the backoffice can address a station by the pipeline's stable key rather than by `id`, which a `row_number()` reshuffles.
- `station_override_codes_are_valid_air_quality_stations` guards against an override naming a station this project does not serve.

### Calibration factors
- If an external `calibration_factors` table exists (schema configurable via `calibration_factors_schema`), dbt reads from it.
- Otherwise dbt falls back to `calibration_factors_seed` (seed uses `station_code`, joined to `dim_stations`).

### Inference tables
- The dbt models for `inference_runs` and `inference_results` are still stubbed and disabled by default.
- The production-shaped tables are created and maintained by the inference pipeline SQL in `pipelines/sql/03_inference_tables.sql`.
- Backend code should treat `run_date` as an application alias over `as_of` when preserving the existing API response shape.
