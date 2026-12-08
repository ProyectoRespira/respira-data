{% docs fct_measurements_silver_contract %}

### fct_measurements_silver contract

This table is the canonical silver fact for time series ingestion.

Rules:
- Grain: one row per (stream_id, timestamp).
- timestamp is the silver measurement time after validation/imputation.
- value_parsed is a validated numeric value; missing values are forward-filled from the last valid observation when available for variables whose rule sets allow_null=true (co2, tvoc_index and nox_index set it to false, so their missing values are dropped), while invalid/out-of-range values are excluded.
- source_row_id points to the raw payload stored in int_measurement_payloads for auditability.
- No regular sampling guarantees (gaps and irregular intervals may exist).

{% enddocs %}
