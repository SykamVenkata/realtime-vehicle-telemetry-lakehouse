-- Queries behind the fleet dashboard (Databricks SQL or Power BI DirectQuery).

-- 1. Live fleet status: each vehicle's latest minute in the last 15 minutes
SELECT vehicle_id, powertrain, window_start, avg_speed_kph, max_engine_temp_c,
       min_energy_pct, last_lat, last_lon
FROM (
  SELECT *, row_number() OVER (PARTITION BY vehicle_id ORDER BY window_start DESC) AS rn
  FROM telemetry.gold.vehicle_minute_metrics
  WHERE window_start >= current_timestamp() - INTERVAL 15 MINUTES
)
WHERE rn = 1;

-- 2. Alerts per type over the last hour, by 5-minute bucket
SELECT window(event_ts, '5 minutes').start AS bucket, alert_type, count(*) AS alerts
FROM telemetry.gold.vehicle_alerts
WHERE event_ts >= current_timestamp() - INTERVAL 1 HOUR
GROUP BY ALL
ORDER BY bucket, alert_type;

-- 3. Vehicles running hot right now (candidates for proactive service)
SELECT vehicle_id, max(max_engine_temp_c) AS peak_temp_c, sum(km_driven) AS km_last_hour
FROM telemetry.gold.vehicle_minute_metrics
WHERE window_start >= current_timestamp() - INTERVAL 1 HOUR
GROUP BY vehicle_id
HAVING peak_temp_c > 110
ORDER BY peak_temp_c DESC;

-- 4. Daily fleet trend
SELECT event_date, powertrain, active_vehicles, km_driven, harsh_brakes,
       vehicles_with_dtc, vehicles_overheated
FROM telemetry.gold.fleet_daily_summary
ORDER BY event_date DESC, powertrain;

-- 5. Data quality: share of events quarantined, by rule, today
SELECT rule, count(*) AS records
FROM telemetry.silver.vehicle_telemetry_quarantine
LATERAL VIEW explode(dq_failed_rules) AS rule
WHERE quarantine_date = current_date()
GROUP BY rule
ORDER BY records DESC;

-- 6. Freshness: p50 / p95 seconds from reading on the vehicle to Silver, last hour
SELECT percentile_approx(ingest_delay_s, array(0.5, 0.95)) AS p50_p95_seconds
FROM telemetry.silver.vehicle_telemetry
WHERE ingested_at >= current_timestamp() - INTERVAL 1 HOUR;

-- ---------------------------------------------------------------------------
-- Pipeline observability (telemetry.monitoring)
-- ---------------------------------------------------------------------------

-- 7. Throughput and batch duration per streaming query, by minute, last hour
SELECT date_trunc('MINUTE', progress_ts) AS minute, query_name,
       sum(num_input_rows) AS rows_in,
       round(avg(processed_rows_per_s)) AS avg_processed_per_s,
       round(max(batch_duration_ms) / 1000, 1) AS max_batch_s
FROM telemetry.monitoring.stream_progress
WHERE event = 'progress' AND progress_ts >= current_timestamp() - INTERVAL 1 HOUR
GROUP BY ALL
ORDER BY minute, query_name;

-- 8. Event Hubs backlog and streaming state size over the last hour
SELECT date_trunc('MINUTE', progress_ts) AS minute, query_name,
       max(source_offsets_behind) AS offsets_behind,
       max(state_rows) AS state_rows,
       round(max(state_memory_bytes) / 1048576, 1) AS state_mb
FROM telemetry.monitoring.stream_progress
WHERE event = 'progress' AND progress_ts >= current_timestamp() - INTERVAL 1 HOUR
GROUP BY ALL
ORDER BY minute, query_name;

-- 9. Latest result of every health check (the status board)
SELECT check_name, subject, status, value, threshold, message, checked_at
FROM telemetry.monitoring.pipeline_health
WHERE checked_at = (SELECT max(checked_at) FROM telemetry.monitoring.pipeline_health)
ORDER BY CASE status WHEN 'CRITICAL' THEN 0 WHEN 'WARN' THEN 1 ELSE 2 END, check_name, subject;

-- 10. Query failures and restarts, last 7 days
SELECT progress_ts, job, query_name, event, error
FROM telemetry.monitoring.stream_progress
WHERE event IN ('started', 'terminated') AND progress_date >= current_date() - 7
ORDER BY progress_ts DESC;
