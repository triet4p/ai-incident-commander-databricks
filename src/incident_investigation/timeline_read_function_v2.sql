-- Read-only UC table function for one pinned Gold timeline slice (second version).
--
-- The caller may only narrow the two closed arguments below. Incident,
-- environment, cutoff, window, source batch, evidence type, service and the
-- one-row page limit are constants in the body, so no argument can widen or
-- move the slice and an out-of-contract argument returns no row (and therefore
-- no reference) instead of a different slice. The function body is a single
-- SELECT over the Gold timeline in its pinned column order; SQL functions run
-- with the function owner's privileges, so a caller needs EXECUTE on this
-- function plus USE CATALOG / USE SCHEMA on its parents, while the owner
-- needs SELECT on the Gold table. This version is a separate function object:
-- deploying it never replaces or alters the first version.

CREATE OR REPLACE FUNCTION ai_incident_commander.gold_layer.read_incident_timeline_v2(
  p_evidence_type STRING DEFAULT 'ALERT_EVENT'
    COMMENT 'Closed argument: only ALERT_EVENT (or NULL for the pinned slice) returns a row',
  p_service_id STRING DEFAULT 'checkout-api'
    COMMENT 'Closed argument: only checkout-api (or NULL for the pinned slice) returns a row'
)
RETURNS TABLE (
  incident_id STRING,
  diagnostic_cutoff_utc TIMESTAMP,
  evidence_type STRING,
  evidence_id STRING,
  source_version INT,
  environment_id STRING,
  service_id STRING,
  event_time_utc TIMESTAMP,
  source_available_at_utc TIMESTAMP,
  observation_summary STRING,
  metric_name STRING,
  measurement_value DECIMAL(20, 6),
  measurement_unit STRING,
  source_name STRING,
  source_record_id STRING,
  source_batch_id STRING,
  payload_sha256 STRING,
  business_sha256 STRING,
  contract_version STRING,
  generator_version STRING,
  seed BIGINT,
  ingested_at_utc TIMESTAMP
)
LANGUAGE SQL
READS SQL DATA
COMMENT 'Pinned read-only Gold timeline slice: one incident, environment, cutoff, window and source batch; fixed one-row page, no cursor in this version'
RETURN
SELECT
  incident_id,
  diagnostic_cutoff_utc,
  evidence_type,
  evidence_id,
  source_version,
  environment_id,
  service_id,
  event_time_utc,
  source_available_at_utc,
  observation_summary,
  metric_name,
  measurement_value,
  measurement_unit,
  source_name,
  source_record_id,
  source_batch_id,
  payload_sha256,
  business_sha256,
  contract_version,
  generator_version,
  seed,
  ingested_at_utc
FROM ai_incident_commander.gold_layer.incident_timeline
WHERE incident_id = 'incident-b516f1abb361d29196c56f57'
  AND environment_id = 'synthetic-production'
  AND diagnostic_cutoff_utc = CAST('2030-04-15T14:20:00Z' AS TIMESTAMP)
  AND source_batch_id = 'batch-aeed29fa8bfe485b047bf8c8'
  AND evidence_type = 'ALERT_EVENT'
  AND service_id = 'checkout-api'
  AND (p_evidence_type IS NULL OR p_evidence_type = 'ALERT_EVENT')
  AND (p_service_id IS NULL OR p_service_id = 'checkout-api')
  AND event_time_utc >= CAST('2030-04-15T13:45:00Z' AS TIMESTAMP)
  AND event_time_utc < CAST('2030-04-15T14:30:00Z' AS TIMESTAMP)
  AND source_available_at_utc <= CAST('2030-04-15T14:20:00Z' AS TIMESTAMP)
ORDER BY event_time_utc, evidence_type, evidence_id, source_version
LIMIT 1;
