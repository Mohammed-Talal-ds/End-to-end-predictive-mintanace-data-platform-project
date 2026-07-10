USE predictive_maintenance;

-- ============================================================================
-- 1. BASE TABLES
-- ============================================================================

CREATE TABLE IF NOT EXISTS predictions
(
    timestamp DateTime,
    machine_id UInt32,
    model String,
    age UInt16,
    prediction UInt8,
    failure_probability Float32
)
ENGINE = MergeTree()
ORDER BY (machine_id, timestamp);


-- ============================================================================
-- 2. MACHINE HEALTH METRICS (TRENDS OVER TIME)
-- ============================================================================

CREATE TABLE IF NOT EXISTS machine_health
(
    machine_id UInt32,
    hour DateTime,
    avg_probability AggregateFunction(avg, Float32),
    max_probability AggregateFunction(max, Float32),
    total_predictions AggregateFunction(count),
    last_prediction AggregateFunction(max, DateTime)
)
ENGINE = AggregatingMergeTree()
ORDER BY (machine_id, hour);

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_machine_health
TO machine_health
AS
SELECT
    machine_id,
    toStartOfHour(timestamp) AS hour,
    avgState(failure_probability) AS avg_probability,
    maxState(failure_probability) AS max_probability,
    countState() AS total_predictions,
    maxState(timestamp) AS last_prediction
FROM predictions
GROUP BY machine_id, hour;


-- ============================================================================
-- 3. PERIODIC METRICS (HOURLY & DAILY)
-- ============================================================================

-- Hourly Metrics
CREATE TABLE IF NOT EXISTS hourly_metrics
(
    hour DateTime,
    total_records AggregateFunction(count),
    total_failures AggregateFunction(sum, UInt8),
    avg_probability AggregateFunction(avg, Float32)
)
ENGINE = AggregatingMergeTree()
ORDER BY hour;

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_hourly_metrics
TO hourly_metrics
AS
SELECT
    toStartOfHour(timestamp) AS hour,
    countState() AS total_records,
    sumState(prediction) AS total_failures,
    avgState(failure_probability) AS avg_probability
FROM predictions
GROUP BY hour;

-- Daily Metrics
CREATE TABLE IF NOT EXISTS daily_metrics
(
    day Date,
    total_records AggregateFunction(count),
    total_failures AggregateFunction(sum, UInt8),
    avg_probability AggregateFunction(avg, Float32)
)
ENGINE = AggregatingMergeTree()
ORDER BY day;

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_daily_metrics
TO daily_metrics
AS
SELECT
    toDate(timestamp) AS day,
    countState() AS total_records,
    sumState(prediction) AS total_failures,
    avgState(failure_probability) AS avg_probability
FROM predictions
GROUP BY day;


-- ============================================================================
-- 4. ALERT STATISTICS
-- ============================================================================

CREATE TABLE IF NOT EXISTS alert_statistics
(
    machine_id UInt32,
    critical_alerts AggregateFunction(sum, UInt64),
    warning_alerts AggregateFunction(sum, UInt64),
    total_alerts AggregateFunction(count)
)
ENGINE = AggregatingMergeTree()
ORDER BY machine_id;

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_alert_statistics
TO alert_statistics
AS
SELECT
    machine_id,
    sumState(toUInt64(severity = 'CRITICAL')) AS critical_alerts,
    sumState(toUInt64(severity = 'WARNING')) AS warning_alerts,
    countState() AS total_alerts
FROM alerts
GROUP BY machine_id;