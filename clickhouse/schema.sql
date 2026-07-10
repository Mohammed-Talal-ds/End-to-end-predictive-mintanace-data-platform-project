CREATE DATABASE IF NOT EXISTS predictive_maintenance;

USE predictive_maintenance;

--------------------------------------------------
-- Prediction Events
--------------------------------------------------

CREATE TABLE IF NOT EXISTS predictions
(
    timestamp DateTime,

    machine_id UInt32,

    model LowCardinality(String),

    age UInt8,

    volt Float32,

    rotate Float32,

    pressure Float32,

    vibration Float32,

    prediction UInt8,

    failure_probability Float32,

    processed_at DateTime DEFAULT now()
)
ENGINE = MergeTree

PARTITION BY toYYYYMM(timestamp)

ORDER BY
(
    machine_id,
    timestamp
)

TTL timestamp + INTERVAL 90 DAY

SETTINGS index_granularity = 8192;

--------------------------------------------------
-- Alert Events
--------------------------------------------------

CREATE TABLE IF NOT EXISTS alerts
(
    timestamp DateTime,

    machine_id UInt32,

    probability Float32,

    alert_level LowCardinality(String),

    processed_at DateTime DEFAULT now()
)
ENGINE = MergeTree

PARTITION BY toYYYYMM(timestamp)

ORDER BY
(
    machine_id,
    timestamp
)

TTL timestamp + INTERVAL 90 DAY;