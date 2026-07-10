CREATE TABLE IF NOT EXISTS alerts
(

    timestamp DateTime,

    machine_id UInt32,

    model String,

    age UInt8,

    prediction UInt8,

    failure_probability Float32,

    severity String,

    recommended_action String,

    processed_at DateTime

)

ENGINE = MergeTree

ORDER BY (timestamp, machine_id);