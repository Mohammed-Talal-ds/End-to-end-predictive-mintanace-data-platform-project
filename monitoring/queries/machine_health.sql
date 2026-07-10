SELECT
    machine_id,
    any(model) AS model,
    any(age) AS age,
    max(timestamp) AS last_seen,
    argMax(failure_probability, timestamp) AS current_probability,
    argMax(prediction, timestamp) AS prediction,
    multiIf(
        current_probability >= 0.80, 'CRITICAL',
        current_probability >= 0.50, 'WARNING',
        'HEALTHY'
    ) AS status
FROM predictions
GROUP BY machine_id
ORDER BY current_probability DESC;



SELECT
    timestamp,
    machine_id,
    failure_probability
FROM predictions
ORDER BY timestamp;


SELECT
    machine_id,
    avg(failure_probability) AS avg_probability
FROM predictions
GROUP BY machine_id
ORDER BY machine_id;


SELECT
    timestamp,
    machine_id,
    prediction,
    failure_probability,
    severity
FROM predictions
ORDER BY timestamp DESC
LIMIT 50;


SELECT

countDistinct(machine_id) AS total_machines,

countIf(failure_probability < 0.50) AS healthy,

countIf(
    failure_probability >= 0.50
    AND failure_probability < 0.80
) AS warning,

countIf(
    failure_probability >= 0.80
) AS critical

FROM
(
    SELECT
        machine_id,
        argMax(failure_probability, timestamp) AS failure_probability
    FROM predictions
    GROUP BY machine_id
);