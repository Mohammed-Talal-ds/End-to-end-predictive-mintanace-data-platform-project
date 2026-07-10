copy (SELECT t.datetime, t.machineID, t.volt, t.rotate, t.pressure, t.vibration, m.model, m.age, CASE WHEN f.machineID IS NOT NULL THEN 1 ELSE 0 END AS machine_failure FROM telemetry t JOIN machines m ON t.machineID = m.machineID LEFT JOIN (SELECT DISTINCT datetime, machineID FROM failures) f ON t.machineID = f.machineID AND t.datetime = f.datetime) TO 'M:/Downlaods/archive/your_final_training_data.csv' WITH CSV HEADER;


DROP TABLE IF EXISTS training_dataset_24h;

CREATE TABLE training_dataset_24h AS

SELECT
    t.datetime,
    t.machineID,
    t.volt,
    t.rotate,
    t.pressure,
    t.vibration,
    m.model,
    m.age,

    CASE
        WHEN EXISTS (
            SELECT 1
            FROM failures f
            WHERE f.machineID = t.machineID
              AND f.datetime > t.datetime
              AND f.datetime <= t.datetime + INTERVAL '24 hours'
        )
        THEN 1
        ELSE 0
    END AS failure_next_24h

FROM telemetry t
JOIN machines m
    ON t.machineID = m.machineID

ORDER BY t.machineID, t.datetime;


SELECT
    failure_next_24h,
    COUNT(*)
FROM training_dataset_24h
GROUP BY failure_next_24h
ORDER BY failure_next_24h;

COPY training_dataset_24h
TO 'M:/Downlaods/archive/training_dataset_24h.csv'
WITH CSV HEADER;