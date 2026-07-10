-- 1. Dimension table for Machines
CREATE TABLE machines (
    machineID INT PRIMARY KEY,
    model VARCHAR(50),
    age INT
);

-- 2. Fact table for Hourly Telemetry (Sensor data)
CREATE TABLE telemetry (
    datetime TIMESTAMP,
    machineID INT REFERENCES machines(machineID),
    volt NUMERIC,
    rotate NUMERIC,
    pressure NUMERIC,
    vibration NUMERIC,
    PRIMARY KEY (datetime, machineID)
);


-- 4. Log table for Maintenance events
CREATE TABLE maint (
    datetime TIMESTAMP,
    machineID INT REFERENCES machines(machineID),
    comp VARCHAR(50)
);

-- 5. Ground truth table for Failures (Your Label Target)
CREATE TABLE failures (
    datetime TIMESTAMP,
    machineID INT REFERENCES machines(machineID),
    failure VARCHAR(50)
);