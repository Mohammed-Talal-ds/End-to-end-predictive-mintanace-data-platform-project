-- 1. Load the core machine metadata
copy machines(machineID, model, age) FROM 'M:/Downlaods/archive/PdM_machines.csv' WITH CSV HEADER;

-- 2. Load the massive hourly sensor telemetry
copy telemetry(datetime, machineID, volt, rotate, pressure, vibration) FROM 'M:/Downlaods/archive/PdM_telemetry.csv' WITH CSV HEADER;

-- 3. Load the error logs
copy errors(datetime, machineID, errorID) FROM 'M:/Downlaods/archive/PdM_errors.csv' WITH CSV HEADER;

-- 4. Load the maintenance tracking logs
copy maint(datetime, machineID, comp) FROM 'M:/Downlaods/archive/PdM_maint.csv' WITH CSV HEADER;

-- 5. Load the target failures log
copy failures(datetime, machineID, failure) FROM 'M:/Downlaods/archive/PdM_failures.csv' WITH CSV HEADER;