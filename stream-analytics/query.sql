-- Rideau Canal Skateway - Stream Analytics query
-- Input  [iot-input]     : sensor readings from Azure IoT Hub (one JSON reading per location every 10 seconds)
-- Output [cosmos-output] : Cosmos DB RideauCanalDB / SensorAggregations (read by the dashboard)
-- Output [blob-output]   : Blob Storage historical-data, path aggregations/{date}/{time} (archive)
--
-- Every 5 minutes (tumbling window), the job makes one summary row per location.
-- The safety status is decided from the 5-minute averages:
--   Safe    : average ice >= 30 cm AND average surface temperature <= -2 C
--   Caution : average ice >= 25 cm AND average surface temperature <= 0 C
--   Unsafe  : all other conditions
-- The two statements are the same; only the output (INTO) is different.

-- 1) Summary rows for the dashboard (Cosmos DB)
SELECT
    -- Document ID = {location}-{timestamp}, for example "NAC-2026-12-05T18:05:00.0000000Z"
    CONCAT(location, '-', CAST(System.Timestamp() AS nvarchar(max))) AS id,
    location,                                        -- also the Cosmos DB partition key (/location)
    System.Timestamp() AS windowEnd,                 -- end time of the 5-minute window (UTC)
    AVG(iceThickness) AS avgIceThickness,
    MIN(iceThickness) AS minIceThickness,
    MAX(iceThickness) AS maxIceThickness,
    AVG(surfaceTemperature) AS avgSurfaceTemperature,
    MIN(surfaceTemperature) AS minSurfaceTemperature,
    MAX(surfaceTemperature) AS maxSurfaceTemperature,
    MAX(snowAccumulation) AS maxSnowAccumulation,
    AVG(externalTemperature) AS avgExternalTemperature,
    COUNT(*) AS readingCount,                        -- about 30 readings (5 minutes / 10 seconds)
    CASE
        WHEN AVG(iceThickness) >= 30 AND AVG(surfaceTemperature) <= -2 THEN 'Safe'
        WHEN AVG(iceThickness) >= 25 AND AVG(surfaceTemperature) <= 0 THEN 'Caution'
        ELSE 'Unsafe'
    END AS safetyStatus
INTO [cosmos-output]
FROM [iot-input] TIMESTAMP BY [timestamp]            -- use the time written by the sensor
GROUP BY location, TumblingWindow(minute, 5)

-- 2) The same summary rows for the archive (Blob Storage)
SELECT
    CONCAT(location, '-', CAST(System.Timestamp() AS nvarchar(max))) AS id,
    location,
    System.Timestamp() AS windowEnd,
    AVG(iceThickness) AS avgIceThickness,
    MIN(iceThickness) AS minIceThickness,
    MAX(iceThickness) AS maxIceThickness,
    AVG(surfaceTemperature) AS avgSurfaceTemperature,
    MIN(surfaceTemperature) AS minSurfaceTemperature,
    MAX(surfaceTemperature) AS maxSurfaceTemperature,
    MAX(snowAccumulation) AS maxSnowAccumulation,
    AVG(externalTemperature) AS avgExternalTemperature,
    COUNT(*) AS readingCount,
    CASE
        WHEN AVG(iceThickness) >= 30 AND AVG(surfaceTemperature) <= -2 THEN 'Safe'
        WHEN AVG(iceThickness) >= 25 AND AVG(surfaceTemperature) <= 0 THEN 'Caution'
        ELSE 'Unsafe'
    END AS safetyStatus
INTO [blob-output]
FROM [iot-input] TIMESTAMP BY [timestamp]
GROUP BY location, TumblingWindow(minute, 5)
