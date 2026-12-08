-- Rideau Canal Skateway: 5-minute aggregations per location with a safety status.
-- Input  [iothub-input]  : IoT Hub, JSON messages from the three sensors.
-- Output [cosmos-output] : Cosmos DB RideauCanalDB / SensorAggregations (document id column = id).
-- Output [blob-output]   : Blob container historical-data, path aggregations/{date}/{time}, line-separated JSON.

WITH Aggregated AS (
    SELECT
        location,
        System.Timestamp() AS windowEnd,
        ROUND(AVG(iceThickness), 2)        AS avgIceThickness,
        MIN(iceThickness)                  AS minIceThickness,
        MAX(iceThickness)                  AS maxIceThickness,
        ROUND(AVG(surfaceTemperature), 2)  AS avgSurfaceTemperature,
        MIN(surfaceTemperature)            AS minSurfaceTemperature,
        MAX(surfaceTemperature)            AS maxSurfaceTemperature,
        MAX(snowAccumulation)              AS maxSnowAccumulation,
        ROUND(AVG(externalTemperature), 2) AS avgExternalTemperature,
        COUNT(*)                           AS readingCount
    FROM [iothub-input] TIMESTAMP BY [timestamp]
    GROUP BY location, TumblingWindow(minute, 5)
),
WithStatus AS (
    SELECT
        CONCAT(location, '-', CAST(windowEnd AS nvarchar(max))) AS id,
        location,
        windowEnd,
        avgIceThickness, minIceThickness, maxIceThickness,
        avgSurfaceTemperature, minSurfaceTemperature, maxSurfaceTemperature,
        maxSnowAccumulation,
        avgExternalTemperature,
        readingCount,
        -- Safe: ice >= 30 cm and surface <= -2 C; Caution: ice >= 25 cm and surface <= 0 C; else Unsafe
        CASE
            WHEN avgIceThickness >= 30 AND avgSurfaceTemperature <= -2 THEN 'Safe'
            WHEN avgIceThickness >= 25 AND avgSurfaceTemperature <= 0 THEN 'Caution'
            ELSE 'Unsafe'
        END AS safetyStatus
    FROM Aggregated
)

-- Fast access for the dashboard
SELECT * INTO [cosmos-output] FROM WithStatus

-- Historical archive
SELECT * INTO [blob-output] FROM WithStatus
