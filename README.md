# Rideau Canal Skateway: Real-time Monitoring System

A real-time data streaming and visualization system for the National Capital Commission (NCC). Three simulated IoT sensors on the Rideau Canal Skateway send ice and weather readings to Azure IoT Hub; Azure Stream Analytics turns them into 5-minute aggregations with a safety status, stores them in Azure Cosmos DB for the dashboard and archives them in Azure Blob Storage; a web dashboard on Azure App Service shows the live condition of each location.

## 1. Student Information

| | |
|---|---|
| Name | Peng Wang |
| Student ID | 041107730 |
| Course | CST8916 Remote Data and Real-time Applications, Fall 2026 |

| Repository | Link |
|---|---|
| Documentation (this repository) | <https://github.com/peng2026-cloud/rideau-canal-monitoring> |
| Sensor simulation | <https://github.com/peng2026-cloud/rideau-canal-sensor-simulation> |
| Web dashboard | <https://github.com/peng2026-cloud/rideau-canal-dashboard> |

All links, including the video, are also in [LINKS.md](LINKS.md).

## 2. Scenario Overview

**Problem.** The Rideau Canal Skateway is only safe when the ice is thick enough and the surface stays frozen. Conditions differ along the canal and change during the day, so the NCC needs current, per-location readings instead of occasional manual checks.

**Objectives.**

1. Collect ice thickness, surface temperature, snow accumulation and external temperature from Dow's Lake, Fifth Avenue and NAC every 10 seconds.
2. Aggregate the readings in 5-minute windows and classify each location as Safe, Caution or Unsafe.
3. Keep the latest aggregations in a fast database for the dashboard and archive every aggregation for later analysis.
4. Show the live condition of each location, an overall status and the last hour's trend on a public web dashboard.

## 3. System Architecture

![Architecture diagram](architecture/architecture-diagram.png)

### Data flow

| Step | From → To | What happens |
|---|---|---|
| 1 | Sensor simulator → IoT Hub | Each sensor (device `dows-lake`, `fifth-avenue`, `nac`) sends one JSON reading every 10 seconds over MQTT with its own device connection string. |
| 2 | IoT Hub → Stream Analytics | The job reads the built-in endpoint through its own consumer group `asa` (input `iothub-input`), using the event's `timestamp` as event time. |
| 3 | Stream Analytics → Cosmos DB | Every 5 minutes the job writes one aggregation per location to `RideauCanalDB` / `SensorAggregations` (output `cosmos-output`). |
| 4 | Stream Analytics → Blob Storage | The same rows are appended as line-separated JSON to `historical-data/aggregations/{date}/{time}` (output `blob-output`). |
| 5 | Cosmos DB → App Service | The Express server queries the newest and last-hour aggregations per location with `@azure/cosmos`. |
| 6 | App Service → browser | The page calls the JSON API every 30 seconds and redraws the cards, status bar and charts. |

### Azure services used

| Service | Resource | Configuration | Why |
|---|---|---|---|
| Azure IoT Hub | `rideau-pw-iothub` | Free F1, 2 partitions, 3 devices with symmetric keys, consumer group `asa` | Per-device identity and secure device-to-cloud ingestion; F1 covers 8,000 messages a day. |
| Azure Stream Analytics | `rideau-pw-asa` | Standard V2, 1/3 streaming unit, 1 input, 2 outputs | SQL-like windowed aggregation without managing servers. |
| Azure Cosmos DB for NoSQL | `rideau-pw-cosmos-wus` | Free tier, database throughput 400 RU/s, partition key `/location` | Low-latency point and per-location queries for the dashboard; one partition per location matches the dashboard's queries. |
| Azure Blob Storage | `rideaupwarchive` | StorageV2, LRS, private container `historical-data` | Cheap long-term archive of every aggregation. |
| Azure App Service | `rideau-pw-dashboard` | Linux, Free F1, Node 22 LTS | Hosts the dashboard without a VM; app settings hold the Cosmos DB key. |

All resources are in resource group `rideau-canal-rg` in Canada Central, except the Cosmos DB account, which is in West US (see [Challenges](#9-challenges-and-solutions)).

## 4. Implementation Overview

### 4.1 IoT sensor simulation

Repository: [rideau-canal-sensor-simulation](https://github.com/peng2026-cloud/rideau-canal-sensor-simulation). One Python process starts a thread per sensor. Each reading is a random walk pulled back towards the location's baseline, so values drift like real data; the baselines make Dow's Lake usually Safe, Fifth Avenue usually Caution and NAC move between Caution and Unsafe. Message example:

```json
{"deviceId": "nac", "location": "NAC", "timestamp": "2026-12-08T17:24:02Z", "iceThickness": 24.5, "surfaceTemperature": 0.23, "snowAccumulation": 1.76, "externalTemperature": -2.92}
```

### 4.2 Azure IoT Hub configuration

- Tier F1, region Canada Central; devices `dows-lake`, `fifth-avenue`, `nac` with symmetric-key (SAS) authentication.
- Consumer group `asa` reserved for the Stream Analytics job, so other readers (for example the portal's message view) do not compete with it.
- Local (SAS) authentication turned on, because new hubs are created with it disabled.

### 4.3 Stream Analytics job

Input `iothub-input` (IoT Hub, shared access policy `service`, consumer group `asa`, JSON, UTF-8), outputs `cosmos-output` and `blob-output`. The query ([stream-analytics/query.sql](stream-analytics/query.sql)):

```sql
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
        location, windowEnd,
        avgIceThickness, minIceThickness, maxIceThickness,
        avgSurfaceTemperature, minSurfaceTemperature, maxSurfaceTemperature,
        maxSnowAccumulation, avgExternalTemperature, readingCount,
        CASE
            WHEN avgIceThickness >= 30 AND avgSurfaceTemperature <= -2 THEN 'Safe'
            WHEN avgIceThickness >= 25 AND avgSurfaceTemperature <= 0 THEN 'Caution'
            ELSE 'Unsafe'
        END AS safetyStatus
    FROM Aggregated
)
SELECT * INTO [cosmos-output] FROM WithStatus
SELECT * INTO [blob-output] FROM WithStatus
```

- `TumblingWindow(minute, 5)` gives fixed, non-overlapping 5-minute windows per location; `System.Timestamp()` is the window end.
- The safety status is decided on the window averages, checked from the strictest rule down.
- `id` = `{location}-{windowEnd}`, so a restarted job overwrites (upserts) the same document instead of creating duplicates.

### 4.4 Cosmos DB setup

Database `RideauCanalDB` (400 RU/s shared, free tier), container `SensorAggregations`, partition key `/location`; the Stream Analytics output uses `id` as the document ID column. Every dashboard query filters on one location, so it stays inside one partition.

### 4.5 Blob Storage configuration

Container `historical-data` (private), path pattern `aggregations/{date}/{time}` with date format `yyyy/MM/dd` and time format `HH`, JSON serialization in line-separated format: one file per hour, one aggregation per line.

### 4.6 Web dashboard

Repository: [rideau-canal-dashboard](https://github.com/peng2026-cloud/rideau-canal-dashboard). Express serves the static page and four endpoints (`/api/health`, `/api/latest`, `/api/history`, `/api/status`); the page shows three location cards with status badges, the overall status (worst location), two Chart.js trend charts for the last hour and refreshes every 30 seconds.

### 4.7 Azure App Service deployment

Linux F1 plan, runtime Node 22 LTS, app settings `COSMOS_ENDPOINT`, `COSMOS_KEY` (the read-only key) and `SCM_DO_BUILD_DURING_DEPLOYMENT=true`, zip deployment with `az webapp deploy`. Steps: [dashboard README, section 6](https://github.com/peng2026-cloud/rideau-canal-dashboard#6-deployment-to-azure-app-service).

## 5. Repository Links

| | Link |
|---|---|
| Sensor simulation repository | <https://github.com/peng2026-cloud/rideau-canal-sensor-simulation> |
| Web dashboard repository | <https://github.com/peng2026-cloud/rideau-canal-dashboard> |
| Live dashboard | <https://rideau-pw-dashboard.azurewebsites.net> |

The Azure resources are deleted after submission to stop charges, so the live link may no longer respond; the screenshots and the video show the dashboard running.

## 6. Video Demonstration

🎥 [Watch Demo Video](VIDEO_LINK_HERE)

## 7. Setup Instructions

### Prerequisites

- Azure subscription with the resource providers Microsoft.Devices, Microsoft.StreamAnalytics, Microsoft.DocumentDB, Microsoft.Storage and Microsoft.Web registered
- Azure CLI with the `azure-iot` extension, Python 3.10+, Node.js 20+

### High-level steps

1. Create resource group `rideau-canal-rg` (Canada Central).
2. Create IoT Hub (F1), turn on local authentication, register devices `dows-lake`, `fifth-avenue`, `nac`, add consumer group `asa`.
3. Create a storage account and the private container `historical-data`.
4. Create a Cosmos DB for NoSQL account (free tier), database `RideauCanalDB`, container `SensorAggregations` with partition key `/location`.
5. Create the Stream Analytics job: input `iothub-input`, outputs `cosmos-output` (document ID `id`) and `blob-output` (path `aggregations/{date}/{time}`, line-separated JSON), paste [query.sql](stream-analytics/query.sql), start the job.
6. Run the simulator: [sensor setup](https://github.com/peng2026-cloud/rideau-canal-sensor-simulation#3-installation).
7. Run the dashboard locally, then deploy it to App Service: [dashboard setup](https://github.com/peng2026-cloud/rideau-canal-dashboard#3-installation).

## 8. Results and Analysis

### Screenshots

| # | Evidence |
|---|---|
| 1 | IoT Hub with the three registered devices<br>![IoT Hub devices](screenshots/01-iot-hub-devices.png) |
| 2 | IoT Hub metrics: telemetry messages received<br>![IoT Hub metrics](screenshots/02-iot-hub-metrics.png) |
| 3 | Stream Analytics query editor with the query and live input preview<br>![Stream Analytics query](screenshots/03-stream-analytics-query.png) |
| 4 | Stream Analytics job Running, with input and output events<br>![Stream Analytics running](screenshots/04-stream-analytics-running.png) |
| 5 | Cosmos DB Data Explorer with aggregation documents<br>![Cosmos DB data](screenshots/05-cosmos-db-data.png) |
| 6 | Blob Storage container with the archived files<br>![Blob storage files](screenshots/06-blob-storage-files.png) |
| 7 | Dashboard running locally<br>![Dashboard local](screenshots/07-dashboard-local.png) |
| 8 | Dashboard deployed on Azure App Service<br>![Dashboard on Azure](screenshots/08-dashboard-azure.png) |

### Data analysis

Test run: the simulator ran for 40 minutes on 2026-12-08 (12:28 to 13:08 Eastern, 17:28 to 18:08 UTC) and the Stream Analytics job processed it live.

| Location | Windows (full) | Mean of window averages: ice (cm) | Ice min to max (cm) | Mean surface temp. (°C) | Surface min to max (°C) | Max snow (cm) | Mean external temp. (°C) | Status in every window |
|---|---|---|---|---|---|---|---|---|
| Dow's Lake | 9 (7) | 33.96 | 30.05 to 37.85 | -6.10 | -8.48 to -3.62 | 6.64 | -12.12 | Safe (9 of 9) |
| Fifth Avenue | 9 (7) | 27.81 | 23.35 to 31.57 | -0.95 | -3.60 to 1.46 | 7.40 | -7.17 | Caution (9 of 9) |
| NAC | 9 (7) | 24.97 | 21.58 to 28.48 | 0.24 | -2.82 to 3.06 | 4.61 | -2.94 | Unsafe (9 of 9) |

**Pipeline completeness.**

- 27 aggregations (9 windows × 3 locations) reached Cosmos DB, built from 712 readings.
- The Blob archive holds the same 27 rows: 18 lines in `aggregations/2026/12/08/17/` and 9 in `.../18/`.
- Full windows hold 29 or 30 readings (one every 10 seconds; 29 when a send drifted across a window boundary).
- The first window (5 readings) is partial because the job started mid-window, and the last (24 or 25) is partial because the simulator stopped at 18:08.

**Latency.**

- A window's document appeared in Cosmos DB 7.3 seconds after the window closed on average (minimum 1 s, maximum 27 s for the first window, measured as Cosmos `_ts` minus `windowEnd`).
- With the dashboard's 30-second refresh, a new reading is on screen at most about 5 minutes 40 seconds after it was taken; the 5-minute window dominates that delay.

**Data analysis.**

- **Status is stable per location.** Each location kept one status for the whole run, because the 5-minute average smooths the 10-second noise: single readings at Fifth Avenue reached 31.57 cm and -3.60 °C (Safe values), but no window average did.
- **Surface temperature decides Fifth Avenue.** Its average ice (27.81 cm) passes the 25 cm Caution threshold, so the status is held at Caution by the surface (-0.95 °C, above the -2 °C Safe limit), not by the ice.
- **NAC fails on both rules.** Its average ice (24.97 cm) is just under 25 cm and its average surface (0.24 °C) is above freezing, so it is Unsafe in every window; NAC is also the warmest location outside (-2.94 °C).
- **Thicker ice goes with colder air.** Across the three locations, colder average external temperature goes with thicker ice and a colder surface (Dow's Lake -12.12 °C, 33.96 cm; NAC -2.94 °C, 24.97 cm). This pattern comes from the simulator's baselines, which were set to be physically plausible; with real sensors this is the relationship to check first.

**System performance.**

- IoT Hub received a steady 18 messages a minute (3 devices × 6), 630 in the metrics hour shown in screenshot 2, well inside the F1 limit for a 40-minute run.
- Stream Analytics at 1/3 streaming unit used about 1% CPU and 24% memory, with a watermark delay under 1 second once running (screenshot 4).
- The dashboard's queries are single-partition (one per location), so each costs a few request units against the 400 RU/s database.

**Reflection.**

- A 5-minute tumbling window is a good trade-off for a safety display: it removes sensor noise, so the badge does not flicker between states, at the cost of up to 5 minutes of delay.
- For real operations, a shorter hopping window or an extra alert on single extreme readings (for example any reading above 0 °C at a Safe location) would catch sudden thaws sooner.

## 9. Challenges and Solutions

| Challenge | Solution |
|---|---|
| Cosmos DB account creation in Canada Central failed with `ServiceUnavailable`: "high demand in Canada Central region". | Created the account in West US; only the dashboard's reads and the job's writes cross regions, which adds a few milliseconds and costs nothing at this volume. |
| The new IoT Hub rejected the device keys: "IotHub has DisableLocalAuth flag set to true". | Turned local authentication on (`az iot hub update --set properties.disableLocalAuth=false`), because the simulator and the Stream Analytics input both use shared access keys. |
| The first 5-minute window had only 5 readings per location, because the job started in the middle of the window. | Expected behaviour of tumbling windows; the analysis uses `readingCount` to tell partial windows from full ones (30 readings). |
| The IoT Hub F1 tier allows 8,000 messages a day, but three sensors every 10 seconds send 25,920 a day. | The simulator takes `--duration`, so it runs only for the test and demo windows. |
| Port 3000 was already used by another app on the development PC. | The server reads `PORT` from the environment, so the local run used `PORT=3100`; App Service sets its own `PORT`. |

## 10. AI Tools Disclosure

- **Tool:** Claude (Anthropic), used through Claude Code.
- **Purpose:** drafting code (simulator, Stream Analytics query, Express server and front end), the architecture figure script, Azure CLI commands and README drafts; troubleshooting the errors listed above.
- **Extent:** the AI-drafted code and text were reviewed, run and tested by me against my own Azure resources; the resource design choices, test runs, screenshots and the video are my own work. Every code file states this at the top.

## 11. References

- Microsoft. (2025). *Azure IoT Hub documentation*. <https://learn.microsoft.com/en-us/azure/iot-hub/>
- Microsoft. (2025). *Stream Analytics windowing functions: Tumbling window*. <https://learn.microsoft.com/en-us/stream-analytics-query/tumbling-window-azure-stream-analytics>
- Microsoft. (2025). *Azure Cosmos DB output from Azure Stream Analytics*. <https://learn.microsoft.com/en-us/azure/stream-analytics/azure-cosmos-db-output>
- Microsoft. (2025). *Blob storage and Azure Data Lake Gen2 output from Stream Analytics*. <https://learn.microsoft.com/en-us/azure/stream-analytics/blob-storage-azure-data-lake-gen2-output>
- Microsoft. (2025). *Deploy files to App Service*. <https://learn.microsoft.com/en-us/azure/app-service/deploy-zip>
- Libraries: `azure-iot-device` (Python), `python-dotenv`, Express 4, `@azure/cosmos` 4, `dotenv`, Chart.js 4, `chartjs-adapter-date-fns`.
- Course material: CST8916 Week 12 IoT Data Streaming lab (IoT Hub → Stream Analytics → Blob Storage).
