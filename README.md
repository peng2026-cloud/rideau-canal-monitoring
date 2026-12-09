# CST8916 Final Project: Real-time Monitoring System for Rideau Canal Skateway

## 1. Project Title and Description

| Item | Value |
|---|---|
| Title | Real-time Monitoring System for Rideau Canal Skateway |
| Description | Three simulated IoT sensors send ice and weather readings to Azure IoT Hub every 10 seconds. Azure Stream Analytics aggregates them in 5-minute windows and adds a safety status. Azure Cosmos DB serves the latest data to a web dashboard on Azure App Service, and Azure Blob Storage archives every aggregation. |

## 2. Student Information

### 2.1 Name and student ID

| Item | Value |
|---|---|
| Name | Peng Wang |
| Student ID | 041107730 |
| Course | CST8916 Remote Data and Real-time Applications, Fall 2026 |

### 2.2 Links to all three repositories

| Repository | URL |
|---|---|
| Documentation (this one) | <https://github.com/peng2026-cloud/rideau-canal-monitoring> |
| Sensor simulation | <https://github.com/peng2026-cloud/rideau-canal-sensor-simulation> |
| Web dashboard | <https://github.com/peng2026-cloud/rideau-canal-dashboard> |

## 3. Scenario Overview

### Problem statement

- The National Capital Commission (NCC) must keep skaters safe on the Rideau Canal Skateway.
- Ice thickness and surface temperature differ between Dow's Lake, Fifth Avenue and NAC, and change during the day.
- Manual checks are occasional; the NCC needs current readings per location.

### System objectives

1. Know the ice condition at each location within 5 minutes.
2. Judge Safe, Caution and Unsafe by the same rule at every location.
3. Keep every 5-minute result for later analysis.
4. Let staff see all three locations and the overall status on one page that updates itself.

## 4. System Architecture

### Architecture diagram

![Architecture diagram](architecture/architecture-diagram.png)

### Data flow

- (1) sensors `dows-lake`, `fifth-avenue`, `nac` → send one JSON reading every 10 seconds (MQTT telemetry) → IoT Hub
- (2) IoT Hub → deliver the readings (consumer group `asa`) → Stream Analytics
- (3) Stream Analytics → write one 5-minute result per location (`cosmos-output`) → Cosmos DB
- (4) Stream Analytics → archive the same results as JSON lines (`blob-output`) → Blob Storage
- (5) Cosmos DB → return the latest and last-hour results (SQL query with `@azure/cosmos`) → App Service
- (6) App Service → show the dashboard page, refreshed every 30 seconds (web page, every 30 s) → NCC staff

### Azure services used

| Service | Resource | Used for |
|---|---|---|
| Azure IoT Hub (F1) | `rideau-pw-iothub` | Device identities and message ingestion |
| Azure Stream Analytics | `rideau-pw-asa` | 5-minute tumbling-window aggregation and safety status |
| Azure Cosmos DB for NoSQL (free tier) | `rideau-pw-cosmos-wus` | Latest aggregations for the dashboard |
| Azure Blob Storage | `rideaupwarchive` | Historical archive |
| Azure App Service (F1, Linux, Node 22) | `rideau-pw-dashboard` | Dashboard hosting |

All resources are in resource group `rideau-canal-rg`, Canada Central; the Cosmos DB account is in West US (see [section 10](#10-challenges-and-solutions)).

## 5. Implementation Overview

### IoT Sensor Simulation

- Repository: [rideau-canal-sensor-simulation](https://github.com/peng2026-cloud/rideau-canal-sensor-simulation)
- One Python process, one thread per sensor, Azure IoT Device SDK.
- Each value is a random walk pulled back to the location's baseline: Dow's Lake is set to be Safe, Fifth Avenue Caution, NAC Unsafe.

### Azure IoT Hub configuration

- Tier F1, 2 partitions.
- Devices `dows-lake`, `fifth-avenue`, `nac`, symmetric-key authentication.
- Consumer group `asa`, used only by the Stream Analytics job.

### Stream Analytics job

- Input `iothub-input` (IoT Hub, policy `service`, consumer group `asa`, JSON).
- Outputs `cosmos-output` (document ID column `id`) and `blob-output`.
- Query: [stream-analytics/query.sql](stream-analytics/query.sql)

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

### Cosmos DB setup

- Database `RideauCanalDB`, 400 RU/s, free tier.
- Container `SensorAggregations`, partition key `/location`.
- Document ID `{location}-{windowEnd}`.

### Blob Storage configuration

- Private container `historical-data`.
- Path pattern `aggregations/{date}/{time}` (`yyyy/MM/dd`, `HH`): one file per hour.
- Line-separated JSON: one aggregation per line.

### Web Dashboard

- Repository: [rideau-canal-dashboard](https://github.com/peng2026-cloud/rideau-canal-dashboard)
- Node.js + Express, `@azure/cosmos`, Chart.js.
- Three location cards with status badges, overall status, two last-hour charts, refresh every 30 seconds.

### Azure App Service deployment

- Linux F1 plan, runtime Node 22 LTS.
- App settings `COSMOS_ENDPOINT`, `COSMOS_KEY` (read-only key), `SCM_DO_BUILD_DURING_DEPLOYMENT=true`.
- Zip deployment with `az webapp deploy`: [deployment steps](https://github.com/peng2026-cloud/rideau-canal-dashboard#6-deployment-to-azure-app-service).

## 6. Repository Links

| Link | URL |
|---|---|
| Sensor simulation repository | <https://github.com/peng2026-cloud/rideau-canal-sensor-simulation> |
| Web dashboard repository | <https://github.com/peng2026-cloud/rideau-canal-dashboard> |
| Live dashboard | <https://rideau-pw-dashboard.azurewebsites.net> |

## 7. Video Demonstration

- YouTube: VIDEO_LINK_HERE

### 7.1 Live demo

- **Terminal**
  - go to the sensor repository folder:

    ```powershell
    cd rideau-canal-sensor-simulation
    ```

  - activate the virtual environment:

    ```powershell
    .venv\Scripts\activate
    ```

  - run:

    ```powershell
    python sensor_simulator.py --duration 15
    ```

  - check: three `connected` lines, then one `sent` line per sensor every 10 seconds
- **[Open rideau-pw-iothub](https://portal.azure.com/#@/resource/subscriptions/438b7dea-267c-4f39-9b53-d5965181eb79/resourceGroups/rideau-canal-rg/providers/Microsoft.Devices/IotHubs/rideau-pw-iothub/overview)**
  - click **Device management → Devices**
  - check: `dows-lake`, `fifth-avenue`, `nac` are Enabled

  ![IoT Hub with three registered devices](screenshots/01-iot-hub-devices.png)
- **rideau-pw-iothub tab**
  - click **Monitoring → Metrics**
  - choose metric **Telemetry messages sent**, time range **Last hour**
  - check: about 18 messages a minute (3 devices × 6)

  ![IoT Hub metrics: telemetry messages sent](screenshots/02-iot-hub-metrics.png)
- **[Open rideau-pw-asa](https://portal.azure.com/#@/resource/subscriptions/438b7dea-267c-4f39-9b53-d5965181eb79/resourceGroups/rideau-canal-rg/providers/Microsoft.StreamAnalytics/streamingjobs/rideau-pw-asa/overview)**
  - click **Job topology → Query**
  - check: input `iothub-input`, outputs `blob-output` and `cosmos-output`; Input preview shows live readings

  ![Stream Analytics query and input preview](screenshots/03-stream-analytics-query.png)
- **rideau-pw-asa tab**
  - click **Overview**
  - check: **Running**; Events count shows input and output events

  ![Stream Analytics job running](screenshots/04-stream-analytics-running.png)
- **[Open Cosmos DB Data Explorer](https://portal.azure.com/#@/resource/subscriptions/438b7dea-267c-4f39-9b53-d5965181eb79/resourceGroups/rideau-canal-rg/providers/Microsoft.DocumentDB/databaseAccounts/rideau-pw-cosmos-wus/DataExplorerBlade)**
  - click **RideauCanalDB → SensorAggregations → Items**
  - type `ORDER BY c.windowEnd DESC` after **SELECT \* FROM c**, then click **Apply Filter**
  - click the first document
  - check: `windowEnd` is the latest 5-minute mark (UTC); `readingCount` 29 or 30; `safetyStatus`

  ![Cosmos DB documents](screenshots/05-cosmos-db-data.png)
- **[Open rideaupwarchive](https://portal.azure.com/#@/resource/subscriptions/438b7dea-267c-4f39-9b53-d5965181eb79/resourceGroups/rideau-canal-rg/providers/Microsoft.Storage/storageAccounts/rideaupwarchive/overview)**
  - click **Data storage → Containers → historical-data**
  - click **aggregations**, then the latest year, month, day and hour folders (UTC)
  - check: one JSON file per hour

  ![Blob Storage archive](screenshots/06-blob-storage-files.png)
- **Dashboard running locally** (new terminal)
  - go to the dashboard repository folder:

    ```powershell
    cd rideau-canal-dashboard
    ```

  - run:

    ```powershell
    npm start
    ```

  - open <http://localhost:3100> (`PORT=3100` in `.env`, because port 3000 is taken on my PC)

  ![Dashboard running locally](screenshots/07-dashboard-local.png)
- **[Open the dashboard on Azure App Service](https://rideau-pw-dashboard.azurewebsites.net)**
  - check: each location card has a **Safe**, **Caution** or **Unsafe** badge; **Overall system status** is the worst of the three
  - check: **Window ending** shows Ottawa time; the data is stored in UTC
  - check: the two **last hour** charts, average ice thickness and average surface temperature
  - wait for **Next refresh in** to reach 0
  - check: the page refreshes; a new point appears on the charts every 5 minutes

  ![Dashboard on Azure App Service](screenshots/08-dashboard-azure.png)

### 7.2 Code walkthrough

![Code walkthrough: how one reading moves through the code](architecture/code-walkthrough.png)

Each list follows one dashed frame of the figure; (1) to (6) are the data flow steps in section 4.

**Sensor simulation script**: [sensor_simulator.py](https://github.com/peng2026-cloud/rideau-canal-sensor-simulation/blob/main/sensor_simulator.py)

1. [`main()`](https://github.com/peng2026-cloud/rideau-canal-sensor-simulation/blob/main/sensor_simulator.py#L98) → start one worker for each location (threads) → [`run_sensor()`](https://github.com/peng2026-cloud/rideau-canal-sensor-simulation/blob/main/sensor_simulator.py#L74)
2. `run_sensor()` → ask for a new reading every 10 seconds (every 10 s) → [`SensorState.next_reading()`](https://github.com/peng2026-cloud/rideau-canal-sensor-simulation/blob/main/sensor_simulator.py#L47)
3. `next_reading()` → change each value a little, staying near its normal level (readings) → [`build_message()`](https://github.com/peng2026-cloud/rideau-canal-sensor-simulation/blob/main/sensor_simulator.py#L57)
4. `build_message()` → pack the four readings into one JSON message and send it ((1) MQTT) → IoT Hub

**Stream Analytics query**: [query.sql](stream-analytics/query.sql)

1. IoT Hub → deliver the readings ((2) consumer group asa) → [`TIMESTAMP BY`, `TumblingWindow(minute, 5)`](https://github.com/peng2026-cloud/rideau-canal-monitoring/blob/main/stream-analytics/query.sql#L19-L20)
2. `TumblingWindow` → average each location over 5 minutes of reading time (averages) → [`CASE`](https://github.com/peng2026-cloud/rideau-canal-monitoring/blob/main/stream-analytics/query.sql#L33)
3. `CASE` → add Safe, Caution or Unsafe (status) → [`INTO cosmos-output`](https://github.com/peng2026-cloud/rideau-canal-monitoring/blob/main/stream-analytics/query.sql#L42) and [`INTO blob-output`](https://github.com/peng2026-cloud/rideau-canal-monitoring/blob/main/stream-analytics/query.sql#L45)
4. `INTO` → write the result ((3) cosmos-output) → Cosmos DB, and archive it ((4) blob-output) → Blob Storage

**Dashboard API endpoints**: [server.js](https://github.com/peng2026-cloud/rideau-canal-dashboard/blob/main/server.js)

1. Cosmos DB → return the newest window and the last hour of one location ((5) SQL query) → [`latestFor()`](https://github.com/peng2026-cloud/rideau-canal-dashboard/blob/main/server.js#L33), [`historyFor()`](https://github.com/peng2026-cloud/rideau-canal-dashboard/blob/main/server.js#L47)
2. `latestFor()` → pass the latest result of each location (latest) → [`overallStatus()`](https://github.com/peng2026-cloud/rideau-canal-dashboard/blob/main/server.js#L64)
3. `overallStatus()` → pick the worst location and return everything as JSON (JSON) → [`/api/latest`](https://github.com/peng2026-cloud/rideau-canal-dashboard/blob/main/server.js#L77), [`/api/history`](https://github.com/peng2026-cloud/rideau-canal-dashboard/blob/main/server.js#L91), [`/api/status`](https://github.com/peng2026-cloud/rideau-canal-dashboard/blob/main/server.js#L108)
4. the API → feed the page, which refreshes every 30 seconds ((6) every 30 s) → NCC staff

## 8. Setup Instructions

### Prerequisites

- Azure subscription; resource providers Microsoft.Devices, Microsoft.StreamAnalytics, Microsoft.DocumentDB, Microsoft.Storage, Microsoft.Web registered
- Azure CLI with the `azure-iot` extension, Python 3.10+, Node.js 20+

### High-level setup steps

1. Create resource group `rideau-canal-rg`.
2. Create the IoT Hub (F1), turn on local authentication, add the three devices and consumer group `asa`.
3. Create the storage account and private container `historical-data`.
4. Create the Cosmos DB account (free tier), database `RideauCanalDB`, container `SensorAggregations` (`/location`).
5. Create the Stream Analytics job: input, two outputs, [query.sql](stream-analytics/query.sql); start it.
6. Run the simulator: [sensor setup](https://github.com/peng2026-cloud/rideau-canal-sensor-simulation#3-installation).
7. Run and deploy the dashboard: [dashboard setup](https://github.com/peng2026-cloud/rideau-canal-dashboard#3-installation).

## 9. Results and Analysis

### Sample outputs and screenshots

- Screenshots: [section 7.1](#71-live-demo) and [screenshots/](screenshots/).
- One aggregation (Cosmos DB document and Blob line):

```json
{"id":"Fifth Avenue-2026-12-08T17:45:00.0000000Z","location":"Fifth Avenue","windowEnd":"2026-12-08T17:45:00.0000000Z","avgIceThickness":25.78,"minIceThickness":24.11,"maxIceThickness":27.49,"avgSurfaceTemperature":-0.68,"minSurfaceTemperature":-1.86,"maxSurfaceTemperature":0.26,"maxSnowAccumulation":7.16,"avgExternalTemperature":-6.96,"readingCount":29,"safetyStatus":"Caution"}
```

### Data analysis

Test run: 40 minutes on 2026-12-08, 12:28 to 13:08 Eastern.

| Location | Windows (full) | Mean ice (cm) | Mean surface (°C) | Mean air (°C) | Status |
|---|---|---|---|---|---|
| Dow's Lake | 9 (7) | 33.96 | -6.10 | -12.12 | Safe in 9 of 9 |
| Fifth Avenue | 9 (7) | 27.81 | -0.95 | -7.17 | Caution in 9 of 9 |
| NAC | 9 (7) | 24.97 | 0.24 | -2.94 | Unsafe in 9 of 9 |

- **Fifth Avenue:** the ice (27.81 cm) is above the 25 cm Caution line, but the surface (-0.95 °C) is warmer than -2 °C, so it never reaches Safe.
- **NAC:** the ice is under 25 cm and the surface is above 0 °C, so it is Unsafe in every window.
- **No flicker:** single readings at Fifth Avenue sometimes reached Safe values (31.57 cm, -3.60 °C), but no 5-minute average did, so the status never jumped back and forth. The cost is a delay of up to 5 minutes before a real change shows.
- **Colder air, thicker ice:** this pattern comes from the normal levels I set in the simulator, not from real sensors.

### System performance observations

- **Completeness:** 712 readings became 27 results (9 windows × 3 locations); all 27 are in Cosmos DB and in Blob Storage.
- **Window size:** a full window holds 29 or 30 readings; the first and last windows hold fewer because the run started and stopped in the middle of a window.
- **Latency:** a result reached Cosmos DB 7.3 seconds after its window closed, on average (1 to 27 seconds).
- **Load:** IoT Hub received 18 messages a minute; Stream Analytics used about 1% CPU and 24% memory.

## 10. Challenges and Solutions

| Challenge | Solution |
|---|---|
| Cosmos DB in Canada Central failed: `ServiceUnavailable`, "high demand in Canada Central region". | Created the Cosmos DB account in West US. |
| The new IoT Hub rejected device keys: "IotHub has DisableLocalAuth flag set to true". | `az iot hub update --set properties.disableLocalAuth=false` |
| IoT Hub F1 allows 8,000 messages a day; three sensors send 25,920 a day. | The simulator takes `--duration` and runs only for tests and the demo. |
| Times did not match Ottawa time, and I could not change that: Stream Analytics writes `windowEnd` in UTC, so a 13:35 Ottawa window shows as 18:35 in Cosmos DB, and Blob Storage puts it in the folder for hour 18. The Blob folder time has no time zone setting: "The time stamp of the created folder structure follows UTC and not local time" ([Microsoft, 2025, "Output configuration" section](https://learn.microsoft.com/en-us/azure/stream-analytics/blob-storage-azure-data-lake-gen2-output#:~:text=The%20time%20stamp%20of%20the%20created%20folder%20structure%20follows%20UTC%20and%20not%20local%20time)). | Kept UTC for storage and converted only for people: the dashboard turns UTC into local time in the browser ([app.js](https://github.com/peng2026-cloud/rideau-canal-dashboard/blob/main/public/app.js#L27-L28)); the demo steps mark where a time is UTC. |
| The newest results were not on top in Cosmos DB Data Explorer: its default query `SELECT * FROM c` has no `ORDER BY`, so the oldest windows came first. | Added `ORDER BY c.windowEnd DESC` to the filter (screenshot 05); the dashboard's own query also sorts, newest first ([server.js line 37](https://github.com/peng2026-cloud/rideau-canal-dashboard/blob/main/server.js#L37)). |
| Nothing to see right after starting: the job takes 2 to 3 minutes to start, and a result appears only when a 5-minute window closes, so the first data came about 8 minutes later. | Started the job and the simulator about 10 minutes before recording, and recorded the IoT Hub and Stream Analytics pages first while the first window filled. |
| The video had to show each service in the Azure Portal, and finding the right page through the menus was slow; I built and checked everything with Azure CLI, but the CLI has no command to read the documents in a Cosmos DB container. | Put a direct portal link for each page in the demo steps (section 7.1), opened all of them in tabs before recording, and used Data Explorer for the Cosmos DB documents. |
| Port 3000 was taken on my PC. | The server reads `PORT`; the local run used `PORT=3100`. |

## 11. AI Tools Disclosure

- **Tool:** Claude (Anthropic), through Claude Code
- **Purpose:** code generation (simulator, query, server, front end), Azure CLI commands, the architecture figure script, documentation drafts, troubleshooting
- **Extent:** AI drafted the code and text; I reviewed, ran and tested them on my own Azure resources, chose the design, took the screenshots and recorded the video. Each code file states this at the top.

## 12. References

- Libraries: `azure-iot-device`, `python-dotenv`, Express 4, `@azure/cosmos` 4, `dotenv`, Chart.js 4, `chartjs-adapter-date-fns`
- Microsoft. (2025). *Tumbling window (Azure Stream Analytics)*. <https://learn.microsoft.com/en-us/stream-analytics-query/tumbling-window-azure-stream-analytics>
- Microsoft. (2025). *Azure Cosmos DB output from Azure Stream Analytics*. <https://learn.microsoft.com/en-us/azure/stream-analytics/azure-cosmos-db-output>
- Microsoft. (2025). *Blob storage and Azure Data Lake Gen2 output from Azure Stream Analytics*. <https://learn.microsoft.com/en-us/azure/stream-analytics/blob-storage-azure-data-lake-gen2-output>
- Microsoft. (2025). *Deploy files to App Service*. <https://learn.microsoft.com/en-us/azure/app-service/deploy-zip>
- CST8916 Week 12 lab: IoT Hub → Stream Analytics → Blob Storage
