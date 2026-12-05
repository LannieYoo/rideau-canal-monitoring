# Rideau Canal Skateway Real-time Monitoring System

A real-time data streaming system that monitors ice conditions at three locations on the Rideau Canal Skateway. Simulated IoT sensors send readings to Azure IoT Hub, Azure Stream Analytics summarizes them every 5 minutes, the results are stored in Azure Cosmos DB and Azure Blob Storage, and a web dashboard on Azure App Service shows the current safety status.

**Video demonstration:** https://youtu.be/F1jjujE43lU

![Dashboard on Azure App Service](screenshots/08-dashboard-azure.png)

## Student Information

- **Name**: Hye Ran Yoo
- **Student ID**: 041145212
- **Course**: CST8916 Remote Data and Real-Time Applications, Fall 2026

Repositories:

- Main documentation (this repository): https://github.com/LannieYoo/rideau-canal-monitoring
- Sensor simulation: https://github.com/LannieYoo/rideau-canal-sensor-simulation
- Web dashboard: https://github.com/LannieYoo/rideau-canal-dashboard

## Scenario Overview

### Problem statement

The Rideau Canal Skateway in Ottawa needs constant monitoring to keep skaters safe. The National Capital Commission (NCC) needs to know the ice conditions at each location in real time, and needs to keep the data for later review.

### System objectives

- Simulate IoT sensors at three locations (Dow's Lake, Fifth Avenue, NAC) that measure ice thickness, surface temperature, snow accumulation and external temperature
- Process the data in real time with Azure Stream Analytics, using 5-minute windows
- Store the processed data in Azure Cosmos DB for fast access
- Archive the data in Azure Blob Storage
- Show live data on a web dashboard hosted on Azure App Service

## System Architecture

### Architecture diagram

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 30, "rankSpacing": 45, "padding": 8, "wrappingWidth": 480}, "themeVariables": {"fontSize": "15px"}}}%%
flowchart TD
    S["<b>Sensor simulator (Python)</b><br/>3 devices: dows-lake, fifth-avenue, nac"] -->|"JSON readings<br/>every 10 seconds"| H[("<b>Azure IoT Hub</b><br/>iot8916finalhry")]
    H -->|"input: iot-input<br/>consumer group: $Default"| J["<b>Azure Stream Analytics job</b><br/>5-minute tumbling window<br/>AVG, MIN, MAX, COUNT and safety status"]
    J -->|"output: cosmos-output"| C[("<b>Azure Cosmos DB</b><br/>RideauCanalDB / SensorAggregations")]
    J -->|"output: blob-output"| B[("<b>Azure Blob Storage</b><br/>historical-data/aggregations/{date}/{time}")]
    C -->|"queries with @azure/cosmos"| A["<b>Dashboard server (Node.js + Express)</b><br/>on Azure App Service"]
    A -->|"/api/latest<br/>/api/history<br/>/api/status"| D["<b>Web dashboard</b><br/>cards, status badges, charts<br/>refreshes every 30 seconds"]
    classDef app fill:#F3F0FF,stroke:#6741D9,stroke-width:2px,color:#2B1A66
    classDef azure fill:#E3F0FC,stroke:#0078D4,stroke-width:2px,color:#0B2A4A
    classDef view fill:#E5F6EC,stroke:#2B8A3E,stroke-width:2px,color:#0E3B1B
    class S,A app
    class H,J,C,B azure
    class D view
```

The same diagram as an image: [architecture/architecture-diagram.png](architecture/architecture-diagram.png)

### Data flow

1. The sensor simulator sends one JSON reading for each location to Azure IoT Hub every 10 seconds. Each location is a separate IoT Hub device.
2. The Stream Analytics job reads the readings from IoT Hub (input `iot-input`).
3. Every 5 minutes the job makes one summary for each location: averages, minimums, maximums, the reading count and the safety status.
4. The job writes each summary to Cosmos DB (output `cosmos-output`) and to Blob Storage (output `blob-output`).
5. The dashboard server on Azure App Service reads the summaries from Cosmos DB.
6. The web dashboard calls the three API endpoints every 30 seconds and shows the cards, the status badges and the charts.

### Azure services used

| Service | Role in this system |
| --- | --- |
| Azure IoT Hub | Receives the sensor readings from the three devices |
| Azure Stream Analytics | Summarizes the readings in 5-minute tumbling windows and decides the safety status |
| Azure Cosmos DB | Stores the summaries for the dashboard |
| Azure Blob Storage | Archives the summaries as files |
| Azure App Service | Hosts the web dashboard |

## Implementation Overview

### IoT Sensor Simulation

- Repository: https://github.com/LannieYoo/rideau-canal-sensor-simulation
- A Python script (`sensor_simulator.py`) acts as three sensors and uses the Azure IoT device SDK.
- Each sensor sends one JSON reading every 10 seconds with `location`, `timestamp`, `iceThickness`, `surfaceTemperature`, `snowAccumulation` and `externalTemperature`.
- A new reading is the last reading plus a small random step, so the values change slowly and the safety status can change during a run.

### Azure IoT Hub configuration

- IoT Hub `iot8916finalhry`, free tier (F1), Canada Central
- Three devices: `dows-lake`, `fifth-avenue`, `nac`. Each device uses its own connection string (symmetric key).
- The free tier accepts 8,000 messages per day. Three sensors send about 1,080 messages per hour.

Registered devices:

![IoT Hub with three registered devices](screenshots/01-iot-hub-devices.png)

Messages received in the last hour:

![IoT Hub metrics with telemetry messages sent](screenshots/02-iot-hub-metrics.png)

### Stream Analytics job

- Job `asa-8916-final`, Standard V2, 1/3 streaming unit, Canada Central
- Input `iot-input`: the IoT Hub, consumer group `$Default`, JSON, UTF-8
- Output `cosmos-output`: Cosmos DB, document ID column `id`
- Output `blob-output`: Blob Storage, line-separated JSON
- The query uses `TumblingWindow(minute, 5)` and `GROUP BY location`, so each 5-minute window gives one row for each location.
- `TIMESTAMP BY [timestamp]` makes the job use the time written by the sensor.
- The safety status is decided with a `CASE` expression on the 5-minute averages.

The query file is [stream-analytics/query.sql](stream-analytics/query.sql). It has two statements. This is the first one:

```sql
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
```

The second statement is the same, with `INTO [blob-output]`.

Safety status logic:

| Status | Condition |
| --- | --- |
| Safe | Average ice thickness 30 cm or more AND average surface temperature -2 °C or colder |
| Caution | Average ice thickness 25 cm or more AND average surface temperature 0 °C or colder |
| Unsafe | All other conditions |

Query editor with the query and a test result:

![Stream Analytics query editor](screenshots/03-stream-analytics-query.png)

Job in the Running state:

![Stream Analytics job running](screenshots/04-stream-analytics-running.png)

### Cosmos DB setup

- Account `cosmos8916finalhry`, Azure Cosmos DB for NoSQL, free tier, West US 2
- Database `RideauCanalDB`, container `SensorAggregations`, partition key `/location`, 400 RU/s
- Document ID: `{location}-{timestamp}`, for example `NAC-2026-12-05T18:20:00.0000000Z`. The query builds it, and the output uses it as the document ID.
- Each document is the summary of one location for one 5-minute window.

### Blob Storage configuration

- Storage account `st8916finalhry`, Standard LRS, Canada Central
- Container `historical-data`, private access
- Path pattern `aggregations/{date}/{time}`, date format `YYYY/MM/DD`, time format `HH`
- Format: JSON, line separated. One line is the summary of one location for one window.
- Example path: `aggregations/2026/12/05/18/0_241ae5389b554c2db04d36113beca5e0_1.json`

### Web Dashboard

- Repository: https://github.com/LannieYoo/rideau-canal-dashboard
- A Node.js and Express server reads Cosmos DB with `@azure/cosmos` and has three API endpoints: `/api/latest`, `/api/history` and `/api/status`.
- The page shows three location cards, safety status badges, an overall system status, and two charts for the last hour (Chart.js).
- The page refreshes every 30 seconds.

### Azure App Service deployment

- App Service plan `plan-8916-final`, Free (F1), Linux, Canada Central
- Web app `rideau-canal-dashboard-hry`, runtime Node.js 22
- The Cosmos DB endpoint and a read-only key are stored in the App Service app settings, not in the code.
- The code is deployed from the GitHub repository with Deployment Center (GitHub Actions).

## Repository Links

- Sensor simulation repository: https://github.com/LannieYoo/rideau-canal-sensor-simulation
- Web dashboard repository: https://github.com/LannieYoo/rideau-canal-dashboard
- Live dashboard: https://rideau-canal-dashboard-hry.azurewebsites.net

The Azure resources are deleted after the demo video is recorded, so the live link may not work. The video and the screenshots show the deployed dashboard.

## Video Demonstration

Video demonstration on YouTube (unlisted, about 10 minutes): https://youtu.be/F1jjujE43lU

## Setup Instructions

### Prerequisites

- An Azure subscription
- A GitHub account
- Python 3.10 or newer (sensor simulator)
- Node.js 22 or newer (dashboard)

### High-level setup steps

All the Azure steps can be done in the Azure portal.

1. Create a resource group.
2. Create an IoT Hub (F1) and register three devices: `dows-lake`, `fifth-avenue`, `nac`.
3. Create a storage account and a container named `historical-data`.
4. Create a Cosmos DB for NoSQL account, the database `RideauCanalDB` and the container `SensorAggregations` with the partition key `/location`.
5. Create a Stream Analytics job. Add the IoT Hub as the input `iot-input`, Cosmos DB as the output `cosmos-output`, and Blob Storage as the output `blob-output`.
6. Paste the query from [stream-analytics/query.sql](stream-analytics/query.sql), check it with Test query, save it and start the job.
7. Run the sensor simulator. See the [sensor simulation repository](https://github.com/LannieYoo/rideau-canal-sensor-simulation).
8. Run the dashboard locally. Then create a Web App on Azure App Service, add the Cosmos DB settings as app settings, and connect the dashboard repository in Deployment Center. See the [web dashboard repository](https://github.com/LannieYoo/rideau-canal-dashboard).

### Resources and settings

| Resource | Name | Settings |
| --- | --- | --- |
| Resource group | `cst8916-final-rg` | Canada Central |
| IoT Hub | `iot8916finalhry` | F1, 3 devices |
| Storage account | `st8916finalhry` | Standard LRS, container `historical-data` |
| Cosmos DB account | `cosmos8916finalhry` | For NoSQL, free tier, West US 2, 400 RU/s |
| Stream Analytics job | `asa-8916-final` | Standard V2, 1/3 streaming unit |
| App Service plan | `plan-8916-final` | Free (F1), Linux |
| Web app | `rideau-canal-dashboard-hry` | Node.js 22 |

## Results and Analysis

The numbers in this section are from one test run on December 5, 2026. The sensor simulator and the Stream Analytics job ran together for a little more than two hours, and the job wrote 81 summary documents for 27 windows (18:20 to 20:30 UTC).

### Sample outputs

Summary documents in the Cosmos DB container:

![Cosmos DB Data Explorer with summary documents](screenshots/05-cosmos-db-data.png)

One document, without the Cosmos DB system fields:

```json
{
  "id": "NAC-2026-12-05T18:55:00.0000000Z",
  "location": "NAC",
  "windowEnd": "2026-12-05T18:55:00.0000000Z",
  "avgIceThickness": 27.36551724137931,
  "minIceThickness": 26.5,
  "maxIceThickness": 28,
  "avgSurfaceTemperature": 1.6379310344827582,
  "minSurfaceTemperature": 1,
  "maxSurfaceTemperature": 2,
  "maxSnowAccumulation": 8.4,
  "avgExternalTemperature": -0.7827586206896548,
  "readingCount": 29,
  "safetyStatus": "Unsafe"
}
```

Archive file in the Blob Storage container:

![Blob Storage container with the archive file](screenshots/06-blob-storage-files.png)

One line of the archive file:

```json
{"id":"Dow's Lake-2026-12-05T18:20:00.0000000Z","location":"Dow's Lake","windowEnd":"2026-12-05T18:20:00.0000000Z","avgIceThickness":33.179310344827584,"minIceThickness":31.8,"maxIceThickness":34.3,"avgSurfaceTemperature":-6.506896551724139,"minSurfaceTemperature":-6.8,"maxSurfaceTemperature":-6.0,"maxSnowAccumulation":4.6,"avgExternalTemperature":-11.365517241379314,"readingCount":29,"safetyStatus":"Safe"}
```

Dashboard running locally:

![Dashboard on localhost](screenshots/07-dashboard-local.png)

Dashboard on Azure App Service:

![Dashboard on Azure App Service](screenshots/08-dashboard-azure.png)

### Data analysis

5-minute averages in the 27 windows:

| Location | Average ice thickness (cm) | Average surface temperature (°C) | Safety status |
| --- | --- | --- | --- |
| Dow's Lake | 30.2 to 34.6 | -7.8 to -5.7 | Safe in 27 windows |
| Fifth Avenue | 25.3 to 30.7 | -2.8 to -0.1 | Caution in 27 windows |
| NAC | 24.3 to 27.7 | -1.1 to 1.8 | Caution in 7 windows, Unsafe in 20 windows |

- Dow's Lake had ice above 30 cm and a surface temperature below -2 °C in every window, so it was always Safe.
- Fifth Avenue never had both Safe conditions in the same window. When the surface temperature was below -2 °C, the ice was under 30 cm. When the ice was above 30 cm, the surface temperature was warmer than -2 °C. So the status stayed Caution.
- NAC was Unsafe in 20 windows. In 18 of them the average surface temperature was above 0 °C. In the last two windows (20:25 and 20:30) the surface temperature was below 0 °C, but the average ice thickness was under 25 cm.
- The overall system status on the dashboard was Unsafe when NAC was Unsafe, because it shows the worst status of the three locations.

### Performance observations

- Each window gave 3 documents, one for each location. No window was missing.
- The reading count was 29 in 74 documents, 28 in 6 documents and 30 in 1 document. The simulator waits 10 seconds after it sends the three readings, so one round takes a little more than 10 seconds.
- A summary was written to Cosmos DB 2 to 12 seconds after the window ended, about 6 seconds on average.
- Blob Storage has one archive file for each hour (folders `18`, `19` and `20`). The three files have 81 lines in total, the same number as the documents in Cosmos DB.
- Stream Analytics metrics for the run: 0 runtime errors, 0 late input events, 0 dropped or adjusted events. The watermark delay was about 1 second on average. The SU utilization was about 25 %, with a maximum of 28 %, on 1/3 streaming unit.
- IoT Hub received 15 to 19 messages per minute, about 17 on average.
- On the deployed dashboard, `/api/latest` and `/api/status` answered in about 0.2 seconds and `/api/history` in about 0.7 seconds.
- The dashboard shows a new summary within 30 seconds after it is written, because the page refreshes every 30 seconds.

## Challenges and Solutions

### IoT Hub did not accept device keys

- Registering the devices failed with the error `IotHub has DisableLocalAuth flag set to true disabling Sas authentication`.
- The new IoT Hub had shared access key authentication turned off. The sensor devices connect with a connection string that has a key, so they need it.
- I turned on shared access policies for the IoT Hub and registered the three devices again.

### The query was not saved after Test query

- I pasted the query in the query editor and ran Test query. The test results were correct.
- Before I started the job, I found that the job still had the default query. Test query runs the query in the editor but does not save it.
- I selected Save query, checked that the saved query was mine, and then started the job.

### Cosmos DB region

- My student subscription cannot create Cosmos DB accounts in Canada Central.
- I created the Cosmos DB account in West US 2 and kept the other resources in Canada Central.
- The Stream Analytics output to Cosmos DB works across the two regions.

## AI Tools Disclosure

| Tool | Purpose | Extent |
| --- | --- | --- |
| Claude | Python source code, architecture diagram, video editing | I used it as a helper for these three parts. I set up, ran and tested the system myself. |

## References

### Libraries used

- [azure-iot-device](https://pypi.org/project/azure-iot-device/) - Azure IoT device SDK for Python
- [python-dotenv](https://pypi.org/project/python-dotenv/) - reads the `.env` file in Python
- [Express](https://expressjs.com/) - web server for Node.js
- [@azure/cosmos](https://www.npmjs.com/package/@azure/cosmos) - Azure Cosmos DB SDK for JavaScript
- [dotenv](https://www.npmjs.com/package/dotenv) - reads the `.env` file in Node.js
- [Chart.js](https://www.chartjs.org/) - charts in the browser

### Other resources

- CST8916 course lectures and labs (Azure IoT Hub, Azure Stream Analytics)
- Final project instructions: https://github.com/ramymohamed10/26F_CST8916_Final_Project_Assignment
- Microsoft Learn, [Introduction to Stream Analytics windowing functions](https://learn.microsoft.com/azure/stream-analytics/stream-analytics-window-functions)
- Microsoft Learn, [Azure Stream Analytics output to Azure Cosmos DB](https://learn.microsoft.com/azure/stream-analytics/stream-analytics-documentdb-output)
