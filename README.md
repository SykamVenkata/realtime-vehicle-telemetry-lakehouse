# Real-time Vehicle Telemetry Lakehouse

[![CI](https://github.com/SykamVenkata/realtime-vehicle-telemetry-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/SykamVenkata/realtime-vehicle-telemetry-lakehouse/actions/workflows/ci.yml)

A streaming Lakehouse for connected-vehicle telemetry on Azure. A simulated
fleet streams readings into **Event Hubs**; **Databricks Structured Streaming**
lands them in **Delta Lake** Bronze, Silver and Gold tables with data quality
checks, deduplication and late-data handling; **Unity Catalog** governs access;
and **Power BI** shows the fleet live.

The whole pipeline also runs on a laptop with one command (`make up`), using
Kafka in place of Event Hubs.

## Architecture

```mermaid
flowchart LR
    subgraph Fleet["Simulated fleet"]
        G["Generator<br/>EV + ICE vehicles<br/>late, duplicate and bad records"]
    end
    subgraph Ingest["Ingestion"]
        EH["Azure Event Hubs<br/>(Kafka endpoint)<br/>local: Kafka"]
    end
    subgraph Lakehouse["Azure Databricks + ADLS Gen2 · Delta Lake"]
        B["Bronze<br/>raw payload + offsets"]
        S["Silver<br/>parsed · validated · deduplicated"]
        Q["Quarantine<br/>failed rules + raw payload"]
        GM["Gold: vehicle_minute_metrics<br/>update mode + MERGE"]
        GA["Gold: vehicle_alerts"]
        GD["Gold: fleet_daily_summary<br/>batch MERGE"]
    end
    UC["Unity Catalog<br/>grants · column masks · lineage"]
    BI["Power BI / Databricks SQL"]

    G --> EH --> B --> S --> GM & GA
    B --> Q
    S --> GD
    GM & GA & GD --> BI
    UC -.governs.- Lakehouse
    B & S & GM & GA -. progress .-> M["Monitoring<br/>stream_progress · pipeline_health"]
    M -. CRITICAL .-> AL["Job failure email"]
```

## What it demonstrates

| Area | How |
| --- | --- |
| Streaming ingestion | Spark Kafka source reading Event Hubs over SASL_SSL; Bronze keeps the raw payload, partition and offset for replay |
| Late data | Event-time processing with watermarks; late readings correct their minute in Gold |
| Exactly-once results | Checkpointed streams, `dropDuplicatesWithinWatermark` on `event_id`, idempotent `MERGE` upserts |
| Data quality | 13 rules defined once ([quality.py](src/telemetry/quality.py)); bad records go to a quarantine table with the rules they broke |
| Live serving | Update-mode aggregation upserted with `MERGE`, so each minute appears within one trigger |
| Governance | Unity Catalog external location, schema-level grants, column masks on GPS coordinates |
| Observability | A `StreamingQueryListener` records every micro-batch (throughput, batch time, state size, Event Hubs backlog) to Delta; a health job checks heartbeat, lag, freshness and quarantine rate every 15 minutes and alerts on CRITICAL |
| Performance | Date partitioning, compaction, Z-Order by `vehicle_id`, vacuum |
| Infrastructure as code | Terraform for Event Hubs, ADLS Gen2, Databricks and the Unity Catalog access connector |
| Deployment | Databricks Asset Bundle for the streaming and daily jobs |
| Testing and CI | Unit tests plus Spark tests on GitHub Actions, including a check that Spark and Python quality rules agree |

## Run it locally in 3 commands

Needs Docker with about 6 GB of memory.

```bash
git clone https://github.com/SykamVenkata/realtime-vehicle-telemetry-lakehouse.git
cd realtime-vehicle-telemetry-lakehouse
make up      # Kafka + generator (500 vehicles) + Bronze, Silver and Gold streams
```

After a couple of minutes:

```bash
make show        # row counts per layer, quarantine reasons, latest metrics, alerts, latency
make health      # pipeline health checks: heartbeat, throughput, freshness, quarantine rate
make demo-batch  # daily summary + compaction, Z-Order and vacuum
make down        # stop (data stays in ./data)
```

## Deploy to Azure

`infra/terraform` provisions Event Hubs, ADLS Gen2, a Premium Databricks
workspace and a Unity Catalog access connector; `databricks.yml` deploys the
jobs. Step-by-step guide: **[docs/azure-deployment.md](docs/azure-deployment.md)**.

<!--
Results from an Azure run (fill in after deploying):
| Metric | Value |
| Sustained input rate | ___ events/s |
| p50 / p95 delay, vehicle to Silver | ___ s / ___ s |
| Micro-batch duration | ___ s |
Screenshots: docs/img/dashboard.png, docs/img/spark-ui.png
-->

## Data model

| Layer | Table | Grain | Notes |
| --- | --- | --- | --- |
| Bronze | `vehicle_telemetry_raw` | one Kafka message | raw JSON, topic, partition, offset, ingest time |
| Silver | `vehicle_telemetry` | one valid reading | typed, deduplicated, `energy_pct`, `ingest_delay_s` |
| Silver | `vehicle_telemetry_quarantine` | one rejected message | raw payload + `dq_failed_rules` |
| Gold | `vehicle_minute_metrics` | vehicle × minute | speed, temperature, energy, harsh brakes, km driven, last position |
| Gold | `vehicle_alerts` | one alert | high engine temperature, low battery, low fuel, harsh braking |
| Gold | `fleet_daily_summary` | day × powertrain | active vehicles, km, harsh brakes, vehicles with fault codes |
| Monitoring | `stream_progress` | one micro-batch (or start, idle, stop) per query | rows in, rows/s, batch time, state size, source backlog, errors |
| Monitoring | `pipeline_health` | check × run | `OK` / `WARN` / `CRITICAL`, measured value, threshold |

## Data quality rules

Every rule lives in [`src/telemetry/quality.py`](src/telemetry/quality.py) with a Spark SQL
expression (used by the Silver stream) and a Python predicate (used by the tests):

`event_id_present` · `vehicle_id_present` · `event_ts_valid` · `event_ts_not_future` ·
`powertrain_valid` · `powertrain_consistent` · `lat_in_range` · `lon_in_range` ·
`speed_in_range` · `engine_temp_in_range` · `battery_in_range` · `fuel_in_range` ·
`schema_version_supported`

The generator injects duplicates (1%), late readings 5 to 15 minutes old (2%) and
defective records (0.5%) so each of these paths is exercised continuously.

## Monitoring and alerting

A streaming job that silently stops is worse than one that crashes, so the
pipeline watches itself:

1. **Capture.** Each streaming job registers a `StreamingQueryListener`
   ([monitor.py](src/telemetry/monitor.py)). Every micro-batch becomes a row in
   `_monitoring/stream_progress`: input and processed rows per second, batch
   duration, state store size, watermark, and how far behind Event Hubs the
   reader is. Rows are buffered and written every 30 seconds by a background
   thread, so monitoring never slows the stream, and a failed write never
   stops it.
2. **Check.** `pipelines/pipeline_health.py` runs every 15 minutes and grades
   each check `OK`, `WARN` or `CRITICAL`
   ([observability.py](src/telemetry/observability.py)):

   | Check | Fires when |
   | --- | --- |
   | `heartbeat` | a query reported nothing for 5 minutes, or terminated (the error is kept) |
   | `throughput` | processing was slower than arrival in each of the last 5 busy batches |
   | `batch_duration` | p95 micro-batch time is over 60 s (warn) or 180 s (critical) |
   | `source_backlog` | more than 500,000 Event Hubs messages are waiting |
   | `freshness` | the newest Silver row is older than 3 minutes (warn) or 10 minutes (critical) |
   | `quarantine_rate` | over 2% (warn) or 10% (critical) of the last hour's records failed a rule |

   Every threshold can be changed with an environment variable.
3. **Alert.** Results are appended to `_monitoring/pipeline_health`. On any
   `CRITICAL` the job exits with an error, so the Databricks job's failure
   email fires. Dashboard queries 7 to 10 in
   [dashboard_queries.sql](sql/dashboard_queries.sql) chart throughput,
   backlog, state size, the status board and recent failures.

## Design decisions

Watermark sizes, quarantine versus drop, update mode with MERGE, partitioning,
monitoring and cost: **[docs/design-decisions.md](docs/design-decisions.md)**.

## Repository layout

```
src/telemetry/        event contract, quality rules, generator, transforms, config, observability
pipelines/            bronze_ingest · silver_cleanse · gold_stream · gold_daily_summary · maintenance · pipeline_health
tests/                unit tests and Spark tests
infra/terraform/      Azure infrastructure
sql/                  Unity Catalog setup and dashboard queries
databricks.yml        Databricks Asset Bundle (jobs)
docker-compose.yml    local Kafka + pipeline
```

## Development

```bash
pip install -e ".[spark,producer,dev]"   # Spark tests also need Java 17
make test        # all tests
make test-fast   # pure-Python tests only
make lint
```

## About

Built by **Narendra Sykam**, Senior Azure Data Engineer.
Portfolio: [sykamsolutions.com/portfolio](https://sykamsolutions.com/portfolio/) ·
[LinkedIn](https://www.linkedin.com/in/venkatanksykam)

All data is synthetic. MIT licensed.
