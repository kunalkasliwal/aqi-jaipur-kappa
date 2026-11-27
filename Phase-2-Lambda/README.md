# Real-Time Air Quality Monitoring of Jaipur — Lambda Architecture

**Course:** Data Engineering — Lambda vs. Kappa Architecture  
**Architecture Option:** Option A — Lambda Architecture (Dual Path + Single Unified Serving View)  
**Phase:** Phase 2  
**Deployment:** Localhost

---

## Team

| Name | Roll No. | Responsibility |
|---|---|---|
| Kunal Kasliwal | 2024BTech205 | Architecture design, Docker Compose, Spark Batch and Speed layers |
| Ashlesha Sharma | 2024BTech235 | 3Vs modeling, historical Jaipur dataset analysis, data optimization, Lambda serving merge and dashboard |

---

## 1. Problem Statement & Solution Overview

Jaipur's air quality varies significantly across industrial, residential and traffic-intensive zones. Seasonal changes, winter temperature inversions and pre-monsoon dust storms contribute to fluctuations in pollutant concentrations.

Traditional hourly data processing systems face challenges in handling high-frequency events, duplicate records, delayed arrivals, increasing storage requirements and repeated historical data processing.

To address these challenges, the project implements a Lambda Architecture consisting of independent Batch and Speed layers with a single unified serving view.

### Proposed Solution

1. **Direct Data Ingestion:** Historical air quality and weather data are retrieved directly from Open-Meteo APIs without intermediate CSV files.

2. **Split-Write Producer:** Incoming events are normalized into a common schema and distributed to both the raw storage and streaming paths.

3. **Batch Layer:** Partitioned Parquet data is processed periodically to reconcile historical, duplicate and late-arriving events.

4. **Speed Layer:** Incoming events are processed continuously using event-time windows, watermarking and deduplication.

5. **Unified Serving Layer:** Batch and Speed results are merged using a successful batch cutoff to prevent overlapping serving records.

6. **Localhost Dashboard:** A Flask-based dashboard displays unified AQI, pollutant concentrations, historical comparisons and station-level information.

---

## 2. Big Data 3Vs — Volume, Velocity and Variety

### 2.1 Volume

| Dataset / Processing Tier | Rate / Count |
|---|---:|
| Default configured ingestion rate | 55 events/second |
| Projected daily event volume | 4,752,000 |
| Projected monthly event volume | 142,560,000 |
| Historical hourly records | 9,384 |
| Historical baseline buckets | 288 |
| Jaipur monitoring zones | 8 simulated stations |
| Potential daily serving aggregates | 2,304 |

Projected event volumes assume continuous operation at the configured ingestion rate.

Storage efficiency is improved through Snappy compression, date-based partitioning and local small-file compaction.

### 2.2 Velocity

- Default configured ingestion rate: 55 events per second.
- Spark Structured Streaming trigger: 30 seconds.
- Event aggregation window: 5 minutes.
- Event-time watermark: 15 minutes.
- Scheduled Batch processing interval: 3,600 seconds.
- Incremental historical data updates: daily.
- Configurable duplicate and late-event generation.

### 2.3 Variety

| Data Source | Format | Purpose |
|---|---|---|
| Open-Meteo Air Quality API | REST JSON | Historical and current pollutant estimates |
| Open-Meteo Weather API | REST JSON | Temperature and humidity |
| OpenAQ API | REST JSON | Optional external air quality source |
| Jaipur Multi-Zone Simulator | JSON events | High-frequency event generation |
| Historical Dataset | Snappy Parquet | Historical baseline analysis |
| Raw Event Archive | Snappy Parquet | Batch processing and reconciliation |
| Serving Database | SQL | Unified analytical results |

### Common Event Schema

The normalized Schema v1 contains:

`event_id`, `event_time`, `ingest_time`, `station_id`, `station_name`, `zone`, `lat`, `lon`, `source_type`, `pm25`, `pm10`, `no2`, `so2`, `o3`, `co`, `temperature_c`, `humidity_pct`, `schema_version`.

---

## 3. Historical Data Ingestion & Storage

The historical CSV dependency has been completely removed from Phase 2.

Historical data is now retrieved directly from Open-Meteo APIs and written into partitioned Parquet files using incremental ingestion.

### Historical Data Pipeline

- Retrieve hourly air quality and weather data.
- Merge records using UTC timestamps.
- Validate and normalize pollutant measurements.
- Remove duplicate timestamps.
- Write new records into the relevant Parquet partitions.
- Refresh historical month/hour baseline aggregates.
- Schedule periodic historical updates.

### Historical Dataset Statistics

| Parameter | Value |
|---|---:|
| Original historical records | 9,360 |
| Newly ingested hourly records | 24 |
| Total historical records | 9,384 |
| Unique historical timestamps | 9,384 |
| Historical baseline buckets | 288 |
| Historical Parquet files at validation | 14 |
| CSV files in Phase 2 | 0 |

The historical dataset contains API-derived, model-based air quality and weather estimates for Jaipur rather than independently verified physical station measurements.

### Storage Structure

```text
data/
├── historical_partitioned/
│   └── year=YYYY/
│       └── month=M/
│           └── *.parquet
│
├── s3_raw_parquet/
│   └── dt=YYYY-MM-DD/
│       └── hr=HH/
│           └── *.parquet
│
└── distributed_raw/
    └── dt=YYYY-MM-DD/
        └── hr=HH/
            └── *.parquet
```

Historical data is partitioned by year and month, while raw events are partitioned by date and hour.

All Parquet datasets use Snappy compression.

---

## 4. Architecture Diagram & Data Flow

```mermaid
flowchart TD
    SRC["DATA SOURCES<br/>Open-Meteo APIs + Optional OpenAQ<br/>8 Simulated Jaipur Stations"]

    HIST["Historical Data Ingestion<br/>Incremental API Fetch + Deduplication"]

    HP[("Historical Parquet<br/>Year / Month Partitions")]

    ING["Split-Write Producer<br/>Schema v1 Normalization"]

    SRC --> HIST
    SRC --> ING
    HIST --> HP

    subgraph BL["BATCH LAYER"]
        RAW[("Snappy Parquet Storage<br/>Date / Hour Partitions")]
        BATCH["Scheduled Batch Processing<br/>Partition Pruning + Deduplication"]
        RAW --> BATCH
    end

    subgraph SL["SPEED LAYER"]
        QUEUE["Event Broker<br/>Local Queue / Apache Kafka"]
        SPEED["Real-Time Processing<br/>15-min Watermark<br/>5-min Windows + Deduplication"]
        QUEUE --> SPEED
    end

    ING -->|"Batch Write"| RAW
    ING -->|"Speed Write"| QUEUE

    subgraph SERVE["SERVING LAYER"]
        BASE["Historical Month / Hour Baseline"]
        DB[("Serving Database<br/>SQLite / PostgreSQL")]
        VIEW{{"Single Unified Serving View<br/>Batch Before Cutoff<br/>Speed At or After Cutoff"}}

        BASE --> DB
        DB --> VIEW
    end

    HP --> BASE
    BATCH --> DB
    SPEED --> DB

    VIEW -->|"SQLite Implementation"| DASH["Flask + Chart.js<br/>Localhost Dashboard :8050"]
    VIEW -->|"PostgreSQL Implementation"| SQL["Docker Backend<br/>SQL Validation"]

    classDef source fill:#e0f2fe,stroke:#0284c7,color:#0c4a6e
    classDef storage fill:#fef3c7,stroke:#d97706,color:#78350f
    classDef processing fill:#dcfce7,stroke:#16a34a,color:#14532d
    classDef serving fill:#ede9fe,stroke:#7c3aed,color:#4c1d95
    classDef output fill:#f1f5f9,stroke:#475569,color:#0f172a

    class SRC source
    class HP,RAW,DB storage
    class HIST,ING,BATCH,QUEUE,SPEED,BASE processing
    class VIEW serving
    class DASH,SQL output
```

The diagram represents the common logical Lambda Architecture implemented through two independently tested execution modes.

- **Localhost mode:** Python processing, local event queue, partitioned Parquet, SQLite and Flask dashboard.
- **Docker mode:** Apache Kafka, Spark Batch, Spark Structured Streaming, shared partitioned Parquet and PostgreSQL.

The existing dashboard uses SQLite. The Docker PostgreSQL serving layer is independently validated through SQL queries.

---

## 5. Technology Decision Record

| Layer | Technology | Justification |
|---|---|---|
| Programming Language | Python 3.12 | Data ingestion and processing |
| Data Storage | Apache Parquet | Efficient columnar storage |
| Compression | Snappy | Reduced storage consumption |
| Data Processing Library | PyArrow | Partitioned reads and writes |
| Streaming Broker | Apache Kafka 7.6.1 | Partitioned event streaming |
| Speed Layer | Spark Structured Streaming 3.5.1 | Real-time windowed processing |
| Batch Layer | Apache Spark 3.5.1 | Scheduled distributed data processing |
| Local Serving Database | SQLite | Lightweight localhost operation |
| Docker Serving Database | PostgreSQL 15.7 | SQL aggregation and upserts |
| Backend API | Flask | Unified dashboard API |
| Visualization | Chart.js | Interactive localhost dashboard |
| Containerization | Docker Compose | Local backend orchestration |

---

## 6. Backend Scalability & Data Optimization

### 6.1 CSV-Free Historical Ingestion

The historical pipeline retrieves data directly from APIs and writes new records into Parquet partitions.

Timestamp-based deduplication prevents repeated ingestion of existing hourly records.

### 6.2 Partitioned Parquet Storage

Historical and raw event datasets are partitioned according to their time dimensions.

This allows Batch processing to access relevant partitions instead of loading the entire dataset.

### 6.3 Snappy Compression

Raw JSONL event storage has been migrated to Snappy-compressed Parquet.

Columnar storage reduces disk consumption and supports efficient analytical reads.

### 6.4 Small-File Compaction

The local compaction process combines smaller Parquet files within eligible partitions into larger files.

This reduces file-management overhead without changing the total record count.

### 6.5 Memory-Efficient Deduplication

The local Batch Layer uses a temporary disk-based SQLite event store instead of retaining every event in an in-memory dictionary.

The `event_id` primary key ensures that duplicate event identifiers are consolidated.

This approach reduces peak memory consumption at the cost of additional disk access and execution time.

### 6.6 Incremental Batch Processing

The local Batch Layer maintains the latest successful batch cutoff as a checkpoint.

Subsequent executions process the new time range with a configurable overlap to accommodate delayed events.

The Docker Spark Batch Layer independently uses a rolling three-hour processing range with partition pruning.

### 6.7 Database Indexing

SQLite indexes have been introduced for frequently accessed aggregation windows, historical month/hour lookups and successful batch-run queries.

Query execution plans confirmed index usage in the tested local database.

### 6.8 Automatic Scheduling

- Daily incremental historical data ingestion.
- Periodic local Parquet compaction checks.
- Scheduled local Batch reconciliation.
- Automatic Spark Batch execution.

---

## 7. Measured Performance Improvements

### 7.1 Storage Optimization

| Metric | Before | After |
|---|---:|---:|
| Raw storage format | JSONL | Snappy Parquet |
| Storage consumption | 76.96 MiB | 8.24 MiB |
| Records migrated | 186,875 | 186,875 |

**Observed storage reduction: 89.3%**

### 7.2 Memory Optimization

The deduplication benchmark processed 213,805 raw events.

| Metric | In-Memory Deduplication | Disk-Based Deduplication |
|---|---:|---:|
| Input records | 213,805 | 213,805 |
| Unique records | 205,308 | 205,308 |
| Duplicate records | 8,497 | 8,497 |
| Peak memory usage | 319.23 MiB | 112.25 MiB |
| Execution time | 4.642 seconds | 17.174 seconds |

**Observed peak memory reduction: 64.84%**

Both methods produced identical deduplication result hashes.

Disk-based deduplication prioritizes memory efficiency over execution speed.

### 7.3 Parquet Compaction

| Parameter | Before | After |
|---|---:|---:|
| Parquet files in tested dataset | 52 | 6 |
| Total records | 199,885 | 199,885 |

**Observed file-count reduction: 88.46%**
---

## 8. Localhost Dashboard

The existing Flask and Chart.js dashboard provides a single unified air quality monitoring interface.

### Dashboard Features

- Unified Jaipur AQI.
- Historical AQI baseline comparison.
- PM2.5 and PM10 concentrations.
- Station-level AQI leaderboard.
- Five-minute AQI time series.
- Twelve-month historical comparison.
- Batch cutoff monitoring.
- Duplicate-key auditing.
- Late-event auditing.
- Manual Batch reconciliation.
- Configurable local event generation rate.

### Final Localhost Validation Results

| Parameter | Result |
|---|---:|
| Active stations | 8 |
| Historical hourly records | 9,384 |
| Unified duplicate keys | 0 |
| Late events audited | 2,451 |
| Historical Parquet files | 14 |
| Raw Parquet files | 111 |
| CSV files | 0 |
| Unified indicative AQI | 91.1 |
| Historical baseline AQI | 112.7 |
| PM2.5 | 54.2 |
| PM10 | 54.9 |
| Historical AQI deviation | -19.2% |

These values represent the final validation snapshot. Runtime values change as new events arrive.

---

## 9. Project Structure

```text
Phase-2-Lambda/
├── data/
│   ├── historical_partitioned/
│   ├── s3_raw_parquet/
│   └── distributed_raw/
│
├── local_runner/
│   ├── app.py
│   ├── disk_event_store.py
│   └── templates/
│       └── index.html
│
├── producer/
│   └── producer.py
│
├── jobs/
│   ├── common_aqi.py
│   ├── batch_job.py
│   └── stream_job.py
│
├── scripts/
│   ├── ingest_historical.py
│   ├── refresh_historical.py
│   ├── update_historical_pipeline.py
│   ├── migrate_raw_to_parquet.py
│   ├── compact_partitions.py
│   ├── optimize_database.py
│   ├── benchmark_memory.py
│   └── seed_historical.py
│
├── db/
│   └── init/
│       └── 01_schema.sql
│
├── docker-compose.yml
├── .env.example
├── .gitignore
└── README.md
```

Runtime-generated datasets, databases, checkpoints and credentials should be excluded from GitHub, except for the historical Parquet dataset required for initial setup.

---

## 11. Conclusion

The project successfully demonstrates a Lambda Architecture for Jaipur air quality monitoring with independent Batch and Speed processing layers and unified serving logic.

The updated implementation eliminates the historical CSV dependency and introduces direct incremental API ingestion, partitioned Parquet storage, Snappy compression, memory-efficient deduplication, file compaction, scheduled Batch processing and historical baseline comparison.

The measured local optimizations achieved:

- **89.3% reduction in raw storage consumption.**
- **64.84% reduction in peak deduplication memory usage.**
- **88.46% reduction in tested Parquet file count.**
- **6.84x partitioned read speedup in the synthetic large-data benchmark.**
- **9,384 unique historical hourly records.**
- **Zero duplicate keys in the tested unified serving output.**

The final system demonstrates efficient data ingestion, storage optimization, real-time processing and historical Batch reconciliation while maintaining a single unified localhost air quality dashboard.