# Real-Time Air Quality Monitoring of Jaipur — Lambda Architecture

**Course:** Data Engineering — Lambda vs. Kappa Architecture  
**Architecture Option:** **Option A — Lambda Architecture (Dual Path + Single Unified Serving View)**  
**AWS Footprint:** Minimal (`1 × EC2 t3.xlarge` + `1 × S3 Bucket` + `1 × Security Group`)  

---

## Team

| Name | Roll No. | Responsibility |
|------|----------|----------------|
| Kunal Kasliwal | 2024BTech205 | Architecture design, Docker Compose & AWS minimal infrastructure, Spark Batch/Speed layers |
| Ashlesha Sharma | 2024BTech235 | 3Vs modeling, historical Jaipur dataset analysis, data contract, Lambda serving merge & dashboard |

---

## 1. Problem Statement & Solution Overview

Jaipur's air quality varies sharply across zones (industrial Sitapura, congested MI Road, residential Mansarovar/Vaishali Nagar) and seasons (winter PM2.5 inversions vs. pre-monsoon Thar Desert PM10 dust storms). Public feeds arrive at coarse hourly intervals, often delayed or duplicated, while real-time alerting demands sub-minute visibility.

**Our Lambda Solution:**
1. **Split-Write Ingestion (`producer/producer.py`)** validates and normalizes live APIs (Open-Meteo, OpenAQ) and calibrated Jaipur zone sensors (`≥ 50 events/s`) into **Schema v1**, writing simultaneously to:
   - **Batch Target (Immutable Master Lake):** Partitioned Snappy Parquet in **Amazon S3** (`s3://<bucket>/raw/dt=YYYY-MM-DD/hr=HH/`).
   - **Speed Target (Real-Time Broker):** **Apache Kafka** (`aq_events` topic, keyed by `station_id`).
2. **Speed Layer (`jobs/stream_job.py`)** runs continuously with Spark Structured Streaming (`15-min` watermark, `event_id` deduplication, `5-min` tumbling windows) to update `speed_station_5m` in near real time.
3. **Batch Layer (`jobs/batch_job.py`)** runs idempotently on a schedule over raw S3 Parquet, reconciling late/out-of-order events beyond the streaming watermark into `batch_station_5m` and advancing `batch_runs.cutoff_ts`.
4. **Single Unified Serving View (`unified_station_5m` & `unified_vs_historical`)** merges Batch (`window_start < cutoff_ts`) and Speed (`window_start >= cutoff_ts`) in PostgreSQL so **the dashboard renders ONE final authoritative view**—never two competing batch and speed charts—benchmarked directly against **1 year of real Jaipur historical data**.

---

## 2. Big Data 3 Vs Definition (Volume, Velocity, Variety)

### 2.1 Volume
| Dataset / Tier | Rate / Count | Raw Size | Compressed / Stored Size |
|----------------|--------------|----------|--------------------------|
| **Live Stream (55 events/s default)** | 4,752,000 events/day | ~1.66 GB/day (JSON ~350 B/event) | **~0.42 GB/day** (Snappy Parquet in S3) |
| **Monthly Raw Lake Growth** | ~142.5M events/month | ~49.8 GB/month | **~12.6 GB/month** in S3 |
| **Yearly Projected Archive** | ~1.73B events/year | ~606 GB/year | **~153 GB/year** in S3 |
| **Historical Benchmark Dataset** | **9,360 hourly rows** (2025-11-01 to 2026-11-25) | ~0.85 MB CSV | 9,360 hourly rows + 288 `(month, hour)` baseline buckets in PostgreSQL |
| **Serving Views (`5-min` aggregates)** | 8 stations × 288 windows/day = **2,304 rows/day** | — | < 1 MB/day in PostgreSQL |

### 2.2 Velocity
- **Ingestion Throughput:** Default **55 events/second** (configurable `50–500 eps` via `EVENT_RATE`), satisfying the `≥ 50 events/s` streaming requirement.
- **Speed Layer Latency:** **30-second** Spark Structured Streaming micro-batch trigger over **5-minute tumbling event-time windows** with a **15-minute watermark**.
- **S3 Micro-Batch Flush:** Producer buffers up to `1,500` events or `20 seconds` per `dt=YYYY-MM-DD/hr=HH/` partition before writing Snappy Parquet (preventing the S3 small-files problem).
- **Batch Layer Cadence:** Scheduled **hourly** (`BATCH_INTERVAL_SECONDS=3600` in production; `60–120s` configurable for live demonstration).

### 2.3 Variety
| Source | Format & Protocol | Data Fields & Role |
|--------|-------------------|--------------------|
| **OpenAQ API v3** | REST JSON (polled) | Official CPCB/RSPCB Jaipur station pollutant readings (`source_type = openaq`) |
| **Open-Meteo Air Quality + Weather API** | REST JSON (polled + archive) | Live & 1-year historical hourly Jaipur pollutants + temperature & humidity (`source_type = open_meteo`) |
| **Jaipur Historical CSV Archive** | Structured CSV (`jaipur_historical_aqi.csv`) | 9,360 real hourly records used to build seasonal/hourly baseline benchmarks |
| **Jaipur Multi-Zone Sensor Simulator** | High-rate JSON / Parquet | 8 Jaipur stations with configurable duplicate and late/out-of-order fault injection (`source_type = simulated`) |

**Common Schema v1 (`jobs/common_aqi.py`):**  
`event_id` (deterministic SHA-256), `event_time` (UTC), `ingest_time` (UTC), `station_id` (entity key), `station_name`, `zone`, `lat`, `lon`, `source_type`, `pm25`, `pm10`, `no2`, `so2`, `o3`, `co`, `temperature_c`, `humidity_pct`, `schema_version`.

---

## 3. Historical Data Analysis & Benchmark (`data/historical/jaipur_historical_aqi.csv`)

We retrieved **9,360 real hourly air quality & weather observations** for Jaipur (`26.9124° N, 75.7873° E`) from Open-Meteo covering `2025-11-01` to `2026-11-25`:

- **Annual Historical Means:** `PM2.5 = 41.94 µg/m³`, `PM10 = 113.88 µg/m³`, `NO2 = 16.15 µg/m³`, `SO2 = 8.79 µg/m³`, `O3 = 84.23 µg/m³`, `CO = 0.41 mg/m³`, `Temp = 25.29 °C`, `Humidity = 54.11%`.
- **Distinct Seasonal Regimes Observed:**
  - **Winter Inversion (Nov–Jan):** Peak fine particulate & traffic NO2 (`PM2.5 = 61.83` in Jan, `51.17` in Nov; `NO2 = 27.97` in Dec).
  - **Pre-Monsoon Dust Storms (Apr–Jun):** Coarse dust spikes from Thar winds (`PM10 = 246.34` in May, `213.37` in Apr).
  - **Monsoon / Post-Monsoon Clean Window (Sep–Oct):** Lowest pollution (`PM2.5 = 25.65`, `PM10 = 45.21` in Oct).

The serving view `unified_vs_historical` joins every unified 5-minute window to `historical_jaipur_baseline` on `(month_num, hour_utc)` to display live **AQI Delta (`aqi_delta_vs_hist`)** and **% Deviation (`aqi_pct_vs_hist`)** directly on the dashboard.

---

## 4. Architecture Diagram & Ports

```mermaid
flowchart TD
    SRC["DATA SOURCES<br/>OpenAQ v3 API + Open-Meteo API + Historical CSV + Simulator (>= 50 eps)"]
    ING["Python Split-Write Producer<br/>Validate & Normalize to Schema v1<br/>Duplicate / Late Event Switches"]

    subgraph AWS["AWS Learner Lab: 1 EC2 t3.xlarge (4 vCPU, 16 GB RAM, 40 GB gp3) + Docker Compose"]
        KAFKA[("Apache Kafka 7.6.1 KRaft<br/>topic: aq_events (3 partitions)<br/>internal: 29092")]
        SPEED["SPEED LAYER<br/>Spark Structured Streaming 3.5.1<br/>15-min Watermark + Dedupe<br/>5-min Windows -> CPCB AQI"]
        BATCH["BATCH LAYER (Scheduled Hourly)<br/>Spark Batch 3.5.1<br/>Idempotent S3 Recompute<br/>Updates batch_runs.cutoff_ts"]
        PG[("PostgreSQL 15.7 (127.0.0.1:5432)<br/>batch_station_5m | speed_station_5m<br/>historical_jaipur_baseline | late_events_audit")]
        VIEW{{"SINGLE UNIFIED VIEW: unified_station_5m & unified_vs_historical<br/>Batch (< cutoff_ts) UNION ALL Speed (>= cutoff_ts)"}}
        BI["Apache Superset 4.0.2 (Port 8088)<br/>or Localhost Dashboard (Port 8050)<br/>ONE Single Unified Result"]
    end

    S3[("Amazon S3 Bucket (aqi-jaipur-raw)<br/>raw/dt=YYYY-MM-DD/hr=HH/*.parquet<br/>Append-Only Master Dataset")]

    SRC --> ING
    ING -->|"Split Write Target 1 (Snappy Parquet)"| S3
    ING -->|"Split Write Target 2 (Stream)"| KAFKA
    S3 -->|"Idempotent Hourly Read"| BATCH
    KAFKA -->|"Continuous Stream"| SPEED
    BATCH -->|"Upsert Authoritative Windows"| PG
    SPEED -->|"Upsert Real-Time Windows"| PG
    PG --> VIEW --> BI
```

### Ports & Network Security

| Port | Service | Exposure |
|------|---------|----------|
| `22` | SSH | Security Group: your public IP `/32` only |
| `8088` | Apache Superset | Security Group: your public IP `/32` only (or `localhost:8088` locally) |
| `8050` | Localhost Unified Dashboard | Localhost only (`127.0.0.1:8050`) |
| `9092` / `29092` | Kafka External / Internal | Closed externally (`127.0.0.1` / Docker network only) |
| `5432` | PostgreSQL | `127.0.0.1` only (SSH tunnel on EC2) |
| `8080` / `8081` | Spark Master / Worker UI | `127.0.0.1` only (SSH tunnel on EC2) |

---

## 5. Minimal AWS Resources Used

| AWS Resource | Qty | Purpose | Why Minimal |
|--------------|-----|---------|-------------|
| **EC2 `t3.xlarge`** (Ubuntu, 4 vCPU, 16 GB RAM) | 1 | Runs Docker Compose (Kafka, Spark Master/Worker/Stream/Batch, PostgreSQL, Superset, Producer) | Single-instance rule; no MSK, no RDS, no EMR, no ECS |
| **EBS `gp3` (40 GB)** | 1 | Docker images, Spark checkpoints, Kafka 24h buffer, PostgreSQL tables | Cheapest general-purpose SSD; comfortably holds OS + containers + state |
| **Amazon S3 Bucket (`aqi-jaipur-raw`)** | 1 | Immutable, partitioned `dt=.../hr=.../` Parquet master lake | Only managed storage service needed for Lambda Batch layer; ~\$0.023/GB-month |
| **Security Group + Key Pair** | 1 each | Restricts inbound `22` & `8088` to `/32` IP | Reuses default VPC/subnet (zero extra cost) |

**Not used:** RDS, MSK, Kinesis, Glue, Athena, EMR, ECS/EKS, NAT Gateway, Elastic IP.

---

## 6. Technology Decision Record

| Layer | Chosen Technology (Pinned) | Justification |
|-------|----------------------------|---------------|
| **Language** | Python 3.11/3.12 + SQL | Single language across producer, PySpark streaming/batch, and AQI UDFs |
| **Raw Archive (Batch)** | Amazon S3 (`dt=YYYY-MM-DD/hr=HH/` Snappy Parquet) | Immutable append-only master dataset; MinIO (`--profile local-s3`) mirrors S3 locally |
| **Message Broker (Speed)** | Apache Kafka KRaft `confluentinc/cp-kafka:7.6.1` | High-throughput ordered event stream without ZooKeeper overhead |
| **Speed Processing** | Spark Structured Streaming `apache/spark:3.5.1` | Native `withWatermark("event_time", "15 minutes")` + `dropDuplicatesWithinWatermark` |
| **Batch Processing** | PySpark Batch `apache/spark:3.5.1` | Shares `jobs/common_aqi.py` with Speed layer; idempotent PostgreSQL upsert |
| **Serving Store** | PostgreSQL `15.7` | Supports `ON CONFLICT DO UPDATE` upserts and clean SQL `UNION ALL` unified view |
| **BI & Visualization** | Apache Superset `4.0.2` (+ Localhost Flask/Chart.js UI) | Reads **only** `unified_*` views so batch and speed render as **1 unified output** |

---

## 7. Phase 1 Lambda Checklist

### 7.1 Split-Write Fault Tolerance
- **Case A — Kafka succeeds, S3 fails (transient network/credential expiry):** `S3BatchWriter` catches `PutObject` failures and immediately writes the Parquet partition to a local durable spool (`/tmp/s3_spool/dt=.../hr=.../`). Once AWS credentials/connectivity are restored, spooled partitions are synced (`aws s3 sync`) to S3 without losing batch records.
- **Case B — S3 succeeds, Kafka fails:** Kafka producer uses `acks="all"` and retries; any delivery failure is logged and `reconciliation_audit` flags partition parity deltas (`s3_event_count` vs speed/batch counts). Because S3 still has the record, the next Batch run automatically reconciles the authoritative view.

### 7.2 Batch & Speed Semantic Consistency
Both `jobs/stream_job.py` and `jobs/batch_job.py` import **`jobs/common_aqi.py`**:
- Identical Indian National AQI (CPCB) piecewise-linear breakpoints for `PM2.5`, `PM10`, `NO2`, `SO2`, `O3`, and `CO`.
- Identical deterministic SHA-256 `event_id` generation and negative/empty pollutant validation.
- Identical 5-minute UTC tumbling window boundaries (`window_start`, `window_end`).

### 7.3 Serving Layer Merge (Single Final Result, Zero Double-Counting)
Defined in `db/init/01_schema.sql`:
```sql
CREATE OR REPLACE VIEW unified_station_5m AS
WITH cutoff AS (
    SELECT COALESCE(MAX(cutoff_ts), TIMESTAMPTZ '1970-01-01 00:00:00+00') AS ts
    FROM batch_runs
    WHERE status = 'SUCCESS'
)
SELECT b.*, 'batch'::TEXT AS serving_source
FROM batch_station_5m b, cutoff c
WHERE b.window_start < c.ts

UNION ALL

SELECT s.*, 'speed'::TEXT AS serving_source
FROM speed_station_5m s, cutoff c
WHERE s.window_start >= c.ts;
```
- Any window strictly before `cutoff_ts` is served **exclusively** by Batch (authoritative, including late events > 15 min that arrived after the streaming watermark).
- Any window at or after `cutoff_ts` is served **exclusively** by Speed (low latency).
- Every dashboard query reads `unified_station_5m` / `unified_vs_historical` / `unified_city_summary`, guaranteeing **1 unified view** and **0 duplicate keys** across the boundary.

---

## 8. Running Locally (Localhost) & on AWS EC2

### Option 1: Instant Localhost Lambda Engine + Dashboard (No Docker/AWS Required)
```powershell
cd aqi-jaipur-lambda
pip install flask numpy pandas
python local_runner/app.py
```
Open **`http://localhost:8050`** in your browser:
- Runs the full split-write producer (`55 eps` default), partitioned `data/s3_raw/dt=.../hr=.../` master dataset, Speed layer (`15-min` watermark + deduplication), scheduled Batch reconciliation, `unified_station_5m` SQLite view, and **1-year Jaipur historical baseline comparison** live on localhost.
- Use the dashboard buttons to **Inject 40 Late Events (>15m WM)** and **Run Batch Reconciliation Now** to watch the single unified curve update seamlessly without double counting.

### Option 2: Full Docker Compose Stack (AWS EC2 or Localhost with MinIO)
1. **Configure environment:**
   ```bash
   cp .env.example .env
   # Fill POSTGRES_PASSWORD, SUPERSET_SECRET_KEY, SUPERSET_ADMIN_PASSWORD
   # On AWS EC2: set S3_BUCKET + Learner Lab AWS credentials (leave S3_ENDPOINT_URL empty)
   # On Localhost without AWS: set S3_ENDPOINT_URL=http://minio:9000, AWS_ACCESS_KEY_ID=minioadmin, AWS_SECRET_ACCESS_KEY=minioadmin123
   ```
2. **Create checkpoints directory & start stack:**
   ```bash
   mkdir -p data/checkpoints && chmod 777 data/checkpoints
   # AWS EC2:
   docker compose up -d --build
   # Localhost with MinIO S3-compatible store:
   docker compose --profile local-s3 up -d --build
   ```
3. **Verify Serving Integrity (Zero Overlap):**
   ```bash
   python scripts/validate_lambda.py
   ```
4. **Access Apache Superset:** `http://localhost:8088` (or `http://<EC2_PUBLIC_IP>:8088`), connect PostgreSQL (`postgresql://data_engineer:<pass>@postgres:5432/jaipur_aqi_lambda`), and import `superset/dashboards/jaipur_aqi_lambda_dashboard.json`.
