"""
Localhost Lambda Architecture Engine & Unified Dashboard Server (Flask + SQLite).

Implements the exact Option A Lambda pipeline locally without needing AWS or Docker:
  - Split-Write Producer (>= 50 events/s default + live Open-Meteo Jaipur calibration)
    -> Target A: Partitioned Raw Data Lake (data/s3_raw/dt=YYYY-MM-DD/hr=HH/*.jsonl)
    -> Target B: Durable Stream Log (data/kafka_log/aq_events.jsonl + in-memory queue)
  - Speed Layer Thread: 15-min watermark + event_id deduplication -> speed_station_5m
  - Batch Layer Thread: idempotent recompute from data/s3_raw -> batch_station_5m + cutoff_ts
  - Serving Layer (SQLite Views): unified_station_5m merges batch (< cutoff) + speed (>= cutoff)
    with ZERO double-counting, so the dashboard shows ONE single unified result.
  - Historical Comparison: compares unified live/batch output against 1-year real Jaipur
    Open-Meteo dataset (data/historical/jaipur_historical_aqi.csv).
"""

from __future__ import annotations
import sys
from pathlib import Path

sys.path.insert(
    0, str(Path(__file__).resolve().parents[1])
)
from scripts.compact_partitions import run_compaction
from disk_event_store import DiskEventStore
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.dataset as ds
import glob
import json
import os
import queue
import random
import sqlite3
import sys
import threading
import time
import urllib.request
import uuid
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
from flask import Flask, jsonify, render_template, request

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(BASE_DIR, "jobs"))
from common_aqi import (  # noqa: E402
    JAIPUR_STATIONS,
    SCHEMA_VERSION,
    STATION_BY_ID,
    compute_indicative_aqi,
    deterministic_event_id,
    validate_event,
)

DATA_DIR = os.path.join(BASE_DIR, "data")
S3_RAW_DIR = os.path.join(DATA_DIR, "s3_raw_parquet")
KAFKA_LOG_DIR = os.path.join(DATA_DIR, "kafka_log")
HIST_PARQUET_PATH = os.path.join(
    DATA_DIR, "historical_partitioned"
)
DB_PATH = os.path.join(DATA_DIR, "local_lambda.db")

os.makedirs(S3_RAW_DIR, exist_ok=True)
os.makedirs(KAFKA_LOG_DIR, exist_ok=True)

app = Flask(__name__, template_folder=os.path.join(os.path.dirname(__file__), "templates"))

# Shared runtime state & metrics
STATE_LOCK = threading.Lock()
RUNTIME_CFG: Dict[str, Any] = {
    "event_rate": 55,
    "duplicate_rate": 0.04,
    "late_rate": 0.04,
    "watermark_minutes": 15,
    "window_minutes": 5,
    "batch_interval_seconds": 60,
    "live_pm25_base": 52.0,
    "live_pm10_base": 108.0,
    "live_source": "Open-Meteo + Calibrated Jaipur Sensors",
}

METRICS: Dict[str, Any] = {
    "events_produced": 0,
    "duplicates_injected": 0,
    "late_injected": 0,
    "s3_files_written": 0,
    "s3_events_written": 0,
    "kafka_events_written": 0,
    "speed_events_processed": 0,
    "duplicates_dropped_speed": 0,
    "late_events_beyond_wm": 0,
    "batch_runs_completed": 0,
    "last_batch_status": "PENDING",
    "last_batch_records": 0,
    "last_batch_duration_ms": 0,
    "started_at": datetime.now(timezone.utc).isoformat(),
}

STREAM_QUEUE: queue.Queue = queue.Queue(maxsize=25000)
DB_WRITE_LOCK = threading.Lock()
STOP_EVENT = threading.Event()


def get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, check_same_thread=False, timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def floor_window(dt: datetime, window_minutes: int = 5) -> datetime:
    minute = (dt.minute // window_minutes) * window_minutes
    return dt.replace(minute=minute, second=0, microsecond=0)


def init_db_and_seed_historical() -> None:
    with DB_WRITE_LOCK:
        conn = get_db()
        cur = conn.cursor()
        cur.executescript(
            """
            CREATE TABLE IF NOT EXISTS batch_runs (
                run_id INTEGER PRIMARY KEY AUTOINCREMENT,
                started_at TEXT NOT NULL,
                completed_at TEXT,
                cutoff_ts TEXT NOT NULL,
                records_read INTEGER NOT NULL DEFAULT 0,
                windows_written INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL,
                notes TEXT
            );

            CREATE TABLE IF NOT EXISTS batch_station_5m (
                station_id TEXT NOT NULL,
                station_name TEXT NOT NULL,
                zone TEXT NOT NULL,
                lat REAL NOT NULL,
                lon REAL NOT NULL,
                window_start TEXT NOT NULL,
                window_end TEXT NOT NULL,
                avg_pm25 REAL,
                avg_pm10 REAL,
                avg_no2 REAL,
                avg_so2 REAL,
                avg_o3 REAL,
                avg_co REAL,
                avg_temp_c REAL,
                avg_humidity_pct REAL,
                event_count INTEGER NOT NULL,
                indicative_aqi INTEGER NOT NULL,
                dominant_pollutant TEXT NOT NULL,
                aqi_category TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (station_id, window_start)
            );

            CREATE TABLE IF NOT EXISTS speed_station_5m (
                station_id TEXT NOT NULL,
                station_name TEXT NOT NULL,
                zone TEXT NOT NULL,
                lat REAL NOT NULL,
                lon REAL NOT NULL,
                window_start TEXT NOT NULL,
                window_end TEXT NOT NULL,
                avg_pm25 REAL,
                avg_pm10 REAL,
                avg_no2 REAL,
                avg_so2 REAL,
                avg_o3 REAL,
                avg_co REAL,
                avg_temp_c REAL,
                avg_humidity_pct REAL,
                event_count INTEGER NOT NULL,
                indicative_aqi INTEGER NOT NULL,
                dominant_pollutant TEXT NOT NULL,
                aqi_category TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (station_id, window_start)
            );

            CREATE TABLE IF NOT EXISTS late_events_audit (
                event_id TEXT PRIMARY KEY,
                station_id TEXT NOT NULL,
                source_type TEXT NOT NULL,
                event_time TEXT NOT NULL,
                ingest_time TEXT NOT NULL,
                delay_seconds INTEGER NOT NULL,
                observed_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS historical_jaipur_hourly (
                timestamp_utc TEXT PRIMARY KEY,
                pm25 REAL,
                pm10 REAL,
                no2 REAL,
                so2 REAL,
                o3 REAL,
                co_mg_m3 REAL,
                temperature_c REAL,
                humidity_pct REAL,
                indicative_aqi INTEGER NOT NULL,
                aqi_category TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS historical_jaipur_baseline (
                month_num INTEGER NOT NULL,
                hour_utc INTEGER NOT NULL,
                sample_days INTEGER NOT NULL,
                hist_avg_pm25 REAL,
                hist_avg_pm10 REAL,
                hist_avg_no2 REAL,
                hist_avg_so2 REAL,
                hist_avg_o3 REAL,
                hist_avg_co REAL,
                hist_avg_aqi REAL,
                hist_p90_aqi REAL,
                PRIMARY KEY (month_num, hour_utc)
            );

            CREATE TABLE IF NOT EXISTS historical_jaipur_monthly (
                month_num INTEGER PRIMARY KEY,
                month_label TEXT NOT NULL,
                avg_pm25 REAL,
                avg_pm10 REAL,
                avg_no2 REAL,
                avg_o3 REAL,
                avg_aqi REAL,
                sample_hours INTEGER NOT NULL
            );

            DROP VIEW IF EXISTS unified_alerts;
            DROP VIEW IF EXISTS unified_vs_historical;
            DROP VIEW IF EXISTS unified_station_5m;

            -- SINGLE UNIFIED LAMBDA VIEW: Batch < cutoff_ts, Speed >= cutoff_ts
            CREATE VIEW unified_station_5m AS
            WITH cutoff AS (
                SELECT COALESCE(MAX(cutoff_ts), '1970-01-01T00:00:00Z') AS ts
                FROM batch_runs
                WHERE status = 'SUCCESS'
            )
            SELECT b.*, 'batch' AS serving_source
            FROM batch_station_5m b, cutoff c
            WHERE b.window_start < c.ts
            UNION ALL
            SELECT s.*, 'speed' AS serving_source
            FROM speed_station_5m s, cutoff c
            WHERE s.window_start >= c.ts;

            CREATE VIEW unified_vs_historical AS
            SELECT
                u.*,
                h.hist_avg_pm25,
                h.hist_avg_pm10,
                h.hist_avg_no2,
                h.hist_avg_aqi,
                h.hist_p90_aqi,
                ROUND(u.indicative_aqi - COALESCE(h.hist_avg_aqi, u.indicative_aqi), 1) AS aqi_delta_vs_hist,
                CASE
                    WHEN COALESCE(h.hist_avg_aqi, 0) > 0
                    THEN ROUND(((u.indicative_aqi - h.hist_avg_aqi) / h.hist_avg_aqi) * 100.0, 1)
                    ELSE 0.0
                END AS aqi_pct_vs_hist
            FROM unified_station_5m u
            LEFT JOIN historical_jaipur_baseline h
                ON CAST(strftime('%m', u.window_start) AS INTEGER) = h.month_num
               AND CAST(strftime('%H', u.window_start) AS INTEGER) = h.hour_utc;
            """
        )

        # Seed historical data if empty
        existing = cur.execute("SELECT COUNT(*) FROM historical_jaipur_hourly").fetchone()[0]
        if existing == 0 and os.path.exists(HIST_PARQUET_PATH):
            hourly_rows = []
            by_mh = defaultdict(list)
            by_month = defaultdict(list)
            month_names = ["", "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

            dataset = ds.dataset(
                HIST_PARQUET_PATH,
                format="parquet",
                partitioning="hive"
            )

            for batch in dataset.to_batches(batch_size=10000):
                for row in batch.to_pylist():
                    row["timestamp_utc"] = row["timestamp_utc"].isoformat().replace("+00:00", "Z")
                    def _f(k: str) -> Optional[float]:
                        v = row.get(k)
                        return float(v) if v not in (None, "") else None
                    pm25, pm10, no2, so2, o3, co = _f("pm25"), _f("pm10"), _f("no2"), _f("so2"), _f("o3"), _f("co_mg_m3")
                    temp, hum = _f("temperature_c"), _f("humidity_pct")
                    aqi, _, cat = compute_indicative_aqi(pm25, pm10, no2, so2, o3, co)
                    ts = row["timestamp_utc"]
                    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
                    hourly_rows.append((ts, pm25, pm10, no2, so2, o3, co, temp, hum, aqi, cat))
                    by_mh[(dt.month, dt.hour)].append((pm25, pm10, no2, so2, o3, co, aqi))
                    by_month[dt.month].append((pm25, pm10, no2, o3, aqi))

            cur.executemany(
                "INSERT OR IGNORE INTO historical_jaipur_hourly VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                hourly_rows,
            )

            mh_rows = []
            for (m, h), vals in sorted(by_mh.items()):
                def avg_i(idx: int) -> Optional[float]:
                    xs = [v[idx] for v in vals if v[idx] is not None]
                    return round(float(sum(xs) / len(xs)), 2) if xs else None
                aqis = [v[6] for v in vals]
                mh_rows.append(
                    (
                        m, h, len(vals),
                        avg_i(0), avg_i(1), avg_i(2), avg_i(3), avg_i(4), avg_i(5),
                        round(float(np.mean(aqis)), 2),
                        round(float(np.percentile(aqis, 90)), 2),
                    )
                )
            cur.executemany(
                "INSERT OR REPLACE INTO historical_jaipur_baseline VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                mh_rows,
            )

            m_rows = []
            for m, vals in sorted(by_month.items()):
                def avg_m(idx: int) -> Optional[float]:
                    xs = [v[idx] for v in vals if v[idx] is not None]
                    return round(float(sum(xs) / len(xs)), 2) if xs else None
                m_rows.append((m, month_names[m], avg_m(0), avg_m(1), avg_m(2), avg_m(3), avg_m(4), len(vals)))
            cur.executemany(
                "INSERT OR REPLACE INTO historical_jaipur_monthly VALUES (?,?,?,?,?,?,?,?)",
                m_rows,
            )

        conn.commit()
        conn.close()


def fetch_live_open_meteo() -> Optional[Dict[str, Any]]:
    try:
        url = (
            "https://air-quality-api.open-meteo.com/v1/air-quality"
            "?latitude=26.9124&longitude=75.7873"
            "&current=pm10,pm2_5,carbon_monoxide,nitrogen_dioxide,sulphur_dioxide,ozone&timezone=UTC"
        )
        data = json.loads(urllib.request.urlopen(url, timeout=8).read().decode())
        cur = data.get("current", {})
        if cur.get("pm2_5"):
            with STATE_LOCK:
                RUNTIME_CFG["live_pm25_base"] = float(cur["pm2_5"])
                RUNTIME_CFG["live_pm10_base"] = float(cur.get("pm10") or 105.0)
        return cur
    except Exception:
        return None



RAW_STORAGE_LOCK = threading.Lock()


def write_s3_partition(
    events: List[Dict[str, Any]]
) -> None:

    with RAW_STORAGE_LOCK:
        _write_s3_partition(events)


def _write_s3_partition(
    events: List[Dict[str, Any]]
) -> None:
    """Write events directly into partitioned Parquet storage."""

    if not events:
        return

    schema = pa.schema([
        ("event_id", pa.string()),
        ("event_time", pa.string()),
        ("ingest_time", pa.string()),
        ("station_id", pa.string()),
        ("station_name", pa.string()),
        ("zone", pa.string()),
        ("lat", pa.float64()),
        ("lon", pa.float64()),
        ("source_type", pa.string()),
        ("pm25", pa.float64()),
        ("pm10", pa.float64()),
        ("no2", pa.float64()),
        ("so2", pa.float64()),
        ("o3", pa.float64()),
        ("co", pa.float64()),
        ("temperature_c", pa.float64()),
        ("humidity_pct", pa.float64()),
        ("schema_version", pa.int64())
    ])

    parts = defaultdict(list)

    for ev in events:
        dt_str = ev["event_time"][:10]
        hr_str = ev["event_time"][11:13]

        partition_path = os.path.join(
            S3_RAW_DIR,
            f"dt={dt_str}",
            f"hr={hr_str}"
        )

        parts[partition_path].append(ev)

    files_written = 0

    for pdir, rows in parts.items():

        os.makedirs(pdir, exist_ok=True)

        fpath = os.path.join(
            pdir,
            f"part-{uuid.uuid4().hex}.parquet"
        )

        temp_path = fpath + ".tmp"

        table = pa.Table.from_pylist(
            rows, schema=schema
        )

        pq.write_table(
            table,
            temp_path,
            compression="snappy"
        )

        # Atomic publication of completed files
        os.replace(temp_path, fpath)

        files_written += 1

    with STATE_LOCK:
        METRICS["s3_files_written"] += files_written
        METRICS["s3_events_written"] += len(events)


def bootstrap_recent_history_for_demo() -> None:
    """
    If s3_raw has no recent windows yet, bootstrap the last 90 minutes of realistic
    Jaipur sensor data into S3 raw partitions + speed table, then run 1 batch job
    up to (now - 15 min) so the Unified View immediately showcases BOTH historical
    batch-reconciled windows AND live speed windows seamlessly merged into 1 chart.
    """
    existing_files = glob.glob(os.path.join(S3_RAW_DIR, "dt=*", "hr=*", "*.parquet"))
    if existing_files:
        run_batch_reconciliation(lookback_hours=4)
        return

    now = datetime.now(timezone.utc)
    with STATE_LOCK:
        base25 = RUNTIME_CFG["live_pm25_base"]
        base10 = RUNTIME_CFG["live_pm10_base"]

    seed_events: List[Dict[str, Any]] = []
    # Seed 18 five-minute buckets (90 mins back -> now - 2 mins)
    for mins_ago in range(90, 1, -2):
        ev_dt = now - timedelta(minutes=mins_ago)
        ev_iso = ev_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        in_iso = ev_iso
        for st in JAIPUR_STATIONS:
            f = st["baseline_factor"]
            # Subtle diurnal wave
            wave = 1.0 + 0.12 * np.sin(mins_ago / 14.0)
            measures = {
                "pm25": round(max(6.0, random.gauss(base25 * f * wave, 6.5)), 2),
                "pm10": round(max(12.0, random.gauss(base10 * f * wave, 12.0)), 2),
                "no2": round(max(3.0, random.gauss(25.0 * f, 4.0)), 2),
                "so2": round(max(1.5, random.gauss(10.0 * f, 2.0)), 2),
                "o3": round(max(8.0, random.gauss(72.0, 10.0)), 2),
                "co": round(max(0.08, random.gauss(0.58 * f, 0.1)), 3),
            }
            ev = {
                "event_id": deterministic_event_id("simulated", st["station_id"], ev_iso, measures),
                "event_time": ev_iso,
                "ingest_time": in_iso,
                "station_id": st["station_id"],
                "station_name": st["station_name"],
                "zone": st["zone"],
                "lat": st["lat"],
                "lon": st["lon"],
                "source_type": "simulated",
                **measures,
                "temperature_c": round(random.gauss(22.5, 1.5), 1),
                "humidity_pct": round(random.gauss(52.0, 6.0), 1),
                "schema_version": SCHEMA_VERSION,
            }
            seed_events.append(ev)
            try:
                STREAM_QUEUE.put_nowait(ev)
            except queue.Full:
                pass

    write_s3_partition(seed_events)
    with STATE_LOCK:
        METRICS["events_produced"] += len(seed_events)
        METRICS["kafka_events_written"] += len(seed_events)
    # Process initial speed windows and run initial batch up to now - 15 min
    process_speed_once()
    run_batch_reconciliation(lookback_hours=4, cutoff_offset_minutes=15)


def generate_event(force_late: bool = False, spike_multiplier: float = 1.0) -> Dict[str, Any]:
    st = random.choice(JAIPUR_STATIONS)
    f = st["baseline_factor"]
    with STATE_LOCK:
        base25 = RUNTIME_CFG["live_pm25_base"]
        base10 = RUNTIME_CFG["live_pm10_base"]
        late_rate = RUNTIME_CFG["late_rate"]

    now = datetime.now(timezone.utc)
    if force_late or random.random() < late_rate:
        delay_min = random.randint(18, 42)
        ev_dt = now - timedelta(minutes=delay_min, seconds=random.randint(0, 59))
        with STATE_LOCK:
            METRICS["late_injected"] += 1
    else:
        ev_dt = now - timedelta(seconds=random.randint(0, 6))

    measures = {
        "pm25": round(max(5.0, random.gauss(base25 * f * spike_multiplier, 8.5)), 2),
        "pm10": round(max(10.0, random.gauss(base10 * f * spike_multiplier, 16.0)), 2),
        "no2": round(max(2.0, random.gauss(26.5 * f, 5.0)), 2),
        "so2": round(max(1.0, random.gauss(10.2 * f, 2.2)), 2),
        "o3": round(max(6.0, random.gauss(69.0, 12.0)), 2),
        "co": round(max(0.05, random.gauss(0.60 * f, 0.12)), 3),
    }
    ev_iso = ev_dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    in_iso = now.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    return {
        "event_id": deterministic_event_id("simulated", st["station_id"], ev_iso, measures),
        "event_time": ev_iso,
        "ingest_time": in_iso,
        "station_id": st["station_id"],
        "station_name": st["station_name"],
        "zone": st["zone"],
        "lat": st["lat"],
        "lon": st["lon"],
        "source_type": "simulated",
        **measures,
        "temperature_c": round(random.gauss(22.5, 1.8), 1),
        "humidity_pct": round(min(95.0, max(18.0, random.gauss(52.0, 7.5))), 1),
        "schema_version": SCHEMA_VERSION,
    }


def producer_loop() -> None:
    recent_pool: List[Dict[str, Any]] = []
    s3_buffer: List[Dict[str, Any]] = []
    last_s3_flush = time.monotonic()
    kafka_log_path = os.path.join(KAFKA_LOG_DIR, "aq_events.jsonl")

    while not STOP_EVENT.is_set():
        t0 = time.monotonic()
        with STATE_LOCK:
            rate = int(RUNTIME_CFG["event_rate"])
            dup_rate = float(RUNTIME_CFG["duplicate_rate"])

        batch_for_log: List[str] = []
        for _ in range(rate):
            if STOP_EVENT.is_set():
                break
            if recent_pool and random.random() < dup_rate:
                ev = dict(random.choice(recent_pool))
                ev["ingest_time"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
                with STATE_LOCK:
                    METRICS["duplicates_injected"] += 1
            else:
                ev = generate_event()
                recent_pool.append(ev)
                if len(recent_pool) > 300:
                    recent_pool.pop(0)

            ok, _ = validate_event(ev)
            if not ok:
                continue

            # Split Write Target A (buffer for S3 partitioned raw lake)
            s3_buffer.append(ev)
            # Split Write Target B (Kafka durable log + speed queue)
            batch_for_log.append(json.dumps(ev) + "\n")
            try:
                STREAM_QUEUE.put_nowait(ev)
            except queue.Full:
                try:
                    STREAM_QUEUE.get_nowait()
                    STREAM_QUEUE.put_nowait(ev)
                except queue.Empty:
                    pass

            with STATE_LOCK:
                METRICS["events_produced"] += 1
                METRICS["kafka_events_written"] += 1

        if batch_for_log:
            # Keep local log bounded cleanly while still durable
            mode = "a" if not os.path.exists(kafka_log_path) or os.path.getsize(kafka_log_path) < 25_000_000 else "w"
            with open(kafka_log_path, mode, encoding="utf-8") as kf:
                kf.writelines(batch_for_log)

        if len(s3_buffer) >= 500 or (time.monotonic() - last_s3_flush >= 10 and s3_buffer):
            write_s3_partition(s3_buffer)
            s3_buffer = []
            last_s3_flush = time.monotonic()

        elapsed = time.monotonic() - t0
        if elapsed < 1.0:
            STOP_EVENT.wait(1.0 - elapsed)

    if s3_buffer:
        write_s3_partition(s3_buffer)


# In-memory Speed Layer watermark state (simulates Spark Structured Streaming state store)
SPEED_SEEN_IDS: Dict[str, float] = {}
SPEED_WINDOW_BUCKETS: Dict[Tuple[str, str], Dict[str, Any]] = {}
SPEED_STATE_LOCK = threading.Lock()


def process_speed_once() -> None:
    drained: List[Dict[str, Any]] = []
    while len(drained) < 5000:
        try:
            drained.append(STREAM_QUEUE.get_nowait())
        except queue.Empty:
            break
    if not drained:
        return

    with STATE_LOCK:
        wm_sec = int(RUNTIME_CFG["watermark_minutes"]) * 60
        win_min = int(RUNTIME_CFG["window_minutes"])

    now_ts = time.time()
    touched_keys = set()
    late_rows = []
    processed = 0
    dups_dropped = 0

    with SPEED_STATE_LOCK:
        # Prune seen IDs older than 30 min
        if len(SPEED_SEEN_IDS) > 40000:
            cutoff_seen = now_ts - 1800
            for k in [k for k, v in SPEED_SEEN_IDS.items() if v < cutoff_seen]:
                del SPEED_SEEN_IDS[k]

        for ev in drained:
            eid = ev["event_id"]
            if eid in SPEED_SEEN_IDS:
                dups_dropped += 1
                continue
            SPEED_SEEN_IDS[eid] = now_ts

            ev_dt = datetime.fromisoformat(ev["event_time"].replace("Z", "+00:00"))
            in_dt = datetime.fromisoformat(ev["ingest_time"].replace("Z", "+00:00"))
            delay_s = int((in_dt - ev_dt).total_seconds())
            if delay_s > wm_sec:
                late_rows.append(
                    (
                        eid,
                        ev["station_id"],
                        ev["source_type"],
                        ev["event_time"],
                        ev["ingest_time"],
                        delay_s,
                        datetime.now(timezone.utc).isoformat(),
                    )
                )
                continue

            w_start = floor_window(ev_dt, win_min)
            w_end = w_start + timedelta(minutes=win_min)
            w_start_iso = w_start.strftime("%Y-%m-%dT%H:%M:%SZ")
            w_end_iso = w_end.strftime("%Y-%m-%dT%H:%M:%SZ")
            key = (ev["station_id"], w_start_iso)

            bucket = SPEED_WINDOW_BUCKETS.get(key)
            if bucket is None:
                bucket = {
                    "station_id": ev["station_id"],
                    "station_name": ev.get("station_name") or ev["station_id"],
                    "zone": ev.get("zone") or "Jaipur",
                    "lat": float(ev.get("lat") or 26.9124),
                    "lon": float(ev.get("lon") or 75.7873),
                    "window_start": w_start_iso,
                    "window_end": w_end_iso,
                    "sums": defaultdict(float),
                    "counts": defaultdict(int),
                    "event_count": 0,
                }
                SPEED_WINDOW_BUCKETS[key] = bucket

            for f in ("pm25", "pm10", "no2", "so2", "o3", "co", "temperature_c", "humidity_pct"):
                if ev.get(f) is not None:
                    bucket["sums"][f] += float(ev[f])
                    bucket["counts"][f] += 1
            bucket["event_count"] += 1
            touched_keys.add(key)
            processed += 1

        upsert_rows = []
        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        for key in touched_keys:
            b = SPEED_WINDOW_BUCKETS[key]
            def avg_f(col: str, digits: int = 2) -> Optional[float]:
                c = b["counts"][col]
                return round(b["sums"][col] / c, digits) if c else None

            p25 = avg_f("pm25")
            p10 = avg_f("pm10")
            no2 = avg_f("no2")
            so2 = avg_f("so2")
            o3 = avg_f("o3")
            co = avg_f("co", 4)
            aqi, dom, cat = compute_indicative_aqi(p25, p10, no2, so2, o3, co)
            upsert_rows.append(
                (
                    b["station_id"], b["station_name"], b["zone"], b["lat"], b["lon"],
                    b["window_start"], b["window_end"],
                    p25, p10, no2, so2, o3, co,
                    avg_f("temperature_c"), avg_f("humidity_pct"),
                    b["event_count"], aqi, dom, cat, now_iso,
                )
            )

    with DB_WRITE_LOCK:
        conn = get_db()
        if upsert_rows:
            conn.executemany(
                """
                INSERT INTO speed_station_5m VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(station_id, window_start) DO UPDATE SET
                    avg_pm25=excluded.avg_pm25,
                    avg_pm10=excluded.avg_pm10,
                    avg_no2=excluded.avg_no2,
                    avg_so2=excluded.avg_so2,
                    avg_o3=excluded.avg_o3,
                    avg_co=excluded.avg_co,
                    avg_temp_c=excluded.avg_temp_c,
                    avg_humidity_pct=excluded.avg_humidity_pct,
                    event_count=excluded.event_count,
                    indicative_aqi=excluded.indicative_aqi,
                    dominant_pollutant=excluded.dominant_pollutant,
                    aqi_category=excluded.aqi_category,
                    updated_at=excluded.updated_at
                """,
                upsert_rows,
            )
        if late_rows:
            conn.executemany(
                "INSERT OR IGNORE INTO late_events_audit VALUES (?,?,?,?,?,?,?)",
                late_rows,
            )
        conn.commit()
        conn.close()

    with STATE_LOCK:
        METRICS["speed_events_processed"] += processed
        METRICS["duplicates_dropped_speed"] += dups_dropped
        METRICS["late_events_beyond_wm"] += len(late_rows)


def speed_loop() -> None:
    while not STOP_EVENT.is_set():
        process_speed_once()
        STOP_EVENT.wait(2.0)


BATCH_RUN_LOCK = threading.Lock()


def run_batch_reconciliation(
    lookback_hours: int = 4,
    cutoff_offset_minutes: int = 5
) -> Dict[str, Any]:

    with BATCH_RUN_LOCK:
        with RAW_STORAGE_LOCK:
            return _run_batch_reconciliation(
                lookback_hours,
                cutoff_offset_minutes
            )


def _run_batch_reconciliation(
    lookback_hours: int = 4,
    cutoff_offset_minutes: int = 5
) -> Dict[str, Any]:
    """
    Idempotent Batch Layer execution over partitioned data/s3_raw/dt=.../hr=.../*.jsonl.
    Deduplicates globally on event_id, recomputes exact 5-min windows, upserts into
    batch_station_5m, and advances batch_runs.cutoff_ts.
    """
    t0 = time.monotonic()
    with STATE_LOCK:
        win_min = int(RUNTIME_CFG["window_minutes"])

    now_utc = datetime.now(timezone.utc)
    cutoff_dt = floor_window(now_utc, win_min) - timedelta(minutes=cutoff_offset_minutes)
    cutoff_iso = cutoff_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        # Read last successful batch checkpoint
    checkpoint_conn = get_db()

    try:
        checkpoint_row = checkpoint_conn.execute("""
            SELECT MAX(cutoff_ts) AS last_cutoff
            FROM batch_runs
            WHERE status = 'SUCCESS'
        """).fetchone()

    finally:
        checkpoint_conn.close()

    previous_cutoff = checkpoint_row["last_cutoff"]

    # Reprocess recent windows to handle late events
    overlap_minutes = 60

    if previous_cutoff:

        last_cutoff_dt = datetime.fromisoformat(
            previous_cutoff.replace("Z", "+00:00")
        )

        # Prevent checkpoint regression
        cutoff_dt = max(cutoff_dt, last_cutoff_dt)

        start_dt = last_cutoff_dt - timedelta(
            minutes=overlap_minutes
        )

        start_dt = floor_window(start_dt, win_min)

        batch_mode = "INCREMENTAL"

    else:

        start_dt = cutoff_dt - timedelta(
            hours=lookback_hours
        )

        batch_mode = "INITIAL"

    cutoff_iso = cutoff_dt.strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )

    print(
        f"[Batch Mode] {batch_mode}",
        flush=True
    )

    print(
        f"[Checkpoint] Previous: {previous_cutoff}",
        flush=True
    )

    print(
        f"[Processing Range] {start_dt.isoformat()} "
        f"-> {cutoff_dt.isoformat()}",
        flush=True
    )

    
    

    # Partition pruning: select required hourly partitions
    selected_files = []
    partition_time = start_dt.replace(
        minute=0, second=0, microsecond=0
    )

    while partition_time < cutoff_dt:
        date_part = partition_time.strftime("%Y-%m-%d")
        hour_part = partition_time.strftime("%H")

        partition_path = os.path.join(
            S3_RAW_DIR,
            f"dt={date_part}",
            f"hr={hour_part}",
            "*.parquet"
        )

        selected_files.extend(glob.glob(partition_path))
        partition_time += timedelta(hours=1)

    print(f"[Partition Pruning] Selected {len(selected_files)} files", flush=True)

    
    seen_events = DiskEventStore()

    try:
        for fpath in selected_files:

            parquet_file = pq.ParquetFile(fpath)

            try:
                for batch in parquet_file.iter_batches(
                    batch_size=10000,
                    columns=[
                        "event_id", "event_time",
                        "station_id", "station_name",
                        "zone", "lat", "lon",
                        "pm25", "pm10", "no2",
                        "so2", "o3", "co",
                        "temperature_c", "humidity_pct"
                    ]
                ):

                    valid_events = []

                    for ev in batch.to_pylist():

                        ev_dt = datetime.fromisoformat(
                            ev["event_time"].replace("Z", "+00:00")
                        )

                        if start_dt <= ev_dt < cutoff_dt:
                            valid_events.append(ev)

                    seen_events.add_many(valid_events)

            finally:
                parquet_file.close()

            unique_event_count = len(seen_events)

    except Exception:
        seen_events.close()
        raise


    buckets: Dict[Tuple[str, str], Dict[str, Any]] = {}

    with seen_events:
        for ev in seen_events.values():
            ev_dt = datetime.fromisoformat(ev["event_time"].replace("Z", "+00:00"))
            w_start = floor_window(ev_dt, win_min)
            w_end = w_start + timedelta(minutes=win_min)
            w_start_iso = w_start.strftime("%Y-%m-%dT%H:%M:%SZ")
            w_end_iso = w_end.strftime("%Y-%m-%dT%H:%M:%SZ")
            key = (ev["station_id"], w_start_iso)
            b = buckets.get(key)
            if b is None:
                b = {
                    "station_id": ev["station_id"],
                    "station_name": ev.get("station_name") or ev["station_id"],
                    "zone": ev.get("zone") or "Jaipur",
                    "lat": float(ev.get("lat") or 26.9124),
                    "lon": float(ev.get("lon") or 75.7873),
                    "window_start": w_start_iso,
                    "window_end": w_end_iso,
                    "sums": defaultdict(float),
                    "counts": defaultdict(int),
                    "event_count": 0,
                }
                buckets[key] = b
            for f in ("pm25", "pm10", "no2", "so2", "o3", "co", "temperature_c", "humidity_pct"):
                if ev.get(f) is not None:
                    b["sums"][f] += float(ev[f])
                    b["counts"][f] += 1
            b["event_count"] += 1

    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    rows = []
    for b in buckets.values():
        def avg_f(col: str, digits: int = 2) -> Optional[float]:
            c = b["counts"][col]
            return round(b["sums"][col] / c, digits) if c else None
        p25, p10, no2, so2, o3, co = avg_f("pm25"), avg_f("pm10"), avg_f("no2"), avg_f("so2"), avg_f("o3"), avg_f("co", 4)
        aqi, dom, cat = compute_indicative_aqi(p25, p10, no2, so2, o3, co)
        rows.append(
            (
                b["station_id"], b["station_name"], b["zone"], b["lat"], b["lon"],
                b["window_start"], b["window_end"],
                p25, p10, no2, so2, o3, co,
                avg_f("temperature_c"), avg_f("humidity_pct"),
                b["event_count"], aqi, dom, cat, now_iso,
            )
        )

    with DB_WRITE_LOCK:
        conn = get_db()
        if rows:
            conn.executemany(
                """
                INSERT INTO batch_station_5m VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(station_id, window_start) DO UPDATE SET
                    avg_pm25=excluded.avg_pm25,
                    avg_pm10=excluded.avg_pm10,
                    avg_no2=excluded.avg_no2,
                    avg_so2=excluded.avg_so2,
                    avg_o3=excluded.avg_o3,
                    avg_co=excluded.avg_co,
                    avg_temp_c=excluded.avg_temp_c,
                    avg_humidity_pct=excluded.avg_humidity_pct,
                    event_count=excluded.event_count,
                    indicative_aqi=excluded.indicative_aqi,
                    dominant_pollutant=excluded.dominant_pollutant,
                    aqi_category=excluded.aqi_category,
                    updated_at=excluded.updated_at
                """,
                rows,
            )
        conn.execute(
            """
            INSERT INTO batch_runs (started_at, completed_at, cutoff_ts, records_read, windows_written, status, notes)
            VALUES (?,?,?,?,?,?,?)
            """,
            (now_iso, datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), cutoff_iso, unique_event_count, len(rows), "SUCCESS", f"{batch_mode} Parquet reconciliation"),
        )
        conn.commit()
        conn.close()

    dur_ms = int((time.monotonic() - t0) * 1000)
    with STATE_LOCK:
        METRICS["batch_runs_completed"] += 1
        METRICS["last_batch_status"] = "SUCCESS"
        METRICS["last_batch_records"] = unique_event_count
        METRICS["last_batch_duration_ms"] = dur_ms

    return {"cutoff_ts": cutoff_iso, "records_read": unique_event_count, "windows_written": len(rows), "duration_ms": dur_ms}


def batch_scheduler_loop() -> None:
    while not STOP_EVENT.is_set():
        with STATE_LOCK:
            interval = int(RUNTIME_CFG["batch_interval_seconds"])
        STOP_EVENT.wait(interval)
        if STOP_EVENT.is_set():
            break
        run_batch_reconciliation(lookback_hours=4, cutoff_offset_minutes=5)

def compaction_scheduler_loop() -> None:

    interval_seconds = 3600

    while not STOP_EVENT.is_set():

        if STOP_EVENT.wait(interval_seconds):
            break

        try:

            with RAW_STORAGE_LOCK:
                print(
                    "[Auto Compaction] Started",
                    flush=True
                )

                run_compaction()

                print(
                    "[Auto Compaction] Completed",
                    flush=True
                )

        except Exception as exc:

            print(
                f"[Auto Compaction] Failed: {exc}",
                flush=True
            )
@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/dashboard")
def api_dashboard():
    """
    Returns ONE single unified view from `unified_vs_historical` (Batch < cutoff + Speed >= cutoff),
    plus 1-year Jaipur historical monthly comparison & pipeline telemetry.
    """
    conn = get_db()
    cutoff_row = conn.execute(
        "SELECT cutoff_ts, completed_at, records_read, windows_written FROM batch_runs WHERE status='SUCCESS' ORDER BY run_id DESC LIMIT 1"
    ).fetchone()
    cutoff_ts = cutoff_row["cutoff_ts"] if cutoff_row else "1970-01-01T00:00:00Z"

    # Latest unified reading per station (ONE result per station, never duplicated across batch/speed)
    latest_stations = [
        dict(r)
        for r in conn.execute(
            """
            SELECT u.*
            FROM unified_vs_historical u
            INNER JOIN (
                SELECT station_id, MAX(window_start) AS max_ws
                FROM unified_station_5m
                GROUP BY station_id
            ) m ON u.station_id = m.station_id AND u.window_start = m.max_ws
            ORDER BY u.indicative_aqi DESC
            """
        ).fetchall()
    ]

    # Single unified city-wide time series across the last 24 five-minute windows
    unified_timeseries = [
        dict(r)
        for r in conn.execute(
            """
            SELECT
                window_start,
                ROUND(AVG(indicative_aqi), 1) AS unified_aqi,
                ROUND(AVG(hist_avg_aqi), 1) AS hist_baseline_aqi,
                ROUND(AVG(avg_pm25), 1) AS unified_pm25,
                ROUND(AVG(avg_pm10), 1) AS unified_pm10,
                ROUND(AVG(hist_avg_pm25), 1) AS hist_pm25,
                ROUND(AVG(hist_avg_pm10), 1) AS hist_pm10,
                SUM(event_count) AS total_events,
                MAX(serving_source) AS serving_source
            FROM unified_vs_historical
            GROUP BY window_start
            ORDER BY window_start DESC
            LIMIT 24
            """
        ).fetchall()
    ]
    unified_timeseries.reverse()

    # Historical 12-month Jaipur profile
    historical_monthly = [
        dict(r)
        for r in conn.execute(
            "SELECT * FROM historical_jaipur_monthly ORDER BY month_num ASC"
        ).fetchall()
    ]

    # Zero double-counting audit check
    dup_keys = conn.execute(
        """
        SELECT COUNT(*) FROM (
            SELECT station_id, window_start
            FROM unified_station_5m
            GROUP BY station_id, window_start
            HAVING COUNT(*) > 1
        )
        """
    ).fetchone()[0]

    late_audited = conn.execute("SELECT COUNT(*) FROM late_events_audit").fetchone()[0]
    hist_total_rows = conn.execute("SELECT COUNT(*) FROM historical_jaipur_hourly").fetchone()[0]
    conn.close()

    if latest_stations:
        city_aqi = round(sum(s["indicative_aqi"] for s in latest_stations) / len(latest_stations), 1)
        city_pm25 = round(sum(s["avg_pm25"] or 0 for s in latest_stations) / len(latest_stations), 1)
        city_pm10 = round(sum(s["avg_pm10"] or 0 for s in latest_stations) / len(latest_stations), 1)
        hist_aqi = round(
            sum((s["hist_avg_aqi"] or city_aqi) for s in latest_stations) / len(latest_stations), 1
        )
        delta_pct = round(((city_aqi - hist_aqi) / hist_aqi) * 100.0, 1) if hist_aqi else 0.0
    else:
        city_aqi, city_pm25, city_pm10, hist_aqi, delta_pct = 0.0, 0.0, 0.0, 0.0, 0.0

    with STATE_LOCK:
        metrics_snap = dict(METRICS)
        cfg_snap = dict(RUNTIME_CFG)

    return jsonify(
        {
            "summary": {
                "city_unified_aqi": city_aqi,
                "city_pm25": city_pm25,
                "city_pm10": city_pm10,
                "hist_baseline_aqi": hist_aqi,
                "delta_vs_hist_pct": delta_pct,
                "active_stations": len(latest_stations),
                "batch_cutoff_ts": cutoff_ts,
                "unified_duplicate_keys": dup_keys,
                "late_events_audited": late_audited,
                "historical_hours_loaded": hist_total_rows,
            },
            "stations": latest_stations,
            "timeseries": unified_timeseries,
            "historical_monthly": historical_monthly,
            "metrics": metrics_snap,
            "config": cfg_snap,
        }
    )


@app.route("/api/control", methods=["POST"])
def api_control():
    data = request.get_json(silent=True) or {}
    action = data.get("action")

    if action == "update_config":
        with STATE_LOCK:
            if "event_rate" in data:
                RUNTIME_CFG["event_rate"] = max(50, min(500, int(data["event_rate"])))
            if "duplicate_rate" in data:
                RUNTIME_CFG["duplicate_rate"] = max(0.0, min(0.5, float(data["duplicate_rate"])))
            if "late_rate" in data:
                RUNTIME_CFG["late_rate"] = max(0.0, min(0.5, float(data["late_rate"])))
        return jsonify({"ok": True, "config": dict(RUNTIME_CFG)})

    if action == "trigger_batch":
        res = run_batch_reconciliation(lookback_hours=4, cutoff_offset_minutes=0)
        return jsonify({"ok": True, "batch_result": res})

    if action == "inject_late_burst":
        late_evs = [generate_event(force_late=True, spike_multiplier=2.2) for _ in range(40)]
        write_s3_partition(late_evs)
        with STATE_LOCK:
            METRICS["events_produced"] += len(late_evs)
            METRICS["kafka_events_written"] += len(late_evs)
        for ev in late_evs:
            try:
                STREAM_QUEUE.put_nowait(ev)
            except queue.Full:
                pass
        process_speed_once()
        return jsonify({"ok": True, "injected": len(late_evs)})

    return jsonify({"ok": False, "error": "unknown action"}), 400


def start_background_pipeline() -> None:
    init_db_and_seed_historical()
    fetch_live_open_meteo()
    bootstrap_recent_history_for_demo()

    for target, name in (
        (producer_loop, "lambda-producer"),
        (speed_loop, "lambda-speed"),
        (batch_scheduler_loop, "lambda-batch"),
        (compaction_scheduler_loop, "lambda-compaction"),
    ):
        t = threading.Thread(target=target, name=name, daemon=True)
        t.start()


if __name__ == "__main__":
    start_background_pipeline()
    port = int(os.getenv("LOCAL_DASHBOARD_PORT", "8050"))
    app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)
