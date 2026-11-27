"""
Jaipur AQI Lambda Producer & Multi-Source Ingestor (Split-Write).

Sources (Variety):
  1. Open-Meteo Air Quality + Weather API (live hourly readings for Jaipur)
  2. OpenAQ v3 API (official monitoring stations in Jaipur when API key/stations available)
  3. Calibrated Jaipur Zone Simulator (>= 50 events/s default, configurable duplicate & late injection)

Split-Write (Option A Lambda):
  - Speed target : Apache Kafka topic `aq_events` (keyed by station_id)
  - Batch target : Amazon S3 (or S3-compatible MinIO) partitioned Parquet
                   s3://<bucket>/raw/dt=YYYY-MM-DD/hr=HH/part-<uuid>.parquet
"""

from __future__ import annotations

import argparse
import io
import json
import logging
import os
import random
import signal
import sys
import threading
import time
import uuid
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from confluent_kafka import Producer

from common_aqi import (
    JAIPUR_STATIONS,
    SCHEMA_VERSION,
    deterministic_event_id,
    validate_event,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("jaipur-producer")

PARQUET_SCHEMA = pa.schema(
    [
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
        ("schema_version", pa.int32()),
    ]
)

STOP_EVENT = threading.Event()


def _handle_sig(signum: int, _frame: Any) -> None:
    log.info("Received signal %s; draining buffers and shutting down...", signum)
    STOP_EVENT.set()


signal.signal(signal.SIGINT, _handle_sig)
signal.signal(signal.SIGTERM, _handle_sig)


def build_s3_client() -> Optional[Any]:
    if os.getenv("WRITE_TO_S3", "true").lower() != "true":
        return None
    bucket = os.getenv("S3_BUCKET", "").strip()
    if not bucket:
        log.warning("WRITE_TO_S3=true but S3_BUCKET is empty; using local spool only.")
        return None
    endpoint = os.getenv("S3_ENDPOINT_URL", "").strip() or None
    region = os.getenv("AWS_REGION", "us-east-1")
    kwargs: Dict[str, Any] = {"region_name": region}
    if endpoint:
        kwargs["endpoint_url"] = endpoint
    return boto3.client("s3", **kwargs)


class S3BatchWriter:
    """
    Buffers events and flushes Snappy-compressed Parquet files partitioned by
    dt=YYYY-MM-DD/hr=HH/ every `flush_seconds` or `flush_rows`.
    Prevents the S3 small-files problem while keeping batch lag bounded.
    """

    def __init__(
        self,
        s3_client: Optional[Any],
        bucket: str,
        prefix: str = "raw",
        flush_seconds: int = 20,
        flush_rows: int = 1500,
        spool_dir: str = "/tmp/s3_spool",
    ) -> None:
        self.s3 = s3_client
        self.bucket = bucket
        self.prefix = prefix.strip("/")
        self.flush_seconds = flush_seconds
        self.flush_rows = flush_rows
        self.spool_dir = spool_dir
        os.makedirs(self.spool_dir, exist_ok=True)
        self._lock = threading.Lock()
        self._buffer: List[Dict[str, Any]] = []
        self._last_flush = time.monotonic()
        self.total_flushed = 0
        self.failed_flushes = 0

    def add(self, event: Dict[str, Any]) -> None:
        should_flush = False
        with self._lock:
            self._buffer.append(event)
            if len(self._buffer) >= self.flush_rows or (
                time.monotonic() - self._last_flush >= self.flush_seconds
            ):
                should_flush = True
        if should_flush:
            self.flush()

    def flush(self) -> None:
        with self._lock:
            if not self._buffer:
                return
            batch = self._buffer
            self._buffer = []
            self._last_flush = time.monotonic()

        # Group by event_time partition (dt=YYYY-MM-DD/hr=HH)
        partitions: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        for ev in batch:
            dt_str = ev["event_time"][:10]
            hr_str = ev["event_time"][11:13]
            partitions[f"dt={dt_str}/hr={hr_str}"].append(ev)

        for part_key, rows in partitions.items():
            df = pd.DataFrame(rows)
            table = pa.Table.from_pandas(df, schema=PARQUET_SCHEMA, preserve_index=False)
            buf = io.BytesIO()
            pq.write_table(table, buf, compression="snappy")
            data_bytes = buf.getvalue()
            filename = f"part-{uuid.uuid4().hex[:12]}.parquet"
            s3_key = f"{self.prefix}/{part_key}/{filename}"

            if self.s3 is not None:
                try:
                    self.s3.put_object(Bucket=self.bucket, Key=s3_key, Body=data_bytes)
                    self.total_flushed += len(rows)
                    continue
                except Exception as exc:
                    self.failed_flushes += 1
                    log.error("S3 PutObject failed for %s (%s); spooling locally", s3_key, exc)

            # Fallback / local spool so split-write never drops batch data
            local_dir = os.path.join(self.spool_dir, part_key)
            os.makedirs(local_dir, exist_ok=True)
            final_path = os.path.join(local_dir, filename)
            temp_path = final_path + ".tmp"

            with open(temp_path, "wb") as f:
                f.write(data_bytes)

            os.replace(temp_path, final_path)
            self.total_flushed += len(rows)


def fetch_open_meteo_jaipur() -> Optional[Dict[str, Any]]:
    """Fetch latest hourly Jaipur air quality + weather from Open-Meteo (free, no key)."""
    try:
        aq_resp = requests.get(
            "https://air-quality-api.open-meteo.com/v1/air-quality",
            params={
                "latitude": 26.9124,
                "longitude": 75.7873,
                "current": "pm10,pm2_5,carbon_monoxide,nitrogen_dioxide,sulphur_dioxide,ozone",
                "timezone": "UTC",
            },
            timeout=10,
        )
        wx_resp = requests.get(
            "https://api.open-meteo.com/v1/forecast",
            params={
                "latitude": 26.9124,
                "longitude": 75.7873,
                "current": "temperature_2m,relative_humidity_2m",
                "timezone": "UTC",
            },
            timeout=10,
        )
        aq_cur = aq_resp.json().get("current", {})
        wx_cur = wx_resp.json().get("current", {})
        if not aq_cur:
            return None
        co_ug = aq_cur.get("carbon_monoxide")
        co_mg = round(co_ug / 1000.0, 4) if co_ug is not None else None
        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        event_ts = aq_cur.get("time")
        if event_ts and not event_ts.endswith("Z"):
            event_ts = event_ts + ":00Z" if len(event_ts) == 16 else event_ts + "Z"
        measures = {
            "pm25": aq_cur.get("pm2_5"),
            "pm10": aq_cur.get("pm10"),
            "no2": aq_cur.get("nitrogen_dioxide"),
            "so2": aq_cur.get("sulphur_dioxide"),
            "o3": aq_cur.get("ozone"),
            "co": co_mg,
        }
        station = JAIPUR_STATIONS[2]  # Central Jaipur reference
        ev_time = event_ts or now_iso
        return {
            "event_id": deterministic_event_id("open_meteo", station["station_id"], ev_time, measures),
            "event_time": ev_time,
            "ingest_time": now_iso,
            "station_id": station["station_id"],
            "station_name": station["station_name"],
            "zone": station["zone"],
            "lat": station["lat"],
            "lon": station["lon"],
            "source_type": "open_meteo",
            **measures,
            "temperature_c": wx_cur.get("temperature_2m"),
            "humidity_pct": wx_cur.get("relative_humidity_2m"),
            "schema_version": SCHEMA_VERSION,
        }
    except Exception as exc:
        log.warning("Open-Meteo poll failed: %s", exc)
        return None


def fetch_openaq_jaipur(api_key: str) -> List[Dict[str, Any]]:
    """Fetch Jaipur station measurements from OpenAQ v3 if OPENAQ_API_KEY is configured."""
    if not api_key:
        return []
    events: List[Dict[str, Any]] = []
    try:
        headers = {"X-API-Key": api_key}
        resp = requests.get(
            "https://api.openaq.org/v3/locations",
            params={"coordinates": "26.9124,75.7873", "radius": 25000, "limit": 10},
            headers=headers,
            timeout=10,
        )
        if resp.status_code != 200:
            return []
        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        for loc in resp.json().get("results", [])[:5]:
            loc_id = str(loc.get("id"))
            name = loc.get("name", f"OpenAQ-{loc_id}")
            coords = loc.get("coordinates") or {}
            lat = float(coords.get("latitude", 26.9124))
            lon = float(coords.get("longitude", 75.7873))
            sensors_resp = requests.get(
                f"https://api.openaq.org/v3/locations/{loc_id}/latest",
                headers=headers,
                timeout=10,
            )
            if sensors_resp.status_code != 200:
                continue
            measures: Dict[str, Optional[float]] = {
                "pm25": None, "pm10": None, "no2": None, "so2": None, "o3": None, "co": None
            }
            ev_time = now_iso
            for item in sensors_resp.json().get("results", []):
                val = item.get("value")
                dt_obj = (item.get("datetime") or {}).get("utc")
                if dt_obj:
                    ev_time = dt_obj
                param = str(item.get("sensorsId", "")).lower()
                if val is not None and val >= 0 and "pm25" in param:
                    measures["pm25"] = float(val)
            if any(v is not None for v in measures.values()):
                sid = f"OPENAQ-{loc_id}"
                events.append(
                    {
                        "event_id": deterministic_event_id("openaq", sid, ev_time, measures),
                        "event_time": ev_time,
                        "ingest_time": now_iso,
                        "station_id": sid,
                        "station_name": name,
                        "zone": "Jaipur CPCB",
                        "lat": lat,
                        "lon": lon,
                        "source_type": "openaq",
                        **measures,
                        "temperature_c": None,
                        "humidity_pct": None,
                        "schema_version": SCHEMA_VERSION,
                    }
                )
    except Exception as exc:
        log.warning("OpenAQ poll failed: %s", exc)
    return events


def simulate_station_event(
    late_rate: float,
    late_min_min: int,
    late_max_min: int,
    base_pm25: float = 54.0,
    base_pm10: float = 108.0,
) -> Dict[str, Any]:
    """Generate a realistic Jaipur sensor reading calibrated to seasonal baselines."""
    st = random.choice(JAIPUR_STATIONS)
    f = st["baseline_factor"]
    now = datetime.now(timezone.utc)
    if random.random() < late_rate:
        delay = random.randint(late_min_min, late_max_min)
        ev_dt = now - timedelta(minutes=delay, seconds=random.randint(0, 59))
    else:
        ev_dt = now - timedelta(seconds=random.randint(0, 8))

    measures = {
        "pm25": round(max(4.0, random.gauss(base_pm25 * f, 9.5)), 2),
        "pm10": round(max(8.0, random.gauss(base_pm10 * f, 18.0)), 2),
        "no2": round(max(2.0, random.gauss(27.0 * f, 5.5)), 2),
        "so2": round(max(1.0, random.gauss(10.5 * f, 2.5)), 2),
        "o3": round(max(5.0, random.gauss(68.0, 14.0)), 2),
        "co": round(max(0.05, random.gauss(0.62 * f, 0.14)), 3),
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
        "temperature_c": round(random.gauss(22.5, 2.0), 1),
        "humidity_pct": round(min(95.0, max(15.0, random.gauss(52.0, 8.0))), 1),
        "schema_version": SCHEMA_VERSION,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Jaipur AQI Lambda Split-Write Producer")
    parser.add_argument("--rate", type=int, default=int(os.getenv("EVENT_RATE", "55")))
    parser.add_argument("--duplicate-rate", type=float, default=float(os.getenv("DUPLICATE_RATE", "0.05")))
    parser.add_argument("--late-rate", type=float, default=float(os.getenv("LATE_EVENT_RATE", "0.05")))
    parser.add_argument("--late-min", type=int, default=int(os.getenv("LATE_MIN_MINUTES", "16")))
    parser.add_argument("--late-max", type=int, default=int(os.getenv("LATE_MAX_MINUTES", "45")))
    args = parser.parse_args()

    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
    topic = os.getenv("TOPIC", "aq_events")
    kafka_producer = Producer(
        {
            "bootstrap.servers": bootstrap,
            "acks": "all",
            "compression.type": "lz4",
            "linger.ms": 20,
            "batch.size": 65536,
        }
    )

    s3_client = build_s3_client()
    s3_writer = S3BatchWriter(
        s3_client=s3_client,
        bucket=os.getenv("S3_BUCKET", "aqi-jaipur-raw"),
        prefix=os.getenv("S3_PREFIX", "raw"),
    )

    recent_events: List[Dict[str, Any]] = []
    last_api_poll = 0.0
    base_pm25, base_pm10 = 54.0, 108.0
    sent_total = 0
    dup_total = 0
    last_log = time.monotonic()

    log.info(
        "Starting Lambda Split-Write Producer | rate=%d eps | dup=%.2f | late=%.2f | kafka=%s topic=%s",
        args.rate,
        args.duplicate_rate,
        args.late_rate,
        bootstrap,
        topic,
    )

    try:
        while not STOP_EVENT.is_set():
            tick_start = time.monotonic()

            # Poll real APIs every 5 minutes
            if time.time() - last_api_poll >= 300:
                last_api_poll = time.time()
                if os.getenv("ENABLE_OPEN_METEO", "true").lower() == "true":
                    om = fetch_open_meteo_jaipur()
                    if om:
                        if om.get("pm25"):
                            base_pm25 = float(om["pm25"])
                        if om.get("pm10"):
                            base_pm10 = float(om["pm10"])
                        ok, _ = validate_event(om)
                        if ok:
                            kafka_producer.produce(
                                topic,
                                key=om["station_id"].encode("utf-8"),
                                value=json.dumps(om).encode("utf-8"),
                            )
                            s3_writer.add(om)
                            sent_total += 1
                if os.getenv("ENABLE_OPENAQ", "true").lower() == "true":
                    for oaq in fetch_openaq_jaipur(os.getenv("OPENAQ_API_KEY", "")):
                        ok, _ = validate_event(oaq)
                        if ok:
                            kafka_producer.produce(
                                topic,
                                key=oaq["station_id"].encode("utf-8"),
                                value=json.dumps(oaq).encode("utf-8"),
                            )
                            s3_writer.add(oaq)
                            sent_total += 1

            for _ in range(args.rate):
                if STOP_EVENT.is_set():
                    break
                if recent_events and random.random() < args.duplicate_rate:
                    ev = dict(random.choice(recent_events))
                    ev["ingest_time"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
                    dup_total += 1
                else:
                    ev = simulate_station_event(
                        args.late_rate, args.late_min, args.late_max, base_pm25, base_pm10
                    )
                    recent_events.append(ev)
                    if len(recent_events) > 500:
                        recent_events.pop(0)

                ok, reason = validate_event(ev)
                if not ok:
                    log.warning("Rejected invalid event: %s", reason)
                    continue

                kafka_producer.produce(
                    topic,
                    key=ev["station_id"].encode("utf-8"),
                    value=json.dumps(ev).encode("utf-8"),
                )
                s3_writer.add(ev)
                sent_total += 1

            kafka_producer.poll(0)

            if time.monotonic() - last_log >= 10:
                log.info(
                    "Split-write stats | sent=%d (dups=%d) | s3_flushed=%d (s3_errors=%d)",
                    sent_total,
                    dup_total,
                    s3_writer.total_flushed,
                    s3_writer.failed_flushes,
                )
                last_log = time.monotonic()

            elapsed = time.monotonic() - tick_start
            if elapsed < 1.0:
                STOP_EVENT.wait(1.0 - elapsed)
    finally:
        s3_writer.flush()
        kafka_producer.flush(10)
        log.info("Producer stopped cleanly. Total sent=%d, s3_flushed=%d", sent_total, s3_writer.total_flushed)


if __name__ == "__main__":
    main()
