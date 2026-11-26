"""
Lambda Speed Layer: Spark Structured Streaming job.

Reads live JSON events from Kafka `aq_events`, applies:
  - Explicit Schema v1 parsing
  - 15-minute event-time watermark
  - Idempotent event_id deduplication within watermark
  - 5-minute tumbling window aggregation per station
  - Shared Indian CPCB AQI calculation (common_aqi.py)
Writes:
  - speed_station_5m (PostgreSQL upsert on (station_id, window_start))
  - late_events_audit (for events arriving > watermark behind ingest_time)
"""

from __future__ import annotations

import os
import sys

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

sys.path.insert(0, "/opt/jobs")
from common_aqi import compute_indicative_aqi  # noqa: E402

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("event_time", StringType(), False),
        StructField("ingest_time", StringType(), False),
        StructField("station_id", StringType(), False),
        StructField("station_name", StringType(), True),
        StructField("zone", StringType(), True),
        StructField("lat", DoubleType(), True),
        StructField("lon", DoubleType(), True),
        StructField("source_type", StringType(), False),
        StructField("pm25", DoubleType(), True),
        StructField("pm10", DoubleType(), True),
        StructField("no2", DoubleType(), True),
        StructField("so2", DoubleType(), True),
        StructField("o3", DoubleType(), True),
        StructField("co", DoubleType(), True),
        StructField("temperature_c", DoubleType(), True),
        StructField("humidity_pct", DoubleType(), True),
        StructField("schema_version", IntegerType(), True),
    ]
)

PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB = os.getenv("POSTGRES_DB", "jaipur_aqi_lambda")
PG_USER = os.getenv("POSTGRES_USER", "data_engineer")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "change-me-strong-password")
WATERMARK_MINUTES = int(os.getenv("WATERMARK_MINUTES", "15"))
WINDOW_MINUTES = int(os.getenv("WINDOW_MINUTES", "5"))


def get_pg_conn():
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASS
    )


def upsert_speed_batch(batch_df, _batch_id: int) -> None:
    rows = batch_df.collect()
    if not rows:
        return
    records = []
    for r in rows:
        aqi_val, dominant, category = compute_indicative_aqi(
            r["avg_pm25"], r["avg_pm10"], r["avg_no2"], r["avg_so2"], r["avg_o3"], r["avg_co"]
        )
        records.append(
            (
                r["station_id"],
                r["station_name"] or r["station_id"],
                r["zone"] or "Jaipur",
                float(r["lat"] or 26.9124),
                float(r["lon"] or 75.7873),
                r["window_start"],
                r["window_end"],
                r["avg_pm25"],
                r["avg_pm10"],
                r["avg_no2"],
                r["avg_so2"],
                r["avg_o3"],
                r["avg_co"],
                r["avg_temp_c"],
                r["avg_humidity_pct"],
                int(r["event_count"]),
                int(aqi_val),
                dominant,
                category,
            )
        )
    sql = """
        INSERT INTO speed_station_5m (
            station_id, station_name, zone, lat, lon, window_start, window_end,
            avg_pm25, avg_pm10, avg_no2, avg_so2, avg_o3, avg_co,
            avg_temp_c, avg_humidity_pct, event_count,
            indicative_aqi, dominant_pollutant, aqi_category, updated_at
        ) VALUES %s
        ON CONFLICT (station_id, window_start) DO UPDATE SET
            avg_pm25 = EXCLUDED.avg_pm25,
            avg_pm10 = EXCLUDED.avg_pm10,
            avg_no2 = EXCLUDED.avg_no2,
            avg_so2 = EXCLUDED.avg_so2,
            avg_o3 = EXCLUDED.avg_o3,
            avg_co = EXCLUDED.avg_co,
            avg_temp_c = EXCLUDED.avg_temp_c,
            avg_humidity_pct = EXCLUDED.avg_humidity_pct,
            event_count = EXCLUDED.event_count,
            indicative_aqi = EXCLUDED.indicative_aqi,
            dominant_pollutant = EXCLUDED.dominant_pollutant,
            aqi_category = EXCLUDED.aqi_category,
            updated_at = NOW();
    """
    template = "(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,NOW())"
    with get_pg_conn() as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, records, template=template)
        conn.commit()


def audit_late_events(batch_df, _batch_id: int) -> None:
    rows = batch_df.collect()
    if not rows:
        return
    records = [
        (
            r["event_id"],
            r["station_id"],
            r["source_type"],
            r["event_ts"],
            r["ingest_ts"],
            int(r["delay_seconds"]),
        )
        for r in rows
    ]
    sql = """
        INSERT INTO late_events_audit (
            event_id, station_id, source_type, event_time, ingest_time, delay_seconds
        ) VALUES %s
        ON CONFLICT (event_id) DO NOTHING;
    """
    with get_pg_conn() as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, records)
        conn.commit()


def main() -> None:
    spark = (
        SparkSession.builder.appName("JaipurAQI-Lambda-SpeedLayer")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "6")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
    topic = os.getenv("TOPIC", "aq_events")

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", os.getenv("KAFKA_STARTING_OFFSETS", "latest"))
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw_stream.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("d"))
        .select("d.*")
        .withColumn("event_ts", F.to_timestamp("event_time"))
        .withColumn("ingest_ts", F.to_timestamp("ingest_time"))
        .filter(F.col("event_id").isNotNull() & F.col("event_ts").isNotNull())
    )

    # Audit events arriving beyond the watermark threshold (handled later by Batch Layer)
    late_events = (
        parsed.withColumn(
            "delay_seconds",
            F.unix_timestamp("ingest_ts") - F.unix_timestamp("event_ts"),
        )
        .filter(F.col("delay_seconds") > WATERMARK_MINUTES * 60)
        .select("event_id", "station_id", "source_type", "event_ts", "ingest_ts", "delay_seconds")
    )

    late_query = (
        late_events.writeStream.outputMode("append")
        .foreachBatch(audit_late_events)
        .option("checkpointLocation", "/opt/checkpoints/speed_late_audit")
        .trigger(processingTime="30 seconds")
        .start()
    )

    deduped = parsed.withWatermark("event_ts", f"{WATERMARK_MINUTES} minutes").dropDuplicatesWithinWatermark(
        ["event_id"]
    )

    windowed = (
        deduped.groupBy(
            F.window("event_ts", f"{WINDOW_MINUTES} minutes").alias("w"),
            "station_id",
            "station_name",
            "zone",
            "lat",
            "lon",
        )
        .agg(
            F.round(F.avg("pm25"), 2).alias("avg_pm25"),
            F.round(F.avg("pm10"), 2).alias("avg_pm10"),
            F.round(F.avg("no2"), 2).alias("avg_no2"),
            F.round(F.avg("so2"), 2).alias("avg_so2"),
            F.round(F.avg("o3"), 2).alias("avg_o3"),
            F.round(F.avg("co"), 4).alias("avg_co"),
            F.round(F.avg("temperature_c"), 2).alias("avg_temp_c"),
            F.round(F.avg("humidity_pct"), 2).alias("avg_humidity_pct"),
            F.count("*").alias("event_count"),
        )
        .select(
            "station_id",
            "station_name",
            "zone",
            "lat",
            "lon",
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "avg_pm25",
            "avg_pm10",
            "avg_no2",
            "avg_so2",
            "avg_o3",
            "avg_co",
            "avg_temp_c",
            "avg_humidity_pct",
            "event_count",
        )
    )

    speed_query = (
        windowed.writeStream.outputMode("update")
        .foreachBatch(upsert_speed_batch)
        .option("checkpointLocation", "/opt/checkpoints/speed_windows")
        .trigger(processingTime="30 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()
    late_query.stop()
    speed_query.stop()


if __name__ == "__main__":
    main()
