"""
Lambda Batch Layer: Idempotent Spark Batch job reading S3 partitioned Parquet.

Responsibilities:
  1. Reads raw append-only Parquet from S3 (s3a://<bucket>/raw/dt=*/hr=*/).
  2. Deduplicates globally by `event_id` (so re-running or late arrivals never duplicate).
  3. Aggregates 5-minute tumbling windows using the exact same AQI logic (`common_aqi.py`).
  4. Atomically upserts windows into `batch_station_5m` and advances `batch_runs.cutoff_ts`.
     Because `unified_station_5m` takes batch where `window_start < cutoff_ts` and speed
     where `window_start >= cutoff_ts`, advancing `cutoff_ts` cleanly reconciles all late
     and duplicate records without double-counting.
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime, timedelta, timezone

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, "/opt/jobs")
from common_aqi import compute_indicative_aqi  # noqa: E402

PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB = os.getenv("POSTGRES_DB", "jaipur_aqi_lambda")
PG_USER = os.getenv("POSTGRES_USER", "data_engineer")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "change-me-strong-password")
WINDOW_MINUTES = int(os.getenv("WINDOW_MINUTES", "5"))


def get_pg_conn():
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASS
    )


def build_spark() -> SparkSession:
    builder = (
        SparkSession.builder.appName("JaipurAQI-Lambda-BatchLayer")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
    )
    endpoint = os.getenv("S3_ENDPOINT_URL", "").strip()
    if endpoint:
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", endpoint)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        )
    aws_key = os.getenv("AWS_ACCESS_KEY_ID", "").strip()
    aws_secret = os.getenv("AWS_SECRET_ACCESS_KEY", "").strip()
    aws_token = os.getenv("AWS_SESSION_TOKEN", "").strip()
    if aws_key and aws_secret:
        builder = builder.config("spark.hadoop.fs.s3a.access.key", aws_key).config(
            "spark.hadoop.fs.s3a.secret.key", aws_secret
        )
        if aws_token:
            builder = builder.config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            ).config("spark.hadoop.fs.s3a.session.token", aws_token)
    return builder.getOrCreate()


def main() -> None:
    parser = argparse.ArgumentParser(description="Jaipur AQI Lambda Idempotent Batch Job")
    parser.add_argument("--lookback-hours", type=int, default=int(os.getenv("BATCH_LOOKBACK_HOURS", "3")))
    parser.add_argument("--full-recompute", action="store_true")
    args = parser.parse_args()

    s3_bucket = os.getenv("S3_BUCKET", "aqi-jaipur-raw")
    s3_prefix = os.getenv("S3_PREFIX", "raw").strip("/")
    base_path = os.getenv(
        "RAW_PARQUET_PATH",
        f"s3a://{s3_bucket}/{s3_prefix}"
    )

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    now_utc = datetime.now(timezone.utc)
    # Authoritative batch cutoff = start of the current open hour (or 5-min boundary in fast demo)
    cutoff_dt = now_utc.replace(minute=(now_utc.minute // WINDOW_MINUTES) * WINDOW_MINUTES, second=0, microsecond=0)
    cutoff_dt = cutoff_dt - timedelta(minutes=WINDOW_MINUTES)

    with get_pg_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO batch_runs (cutoff_ts, status, notes) VALUES (%s, 'RUNNING', %s) RETURNING run_id",
                (cutoff_dt, f"lookback_hours={args.lookback_hours}, full={args.full_recompute}"),
            )
            run_id = cur.fetchone()[0]
        conn.commit()

    
    try:
        # Read partitioned Parquet dataset
        raw_df = (
            spark.read
            .option("basePath", base_path)
            .parquet(base_path)
        )

        if not args.full_recompute:
            start_dt = cutoff_dt - timedelta(
                hours=args.lookback_hours
            )

            # Generate required date/hour partitions
            partition_time = start_dt.replace(
                minute=0, second=0, microsecond=0
            )

            partition_filter = F.lit(False)

            while partition_time < cutoff_dt:
                partition_filter = partition_filter | (
                    (F.col("dt") == F.lit(
                        partition_time.strftime("%Y-%m-%d")
                    ).cast("date")) &
                    (F.col("hr") == partition_time.hour)
                )

                partition_time += timedelta(hours=1)

            # Partition pruning
            raw_df = raw_df.filter(partition_filter)

        df = raw_df.withColumn(
            "event_ts", F.to_timestamp("event_time")
        ).filter(
            F.col("event_id").isNotNull() &
            F.col("event_ts").isNotNull()
        )

        if not args.full_recompute:
            df = df.filter(
                F.col("event_ts") >= F.lit(start_dt)
            )

        df = df.filter(
            F.col("event_ts") < F.lit(cutoff_dt)
        )

        # Display Spark execution plan
        df.explain(True)


        records_read = df.count()
        deduped = df.dropDuplicates(["event_id"])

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

        rows = windowed.collect()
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
            INSERT INTO batch_station_5m (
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
                if records:
                    execute_values(cur, sql, records, template=template)
                cur.execute(
                    """
                    UPDATE batch_runs
                    SET completed_at = NOW(),
                        hours_processed = %s,
                        records_read = %s,
                        windows_written = %s,
                        status = 'SUCCESS'
                    WHERE run_id = %s
                    """,
                    (args.lookback_hours, records_read, len(records), run_id),
                )
            conn.commit()
        print(f"Batch run {run_id} SUCCESS: read={records_read}, windows={len(records)}, cutoff={cutoff_dt.isoformat()}")
    except Exception as exc:
        with get_pg_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE batch_runs SET completed_at = NOW(), status = 'FAILED', notes = %s WHERE run_id = %s",
                    (str(exc)[:500], run_id),
                )
            conn.commit()
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
