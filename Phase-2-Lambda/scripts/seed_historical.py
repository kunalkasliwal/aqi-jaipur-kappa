"""
Seeds PostgreSQL `historical_jaipur_hourly` and `historical_jaipur_baseline` from
data/historical_partitioned/ using the shared Indian CPCB AQI logic.
"""

from __future__ import annotations

import pyarrow.dataset as ds
import os
import sys
from collections import defaultdict
from datetime import datetime

import numpy as np
import psycopg2
from psycopg2.extras import execute_values

sys.path.insert(0, "/app")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "jobs"))
from common_aqi import compute_indicative_aqi  # noqa: E402


def _f(val: str):
    if val is None or val == "":
        return None
    return float(val)


def main() -> None:
    parquet_path = os.getenv(
        "HISTORICAL_PARQUET",
        "/app/historical_partitioned",
    )

    if not os.path.exists(parquet_path):
        parquet_path = os.path.join(
            os.path.dirname(__file__),
            "..",
            "data",
            "historical_partitioned"
        )

    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "jaipur_aqi_lambda"),
        user=os.getenv("POSTGRES_USER", "data_engineer"),
        password=os.getenv("POSTGRES_PASSWORD", "change-me-strong-password"),
    )

    hourly_rows = []
    grouped = defaultdict(list)

    dataset = ds.dataset(
        parquet_path,
        format="parquet",
        partitioning="hive"
    )

    for batch in dataset.to_batches(batch_size=10000):
        for row in batch.to_pylist():
            pm25 = _f(row["pm25"])
            pm10 = _f(row["pm10"])
            no2 = _f(row["no2"])
            so2 = _f(row["so2"])
            o3 = _f(row["o3"])
            co = _f(row["co_mg_m3"])
            temp = _f(row["temperature_c"])
            hum = _f(row["humidity_pct"])
            aqi, _, cat = compute_indicative_aqi(pm25, pm10, no2, so2, o3, co)
            ts = row["timestamp_utc"].isoformat().replace("+00:00", "Z")
            dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
            hourly_rows.append((ts, pm25, pm10, no2, so2, o3, co, temp, hum, aqi, cat))
            grouped[(dt.month, dt.hour)].append((pm25, pm10, no2, so2, o3, co, aqi))

    baseline_rows = []
    for (m, h), vals in sorted(grouped.items()):
        arr_aqi = [v[6] for v in vals]
        def avg_idx(i: int):
            xs = [v[i] for v in vals if v[i] is not None]
            return round(float(sum(xs) / len(xs)), 2) if xs else None
        baseline_rows.append(
            (
                m,
                h,
                len(vals),
                avg_idx(0),
                avg_idx(1),
                avg_idx(2),
                avg_idx(3),
                avg_idx(4),
                avg_idx(5),
                round(float(np.mean(arr_aqi)), 2),
                round(float(np.percentile(arr_aqi, 90)), 2),
            )
        )

    with conn.cursor() as cur:
        execute_values(
            cur,
            """
            INSERT INTO historical_jaipur_hourly (
                timestamp_utc, pm25, pm10, no2, so2, o3, co_mg_m3,
                temperature_c, humidity_pct, indicative_aqi, aqi_category
            ) VALUES %s
            ON CONFLICT (timestamp_utc) DO NOTHING;
            """,
            hourly_rows,
        )
        execute_values(
            cur,
            """
            INSERT INTO historical_jaipur_baseline (
                month_num, hour_utc, sample_days,
                hist_avg_pm25, hist_avg_pm10, hist_avg_no2, hist_avg_so2,
                hist_avg_o3, hist_avg_co, hist_avg_aqi, hist_p90_aqi
            ) VALUES %s
            ON CONFLICT (month_num, hour_utc) DO UPDATE SET
                sample_days = EXCLUDED.sample_days,
                hist_avg_pm25 = EXCLUDED.hist_avg_pm25,
                hist_avg_pm10 = EXCLUDED.hist_avg_pm10,
                hist_avg_no2 = EXCLUDED.hist_avg_no2,
                hist_avg_so2 = EXCLUDED.hist_avg_so2,
                hist_avg_o3 = EXCLUDED.hist_avg_o3,
                hist_avg_co = EXCLUDED.hist_avg_co,
                hist_avg_aqi = EXCLUDED.hist_avg_aqi,
                hist_p90_aqi = EXCLUDED.hist_p90_aqi;
            """,
            baseline_rows,
        )
    conn.commit()
    conn.close()
    print(f"Seeded {len(hourly_rows)} historical hourly rows and {len(baseline_rows)} baseline buckets.")


if __name__ == "__main__":
    main()
