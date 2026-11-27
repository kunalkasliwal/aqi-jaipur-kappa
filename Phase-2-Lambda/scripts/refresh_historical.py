
import argparse
import sqlite3
import sys
from pathlib import Path

import numpy as np
import pyarrow.dataset as ds

BASE = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(BASE / "jobs"))

from common_aqi import compute_indicative_aqi

DB_PATH = BASE / "data/local_lambda.db"
PARQUET_PATH = BASE / "data/historical_partitioned"

MONTH_NAMES = [
    "", "Jan", "Feb", "Mar", "Apr", "May",
    "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"
]


def refresh(year, month):

    if not DB_PATH.exists():
        raise FileNotFoundError("Initialize dashboard database first")

    dataset = ds.dataset(
        PARQUET_PATH,
        format="parquet",
        partitioning="hive"
    )

    # Partition pruning
    partition_filter = (
        (ds.field("year") == year) &
        (ds.field("month") == month)
    )

    conn = sqlite3.connect(DB_PATH, timeout=30)

    try:
        conn.execute("BEGIN IMMEDIATE")

        before = conn.execute(
            "SELECT COUNT(*) FROM historical_jaipur_hourly"
        ).fetchone()[0]

        # Read only selected monthly partition
        for batch in dataset.to_batches(
            filter=partition_filter,
            batch_size=10000
        ):

            rows = []

            for row in batch.to_pylist():

                ts = row["timestamp_utc"].isoformat()
                ts = ts.replace("+00:00", "Z")

                p25 = row["pm25"]
                p10 = row["pm10"]
                no2 = row["no2"]
                so2 = row["so2"]
                o3 = row["o3"]
                co = row["co_mg_m3"]

                aqi, _, category = compute_indicative_aqi(
                    p25, p10, no2, so2, o3, co
                )

                rows.append((
                    ts, p25, p10, no2, so2, o3, co,
                    row["temperature_c"],
                    row["humidity_pct"],
                    aqi, category
                ))

            conn.executemany(
                """
                INSERT OR IGNORE INTO
                historical_jaipur_hourly
                VALUES (?,?,?,?,?,?,?,?,?,?,?)
                """,
                rows
            )

        after = conn.execute(
            "SELECT COUNT(*) FROM historical_jaipur_hourly"
        ).fetchone()[0]

        added = after - before

        if added > 0:

            # Recalculate only affected calendar month
            # across all available historical years
            conn.execute(
                """
                INSERT OR REPLACE INTO
                historical_jaipur_monthly
                SELECT
                    ?, ?,
                    ROUND(AVG(pm25), 2),
                    ROUND(AVG(pm10), 2),
                    ROUND(AVG(no2), 2),
                    ROUND(AVG(o3), 2),
                    ROUND(AVG(indicative_aqi), 2),
                    COUNT(*)
                FROM historical_jaipur_hourly
                WHERE strftime('%m', timestamp_utc) = ?
                """,
                (month, MONTH_NAMES[month], f"{month:02d}")
            )

            # Refresh affected hourly baselines
            for hour in range(24):

                values = conn.execute(
                    """
                    SELECT pm25, pm10, no2,
                           so2, o3, co_mg_m3,
                           indicative_aqi
                    FROM historical_jaipur_hourly
                    WHERE strftime('%m', timestamp_utc) = ?
                    AND strftime('%H', timestamp_utc) = ?
                    """,
                    (f"{month:02d}", f"{hour:02d}")
                ).fetchall()

                if not values:
                    continue

                def avg(index):
                    numbers = [
                        row[index] for row in values
                        if row[index] is not None
                    ]
                    return round(
                        sum(numbers) / len(numbers), 2
                    ) if numbers else None

                aqis = [row[6] for row in values]

                conn.execute(
                    """
                    INSERT OR REPLACE INTO
                    historical_jaipur_baseline
                    VALUES (?,?,?,?,?,?,?,?,?,?,?)
                    """,
                    (
                        month, hour, len(values),
                        avg(0), avg(1), avg(2),
                        avg(3), avg(4), avg(5),
                        avg(6),
                        round(float(
                            np.percentile(aqis, 90)
                        ), 2)
                    )
                )

        conn.commit()

        print("\n===== INCREMENTAL DATABASE REFRESH =====")
        print(f"Selected partition: {year}/{month:02d}")
        print("Previous records:", before)
        print("New records inserted:", added)
        print("Total database records:", after)
        print("Duplicate timestamps prevented: Yes")
        print("Refresh completed successfully")

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()


if __name__ == "__main__":

    parser = argparse.ArgumentParser()
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument(
        "--month", type=int,
        choices=range(1, 13), required=True
    )

    args = parser.parse_args()

    refresh(args.year, args.month)
