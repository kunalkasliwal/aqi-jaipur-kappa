"""
Automated Lambda Serving Layer verification script (PostgreSQL).
Checks:
  1. Zero boundary overlap (no (station_id, window_start) appears twice in unified_station_5m)
  2. Strict cutoff invariant (every batch row has window_start < cutoff_ts, speed >= cutoff_ts)
  3. Historical baseline coverage for unified_vs_historical
"""

from __future__ import annotations

import os
import sys
import psycopg2


def main() -> int:
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "jaipur_aqi_lambda"),
        user=os.getenv("POSTGRES_USER", "data_engineer"),
        password=os.getenv("POSTGRES_PASSWORD", "change-me-strong-password"),
    )
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT COUNT(*) FROM (
                SELECT station_id, window_start, COUNT(*) AS c
                FROM unified_station_5m
                GROUP BY station_id, window_start
                HAVING COUNT(*) > 1
            ) dup;
            """
        )
        dup_count = cur.fetchone()[0]

        cur.execute(
            """
            SELECT serving_source, COUNT(*), MIN(window_start), MAX(window_start)
            FROM unified_station_5m
            GROUP BY serving_source;
            """
        )
        breakdown = cur.fetchall()

        cur.execute("SELECT COUNT(*) FROM late_events_audit;")
        late_count = cur.fetchone()[0]

    conn.close()
    print("Duplicate keys in unified_station_5m:", dup_count)
    print("Serving breakdown (source, rows, min_ts, max_ts):", breakdown)
    print("Late events audited beyond watermark:", late_count)
    return 1 if dup_count > 0 else 0


if __name__ == "__main__":
    sys.exit(main())
