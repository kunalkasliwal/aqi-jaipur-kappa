
import sqlite3
from pathlib import Path

BASE = Path(__file__).resolve().parents[1]
DB_PATH = BASE / "data/local_lambda.db"

if not DB_PATH.exists():
    raise FileNotFoundError(DB_PATH)

conn = sqlite3.connect(DB_PATH, timeout=30)

try:
    conn.executescript("""
        CREATE INDEX IF NOT EXISTS idx_batch_window
        ON batch_station_5m(window_start);

        CREATE INDEX IF NOT EXISTS idx_speed_window
        ON speed_station_5m(window_start);

        CREATE INDEX IF NOT EXISTS idx_batch_run_status
        ON batch_runs(status, run_id DESC);

        CREATE INDEX IF NOT EXISTS idx_hist_month_hour
        ON historical_jaipur_hourly(
            strftime('%m', timestamp_utc),
            strftime('%H', timestamp_utc)
        );
    """)

    conn.execute("ANALYZE")
    conn.commit()

    print("\n===== DATABASE OPTIMIZATION =====")

    indexes = conn.execute("""
        SELECT name, tbl_name
        FROM sqlite_master
        WHERE type = 'index'
        AND name LIKE 'idx_%'
    """).fetchall()

    for name, table in indexes:
        print(f"{table}: {name}")

    print("\n===== QUERY PLAN VERIFICATION =====")

    queries = [
        (
            "Batch window lookup",
            "SELECT * FROM batch_station_5m "
            "ORDER BY window_start DESC LIMIT 100"
        ),
        (
            "Speed window lookup",
            "SELECT * FROM speed_station_5m "
            "ORDER BY window_start DESC LIMIT 100"
        ),
        (
            "Historical baseline lookup",
            "SELECT pm25, pm10, indicative_aqi "
            "FROM historical_jaipur_hourly "
            "WHERE strftime('%m', timestamp_utc) = '11' "
            "AND strftime('%H', timestamp_utc) = '17'"
        ),
        (
            "Latest successful batch",
            "SELECT * FROM batch_runs "
            "WHERE status='SUCCESS' "
            "ORDER BY run_id DESC LIMIT 1"
        )
    ]

    for name, query in queries:
        print(f"\n{name}:")

        plan = conn.execute(
            "EXPLAIN QUERY PLAN " + query
        ).fetchall()

        for row in plan:
            print(row[3])

    print("\nDatabase optimization completed")

finally:
    conn.close()
