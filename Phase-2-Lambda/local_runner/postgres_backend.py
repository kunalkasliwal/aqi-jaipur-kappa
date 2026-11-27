import os
from pathlib import Path
from datetime import datetime, date, timezone
from decimal import Decimal

import psycopg2
from psycopg2.extras import RealDictCursor


def load_settings():
    settings = {}
    env_path = Path(__file__).resolve().parents[1] / ".env"

    if env_path.exists():
        for line in env_path.read_text(encoding="utf-8-sig").splitlines():
            line = line.strip()

            if not line or line.startswith("#") or "=" not in line:
                continue

            key, value = line.split("=", 1)
            settings[key.strip()] = value.strip().strip('"').strip("'")

    return settings


def get_pg_connection():
    settings = load_settings()

    def setting(key, default):
        return os.getenv(key, settings.get(key, default))

    conn = psycopg2.connect(
        host="127.0.0.1",
        port=5432,
        dbname=setting("POSTGRES_DB", "jaipur_aqi_lambda"),
        user=setting("POSTGRES_USER", "data_engineer"),
        password=setting(
            "POSTGRES_PASSWORD",
            "change-me-strong-password"
        ),
        connect_timeout=5,
        cursor_factory=RealDictCursor,
        options="-c timezone=UTC"
    )

    conn.set_session(readonly=True)
    return conn


def json_value(value):
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat().replace(
            "+00:00", "Z"
        )

    if isinstance(value, date):
        return value.isoformat()

    if isinstance(value, Decimal):
        return float(value)

    return value


def normalize_row(row):
    return {
        key: json_value(value)
        for key, value in dict(row).items()
    }


def query_all(conn, sql):
    with conn.cursor() as cur:
        cur.execute(sql)
        return [normalize_row(row) for row in cur.fetchall()]


def query_one(conn, sql):
    rows = query_all(conn, sql)
    return rows[0] if rows else {}


def test_connection():
    conn = get_pg_connection()

    try:
        result = query_one(
            conn,
            """
            SELECT
                (SELECT COUNT(*) FROM batch_station_5m)
                    AS batch_rows,
                (SELECT COUNT(*) FROM speed_station_5m)
                    AS speed_rows,
                (SELECT COUNT(*) FROM unified_station_5m)
                    AS unified_rows,
                (SELECT COUNT(*) FROM historical_jaipur_hourly)
                    AS historical_rows
            """
        )

        print("PostgreSQL connection successful")
        print(result)

    finally:
        conn.close()

def get_dashboard_data():
    conn = get_pg_connection()

    try:
        cutoff = query_one(
            conn,
            """
            SELECT cutoff_ts, completed_at,
                   records_read, windows_written
            FROM batch_runs
            WHERE status = 'SUCCESS'
            ORDER BY run_id DESC
            LIMIT 1
            """
        )

        stations = query_all(
            conn,
            """
            SELECT DISTINCT ON (station_id) *
            FROM unified_vs_historical
            ORDER BY station_id, window_start DESC
            """
        )

        stations.sort(
            key=lambda row: row["indicative_aqi"],
            reverse=True
        )

        timeseries = query_all(
            conn,
            """
            SELECT
                window_start,
                ROUND(AVG(indicative_aqi)::numeric, 1)
                    AS unified_aqi,
                ROUND(AVG(hist_avg_aqi)::numeric, 1)
                    AS hist_baseline_aqi,
                ROUND(AVG(avg_pm25)::numeric, 1)
                    AS unified_pm25,
                ROUND(AVG(avg_pm10)::numeric, 1)
                    AS unified_pm10,
                ROUND(AVG(hist_avg_pm25)::numeric, 1)
                    AS hist_pm25,
                ROUND(AVG(hist_avg_pm10)::numeric, 1)
                    AS hist_pm10,
                SUM(event_count) AS total_events,
                MAX(serving_source) AS serving_source
            FROM unified_vs_historical
            GROUP BY window_start
            ORDER BY window_start DESC
            LIMIT 24
            """
        )

        timeseries.reverse()

        monthly = query_all(
            conn,
            """
            SELECT *
            FROM historical_jaipur_monthly
            ORDER BY month_num
            """
        )

        counts = query_one(
            conn,
            """
            SELECT
                (SELECT COUNT(*)
                 FROM batch_station_5m) AS batch_rows,

                (SELECT COUNT(*)
                 FROM speed_station_5m) AS speed_rows,

                (SELECT COUNT(*)
                 FROM unified_station_5m) AS unified_rows,

                (SELECT COUNT(*)
                 FROM historical_jaipur_hourly)
                    AS historical_rows,

                (SELECT COUNT(*)
                 FROM late_events_audit) AS late_events,

                (SELECT COUNT(*)
                 FROM batch_runs
                 WHERE status = 'SUCCESS')
                    AS batch_runs_completed,

                (SELECT COUNT(*) FROM (
                    SELECT station_id, window_start
                    FROM unified_station_5m
                    GROUP BY station_id, window_start
                    HAVING COUNT(*) > 1
                 ) AS duplicates) AS duplicate_keys
            """
        )

        def average(column):
            values = [
                row[column]
                for row in stations
                if row.get(column) is not None
            ]

            return (
                round(sum(values) / len(values), 1)
                if values else 0.0
            )

        city_aqi = average("indicative_aqi")
        hist_aqi = average("hist_avg_aqi")

        delta = (
            round((city_aqi - hist_aqi) / hist_aqi * 100, 1)
            if hist_aqi else 0.0
        )

        return {
            "backend_mode": "postgres",
            "summary": {
                "city_unified_aqi": city_aqi,
                "city_pm25": average("avg_pm25"),
                "city_pm10": average("avg_pm10"),
                "hist_baseline_aqi": hist_aqi,
                "delta_vs_hist_pct": delta,
                "active_stations": len(stations),
                "batch_cutoff_ts": cutoff.get(
                    "cutoff_ts",
                    "1970-01-01T00:00:00Z"
                ),
                "unified_duplicate_keys":
                    counts["duplicate_keys"],
                "late_events_audited":
                    counts["late_events"],
                "historical_hours_loaded":
                    counts["historical_rows"]
            },
            "stations": stations,
            "timeseries": timeseries,
            "historical_monthly": monthly,
            "metrics": {
                "batch_runs_completed":
                    counts["batch_runs_completed"],
                "batch_rows": counts["batch_rows"],
                "speed_rows": counts["speed_rows"],
                "unified_rows": counts["unified_rows"],
                "events_produced": None,
                "s3_events_written": None,
                "s3_files_written": None,
                "duplicates_dropped_speed": None
            },
            "config": {
                "controls_enabled": False
            }
        }

    finally:
        conn.close()
if __name__ == "__main__":
    test_connection()