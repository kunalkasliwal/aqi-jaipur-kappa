
import subprocess
import sys
from pathlib import Path
from datetime import datetime, timedelta, timezone

import pyarrow.dataset as ds
import pyarrow.compute as pc

BASE = Path(__file__).resolve().parents[1]
SCRIPTS = BASE / "scripts"
PARQUET_PATH = BASE / "data/historical_partitioned"

# Retry recent dates to recover missing hourly records
RETRY_DAYS = 3

# Avoid requesting the current incomplete UTC day
API_DELAY_DAYS = 1


def run_script(script_name, *args):

    command = [
        sys.executable,
        str(SCRIPTS / script_name),
        *args
    ]

    subprocess.run(
        command,
        cwd=BASE,
        check=True
    )


def get_latest_timestamp():

    dataset = ds.dataset(
        PARQUET_PATH,
        format="parquet",
        partitioning="hive"
    )

    latest = None

    for batch in dataset.to_batches(
        columns=["timestamp_utc"],
        batch_size=10000
    ):

        value = pc.max(
            batch.column(0)
        ).as_py()

        if value is not None:
            if latest is None or value > latest:
                latest = value

    return latest


def update_pipeline():

    latest = get_latest_timestamp()

    if latest is None:
        raise RuntimeError(
            "Historical dataset is empty"
        )

    start = latest.date() - timedelta(
        days=RETRY_DAYS - 1
    )

    end = datetime.now(timezone.utc).date() - timedelta(
        days=API_DELAY_DAYS
    )

    print("\n===== AUTOMATIC HISTORICAL PIPELINE =====")
    print("Latest stored timestamp:", latest)
    print("Ingestion start:", start)
    print("Ingestion end:", end, flush=True)

    if start > end:
        print("No eligible dates to process")
        return

    # Stage 1: Incremental API ingestion
    print("\n[1/3] Fetching historical data", flush=True)

    run_script(
        "ingest_historical.py",
        "--start", start.isoformat(),
        "--end", end.isoformat()
    )

    # Stage 2: Refresh affected SQLite partitions
    print("\n[2/3] Refreshing serving database", flush=True)

    affected_months = set()

    current = start

    while current <= end:

        affected_months.add(
            (current.year, current.month)
        )

        current += timedelta(days=1)

    for year, month in sorted(affected_months):

        run_script(
            "refresh_historical.py",
            "--year", str(year),
            "--month", str(month)
        )

    # Stage 3: Final verification
    print("\n[3/3] Verifying historical storage")

    dataset = ds.dataset(
        PARQUET_PATH,
        format="parquet",
        partitioning="hive"
    )

    print("Total Parquet records:", dataset.count_rows())
    print("Latest timestamp:", get_latest_timestamp())
    print("Historical pipeline completed successfully")


if __name__ == "__main__":
    update_pipeline()
