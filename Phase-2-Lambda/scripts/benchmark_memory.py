
import argparse
import hashlib
import json
import subprocess
import sys
import time
import threading
from pathlib import Path

import psutil
import pyarrow.parquet as pq

BASE = Path(__file__).resolve().parents[1]
RAW_DIR = BASE / "data/s3_raw_parquet"

sys.path.insert(0, str(BASE / "local_runner"))

from disk_event_store import DiskEventStore

COLUMNS = [
    "event_id", "event_time",
    "station_id", "station_name",
    "zone", "lat", "lon",
    "pm25", "pm10", "no2",
    "so2", "o3", "co",
    "temperature_c", "humidity_pct"
]


def read_batches():

    for file in sorted(RAW_DIR.rglob("*.parquet")):

        parquet = pq.ParquetFile(file)

        try:
            for batch in parquet.iter_batches(
                batch_size=10000,
                columns=COLUMNS
            ):
                yield batch.to_pylist()
        finally:
            parquet.close()


def benchmark(mode):

    process = psutil.Process()

    baseline = process.memory_info().rss
    peak = [baseline]

    stop = threading.Event()

    def monitor():
        while not stop.is_set():
            peak[0] = max(
                peak[0],
                process.memory_info().rss
            )
            stop.wait(0.005)

    thread = threading.Thread(
        target=monitor,
        daemon=True
    )

    thread.start()

    start = time.perf_counter()

    total = 0
    store = None
    digest = hashlib.sha256()

    try:

        if mode == "memory":

            events = {}

            for batch in read_batches():

                total += len(batch)

                for ev in batch:
                    events[ev["event_id"]] = ev

            unique = len(events)

            values = events.values()

        else:

            store = DiskEventStore()

            for batch in read_batches():

                total += len(batch)
                store.add_many(batch)

            unique = len(store)

            values = store.values()

        for ev in values:

            payload = json.dumps(
                ev,
                sort_keys=True,
                separators=(",", ":")
            )

            digest.update(payload.encode("utf-8"))
            digest.update(b"\n")

        elapsed = time.perf_counter() - start

        peak[0] = max(
            peak[0],
            process.memory_info().rss
        )

    finally:

        if store is not None:
            store.close()

        stop.set()
        thread.join()

    result = {
        "mode": mode,
        "input_records": total,
        "unique_records": unique,
        "duplicates_removed": total - unique,
        "duration_seconds": round(elapsed, 3),
        "peak_ram_mib": round(peak[0] / 1024**2, 2),
        "additional_ram_mib": round(
            (peak[0] - baseline) / 1024**2, 2
        ),
        "checksum": digest.hexdigest()
    }

    print(json.dumps(result))


def compare():

    results = {}

    for mode in ["memory", "disk"]:

        print(f"\nRunning {mode} benchmark...", flush=True)

        output = subprocess.check_output(
            [
                sys.executable,
                str(Path(__file__).resolve()),
                "--mode",
                mode
            ],
            text=True
        )

        results[mode] = json.loads(
            output.strip().splitlines()[-1]
        )

    memory = results["memory"]
    disk = results["disk"]

    print("\n===== MEMORY BENCHMARK =====")

    print("\nRAM-based processing:")

    for key, value in memory.items():
        print(f"{key}: {value}")

    print("\nDisk-based processing:")

    for key, value in disk.items():
        print(f"{key}: {value}")

    same = (
        memory["input_records"] == disk["input_records"]
        and memory["unique_records"] == disk["unique_records"]
        and memory["checksum"] == disk["checksum"]
    )

    print("\n===== FINAL COMPARISON =====")

    reduction = (
        1 - disk["peak_ram_mib"] /
        memory["peak_ram_mib"]
    ) * 100

    print(
        "Peak RAM reduction (%):",
        round(reduction, 2)
    )

    print(
        "Data correctness:",
        "PASSED" if same else "FAILED"
    )

    if not same:
        raise RuntimeError("Benchmark outputs differ")


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--mode",
        choices=["memory", "disk"]
    )

    args = parser.parse_args()

    if args.mode:
        benchmark(args.mode)
    else:
        compare()
