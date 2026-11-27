
import os
import uuid
import shutil
from pathlib import Path
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pyarrow.parquet as pq

BASE = Path(__file__).resolve().parents[1]

RAW_DIR = BASE / "data/s3_raw_parquet"
BACKUP_DIR = Path.home() / "AQI_Compaction_Backup"

# Compaction configuration
MIN_FILES = 5
TARGET_SIZE = 128 * 1024 * 1024
BATCH_SIZE = 10000
SAFETY_DELAY_HOURS = 1


def compact_partition(partition):

    files = sorted(partition.glob("*.parquet"))

    if len(files) < MIN_FILES:
        return 0, 0

    # Select small files only
    files = [
        f for f in files
        if f.stat().st_size < TARGET_SIZE
    ]

    if len(files) < MIN_FILES:
        return 0, 0

    # Limit the amount of data per compaction
    selected = []
    total_bytes = 0

    for file in files:
        size = file.stat().st_size

        if total_bytes + size > TARGET_SIZE:
            break

        selected.append(file)
        total_bytes += size

    if len(selected) < MIN_FILES:
        return 0, 0

    schema = pq.read_schema(selected[0])

    expected_rows = sum(
        pq.read_metadata(f).num_rows
        for f in selected
    )

    output = partition / (
        f"compact-{uuid.uuid4().hex}.parquet"
    )

    temp = output.with_suffix(".tmp")

    # Read and write in bounded batches
    with pq.ParquetWriter(
        temp,
        schema,
        compression="snappy"
    ) as writer:

        for file in selected:

            parquet = pq.ParquetFile(file)

            try:
                for batch in parquet.iter_batches(
                    batch_size=BATCH_SIZE
                ):
                    table = pa.Table.from_batches([batch])
                    writer.write_table(table.cast(schema))
            finally:
                parquet.close()
    actual_rows = pq.read_metadata(temp).num_rows

    if actual_rows != expected_rows:
        temp.unlink()
        raise RuntimeError("Record count mismatch")

    # Preserve original files outside raw storage
    backup = (
        BACKUP_DIR
        / uuid.uuid4().hex
        / partition.relative_to(RAW_DIR)
    )

    backup.mkdir(parents=True, exist_ok=True)

    moved = []

    try:
        for file in selected:
            destination = backup / file.name
            shutil.move(str(file), str(destination))
            moved.append((file, destination))

        os.replace(temp, output)

    except Exception:
        for original, archived in reversed(moved):
            if archived.exists():
                shutil.move(str(archived), str(original))
        raise

    print(f"\nPartition: {partition.relative_to(RAW_DIR)}")
    print(f"Files: {len(selected)} -> 1")
    print(f"Records preserved: {actual_rows}")
    print("Verification: PASSED")

    return len(selected), 1


def run_compaction():

    now = datetime.now(timezone.utc)

    before = len(list(RAW_DIR.rglob("*.parquet")))

    total_input = 0
    total_output = 0

    for partition in sorted(RAW_DIR.glob("dt=*/hr=*")):

        day = partition.parent.name.split("=")[1]
        hour = partition.name.split("=")[1]

        partition_start = datetime.fromisoformat(
            f"{day}T{hour}:00:00+00:00"
        )

        partition_end = partition_start + timedelta(hours=1)

        # Skip recent partitions that may receive late events
        if partition_end + timedelta(
            hours=SAFETY_DELAY_HOURS
        ) > now:
            print(f"Skipping recent partition: {partition}")
            continue

        inputs, outputs = compact_partition(partition)

        total_input += inputs
        total_output += outputs

    after = len(list(RAW_DIR.rglob("*.parquet")))

    print("\n===== COMPACTION SUMMARY =====")
    print("Files before:", before)
    print("Files after:", after)
    print("Input files compacted:", total_input)
    print("New compacted files:", total_output)
    print("Net file reduction:", before - after)
    print("Original files backed up")


if __name__ == "__main__":
    run_compaction()
