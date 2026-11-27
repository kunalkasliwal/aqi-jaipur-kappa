
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

BASE = Path(__file__).resolve().parents[1]

SOURCE = BASE / "data/s3_raw"
TARGET = BASE / "data/s3_raw_parquet"

SCHEMA = pa.schema([
    ("event_id", pa.string()),
    ("event_time", pa.string()),
    ("ingest_time", pa.string()),
    ("station_id", pa.string()),
    ("station_name", pa.string()),
    ("zone", pa.string()),
    ("lat", pa.float64()),
    ("lon", pa.float64()),
    ("source_type", pa.string()),
    ("pm25", pa.float64()),
    ("pm10", pa.float64()),
    ("no2", pa.float64()),
    ("so2", pa.float64()),
    ("o3", pa.float64()),
    ("co", pa.float64()),
    ("temperature_c", pa.float64()),
    ("humidity_pct", pa.float64()),
    ("schema_version", pa.int64())
])

BATCH_SIZE = 50000


def migrate():

    if TARGET.exists():
        raise FileExistsError(
            "Target already exists. Verify previous migration first."
        )

    total_source_rows = 0
    total_target_rows = 0
    total_source_files = 0
    total_target_files = 0
    total_source_bytes = 0

    partitions = sorted(SOURCE.glob("dt=*/hr=*"))

    if not partitions:
        raise RuntimeError("No raw partitions found")

    for partition in partitions:

        files = sorted(partition.glob("*.jsonl"))

        if not files:
            continue

        relative = partition.relative_to(SOURCE)
        output = TARGET / relative
        output.mkdir(parents=True, exist_ok=True)

        output_file = output / "part-000.parquet"

        rows = []
        partition_rows = 0

        with pq.ParquetWriter(
            output_file,
            SCHEMA,
            compression="snappy"
        ) as writer:

            for file in files:

                total_source_files += 1
                total_source_bytes += file.stat().st_size

                with file.open("r", encoding="utf-8") as f:

                    for line in f:

                        if not line.strip():
                            continue

                        event = json.loads(line)

                        if set(event) != set(SCHEMA.names):
                            raise ValueError(
                                f"Schema mismatch in {file}"
                            )

                        rows.append(event)
                        partition_rows += 1

                        if len(rows) >= BATCH_SIZE:

                            writer.write_table(
                                pa.Table.from_pylist(
                                    rows, schema=SCHEMA
                                )
                            )
                            rows.clear()

            if rows:
                writer.write_table(
                    pa.Table.from_pylist(
                        rows, schema=SCHEMA
                    )
                )

        # Verify migrated record count
        verified_rows = pq.ParquetFile(
            output_file
        ).metadata.num_rows

        assert partition_rows == verified_rows

        total_source_rows += partition_rows
        total_target_rows += verified_rows
        total_target_files += 1

        print(
            f"{relative}: "
            f"{len(files)} JSONL files -> 1 Parquet file | "
            f"{verified_rows} records"
        )

    total_target_bytes = sum(
        f.stat().st_size
        for f in TARGET.rglob("*.parquet")
    )

    assert total_source_rows == total_target_rows

    print("\n===== RAW DATA MIGRATION =====")
    print("Original files:", total_source_files)
    print("Parquet files:", total_target_files)
    print("Original records:", total_source_rows)
    print("Migrated records:", total_target_rows)

    print(
        "Original size (MiB):",
        round(total_source_bytes / 1024**2, 2)
    )

    print(
        "Parquet size (MiB):",
        round(total_target_bytes / 1024**2, 2)
    )

    if total_source_bytes:
        print(
            "Storage reduction:",
            round(
                (1 - total_target_bytes /
                 total_source_bytes) * 100, 2
            ),
            "%"
        )

    print("Record count verification: PASSED")
    print("Original JSONL files preserved")


if __name__ == "__main__":
    migrate()
