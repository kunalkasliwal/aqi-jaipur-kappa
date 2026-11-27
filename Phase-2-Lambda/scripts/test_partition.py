
import pandas as pd
import time
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[1]

start = time.perf_counter()

df = pd.read_parquet(
    BASE_DIR / "data/historical_partitioned",
    filters=[
        ("year", "==", 2026),
        ("month", "==", 1)
    ],
    engine="pyarrow"
)

end = time.perf_counter()

print("Partition: January 2026")
print("Records processed:", len(df))
print("Execution time:", end - start, "seconds")
print(df.head())
