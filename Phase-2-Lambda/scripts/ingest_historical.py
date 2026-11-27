
import argparse
import os
from pathlib import Path
from datetime import date, timedelta

import pandas as pd
import requests

BASE_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = BASE_DIR / "data/historical_partitioned"

LATITUDE = 26.9124
LONGITUDE = 75.7873

AQ_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
WEATHER_URL = "https://archive-api.open-meteo.com/v1/archive"

AQ_COLUMNS = {
    "pm2_5": "pm25",
    "pm10": "pm10",
    "nitrogen_dioxide": "no2",
    "sulphur_dioxide": "so2",
    "ozone": "o3",
    "carbon_monoxide": "co_mg_m3"
}

WEATHER_COLUMNS = {
    "temperature_2m": "temperature_c",
    "relative_humidity_2m": "humidity_pct"
}


def fetch_data(url, columns, start, end):
    response = requests.get(
        url,
        params={
            "latitude": LATITUDE,
            "longitude": LONGITUDE,
            "start_date": start,
            "end_date": end,
            "hourly": ",".join(columns),
            "timezone": "UTC"
        },
        timeout=60
    )

    response.raise_for_status()

    df = pd.DataFrame(response.json()["hourly"])
    df = df.rename(columns={
        "time": "timestamp_utc",
        **columns
    })

    df["timestamp_utc"] = pd.to_datetime(
        df["timestamp_utc"], utc=True
    )

    return df


def ingest(start, end):

    aq = fetch_data(
        AQ_URL, AQ_COLUMNS, start, end
    )

    weather = fetch_data(
        WEATHER_URL, WEATHER_COLUMNS, start, end
    )

    # Join air quality and weather by UTC timestamp
    df = aq.merge(
        weather,
        on="timestamp_utc",
        how="inner",
        validate="one_to_one"
    )

    # Convert CO from micrograms to milligrams
    df["co_mg_m3"] = df["co_mg_m3"] / 1000

    df = df.dropna().drop_duplicates(
        subset=["timestamp_utc"]
    )

    df["year"] = df["timestamp_utc"].dt.year
    df["month"] = df["timestamp_utc"].dt.month

    total_added = 0

    for (year, month), group in df.groupby(
        ["year", "month"]
    ):

        partition = (
            DATA_DIR
            / f"year={year}"
            / f"month={month}"
        )

        partition.mkdir(
            parents=True,
            exist_ok=True
        )

        group = group.drop(
            columns=["year", "month"]
        )

        existing_files = list(
            partition.glob("*.parquet")
        )

        if existing_files:
            existing = pd.concat(
                [
                    pd.read_parquet(file)
                    for file in existing_files
                ],
                ignore_index=True
            )

            group = group[
                ~group["timestamp_utc"].isin(
                    existing["timestamp_utc"]
                )
            ]

        if group.empty:
            print(
                f"{year}/{month}: No new records"
            )
            continue

        import uuid

        file_path = partition / (
            f"part-{uuid.uuid4().hex}.parquet"
        )

        temp_path = file_path.with_suffix(".tmp")

        group.to_parquet(
            temp_path,
            engine="pyarrow",
            compression="snappy",
            index=False
        )

        os.replace(temp_path, file_path)

        total_added += len(group)

        print(
            f"{year}/{month}: "
            f"{len(group)} new records added"
        )

    print("\nIngestion completed")
    print("Total new records:", total_added)
    print("Storage format: Parquet")
    print("Compression: Snappy")


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)

    args = parser.parse_args()

    start = date.fromisoformat(args.start)
    end = date.fromisoformat(args.end)

    if start > end:
        raise ValueError("Invalid date range")

    # Process manageable monthly-sized requests
    current = start

    while current <= end:
        chunk_end = min(
            current + timedelta(days=29),
            end
        )

        ingest(
            current.isoformat(),
            chunk_end.isoformat()
        )

        current = chunk_end + timedelta(days=1)
