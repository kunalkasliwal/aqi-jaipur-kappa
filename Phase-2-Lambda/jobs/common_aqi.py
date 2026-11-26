"""
Shared schema, validation, and Indian National AQI (CPCB) computation logic.

Used by:
- producer/producer.py (validation & normalization)
- jobs/stream_job.py (Spark Speed Layer)
- jobs/batch_job.py (Spark Batch Layer)
- local_runner/app.py (Localhost Lambda Engine)

Keeping AQI calculation and breakpoints in one shared module guarantees semantic
consistency between the Lambda Batch Layer and Speed Layer.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any, Dict, Optional, Tuple

SCHEMA_VERSION = 1

# Jaipur monitoring stations (real CPCB/RSPCB locations + virtual zone sensors)
JAIPUR_STATIONS = [
    {
        "station_id": "JPR-ADARSH-01",
        "station_name": "Adarsh Nagar",
        "zone": "East Jaipur",
        "lat": 26.8986,
        "lon": 75.8318,
        "baseline_factor": 1.08,
    },
    {
        "station_id": "JPR-SHASTRI-02",
        "station_name": "Shastri Nagar",
        "zone": "North Jaipur",
        "lat": 26.9502,
        "lon": 75.7995,
        "baseline_factor": 1.02,
    },
    {
        "station_id": "JPR-POLICE-03",
        "station_name": "Police Commissionerate (MI Road)",
        "zone": "Central Jaipur",
        "lat": 26.9157,
        "lon": 75.8056,
        "baseline_factor": 1.15,
    },
    {
        "station_id": "JPR-SITAPURA-04",
        "station_name": "Sitapura Industrial Area",
        "zone": "South Industrial",
        "lat": 26.7834,
        "lon": 75.8477,
        "baseline_factor": 1.24,
    },
    {
        "station_id": "JPR-MURALIPURA-05",
        "station_name": "Muralipura",
        "zone": "North-West Jaipur",
        "lat": 26.9708,
        "lon": 75.7746,
        "baseline_factor": 1.05,
    },
    {
        "station_id": "JPR-MANSAROVAR-06",
        "station_name": "Mansarovar",
        "zone": "South-West Jaipur",
        "lat": 26.8535,
        "lon": 75.7623,
        "baseline_factor": 0.96,
    },
    {
        "station_id": "JPR-VAISHALI-07",
        "station_name": "Vaishali Nagar",
        "zone": "West Jaipur",
        "lat": 26.9114,
        "lon": 75.7442,
        "baseline_factor": 0.93,
    },
    {
        "station_id": "JPR-JLN-08",
        "station_name": "JLN Marg / Malviya Nagar",
        "zone": "South-East Jaipur",
        "lat": 26.8688,
        "lon": 75.8165,
        "baseline_factor": 0.98,
    },
]

STATION_BY_ID = {s["station_id"]: s for s in JAIPUR_STATIONS}

# CPCB Indian National AQI breakpoints: (C_low, C_high, I_low, I_high)
# Units: PM2.5, PM10, NO2, SO2, O3 in ug/m3; CO in mg/m3.
CPCB_BREAKPOINTS = {
    "pm25": [
        (0.0, 30.0, 0, 50),
        (30.0, 60.0, 51, 100),
        (60.0, 90.0, 101, 200),
        (90.0, 120.0, 201, 300),
        (120.0, 250.0, 301, 400),
        (250.0, 500.0, 401, 500),
    ],
    "pm10": [
        (0.0, 50.0, 0, 50),
        (50.0, 100.0, 51, 100),
        (100.0, 250.0, 101, 200),
        (250.0, 350.0, 201, 300),
        (350.0, 430.0, 301, 400),
        (430.0, 600.0, 401, 500),
    ],
    "no2": [
        (0.0, 40.0, 0, 50),
        (40.0, 80.0, 51, 100),
        (80.0, 180.0, 101, 200),
        (180.0, 280.0, 201, 300),
        (280.0, 400.0, 301, 400),
        (400.0, 600.0, 401, 500),
    ],
    "so2": [
        (0.0, 40.0, 0, 50),
        (40.0, 80.0, 51, 100),
        (80.0, 380.0, 101, 200),
        (380.0, 800.0, 201, 300),
        (800.0, 1600.0, 301, 400),
        (1600.0, 2400.0, 401, 500),
    ],
    "o3": [
        (0.0, 50.0, 0, 50),
        (50.0, 100.0, 51, 100),
        (100.0, 168.0, 101, 200),
        (168.0, 208.0, 201, 300),
        (208.0, 748.0, 301, 400),
        (748.0, 1000.0, 401, 500),
    ],
    "co": [
        (0.0, 1.0, 0, 50),
        (1.0, 2.0, 51, 100),
        (2.0, 10.0, 101, 200),
        (10.0, 17.0, 201, 300),
        (17.0, 34.0, 301, 400),
        (34.0, 50.0, 401, 500),
    ],
}

POLLUTANT_FIELDS = ("pm25", "pm10", "no2", "so2", "o3", "co")


def compute_sub_index(pollutant: str, concentration: Optional[float]) -> Optional[float]:
    """Calculate CPCB linear sub-index for a single pollutant concentration."""
    if concentration is None:
        return None
    try:
        c = float(concentration)
    except (TypeError, ValueError):
        return None
    if c < 0:
        return None
    bands = CPCB_BREAKPOINTS.get(pollutant)
    if not bands:
        return None
    for c_low, c_high, i_low, i_high in bands:
        if c <= c_high:
            return i_low + ((i_high - i_low) / (c_high - c_low)) * (c - c_low)
    return 500.0


def aqi_category(aqi: Optional[float]) -> str:
    """Map numeric Indian AQI to official CPCB health category."""
    if aqi is None:
        return "Unknown"
    if aqi <= 50:
        return "Good"
    if aqi <= 100:
        return "Satisfactory"
    if aqi <= 200:
        return "Moderate"
    if aqi <= 300:
        return "Poor"
    if aqi <= 400:
        return "Very Poor"
    return "Severe"


def compute_indicative_aqi(
    pm25: Optional[float],
    pm10: Optional[float],
    no2: Optional[float] = None,
    so2: Optional[float] = None,
    o3: Optional[float] = None,
    co: Optional[float] = None,
) -> Tuple[int, str, str]:
    """
    Compute indicative Indian National AQI (max sub-index across available pollutants).
    Returns (aqi_int, dominant_pollutant, category).
    """
    values = {
        "pm25": pm25,
        "pm10": pm10,
        "no2": no2,
        "so2": so2,
        "o3": o3,
        "co": co,
    }
    sub_indices: Dict[str, float] = {}
    for k, v in values.items():
        si = compute_sub_index(k, v)
        if si is not None:
            sub_indices[k] = si
    if not sub_indices:
        return 0, "none", "Unknown"
    dominant = max(sub_indices, key=lambda k: sub_indices[k])
    aqi_val = int(round(min(500.0, max(0.0, sub_indices[dominant]))))
    return aqi_val, dominant, aqi_category(aqi_val)


def deterministic_event_id(
    source_type: str,
    station_id: str,
    event_time_iso: str,
    measures: Dict[str, Optional[float]],
) -> str:
    """Generate a deterministic SHA-256 event ID for idempotent deduplication."""
    payload = {
        "source_type": source_type,
        "station_id": station_id,
        "event_time": event_time_iso,
        "pm25": None if measures.get("pm25") is None else round(float(measures["pm25"]), 3),
        "pm10": None if measures.get("pm10") is None else round(float(measures["pm10"]), 3),
        "no2": None if measures.get("no2") is None else round(float(measures["no2"]), 3),
        "so2": None if measures.get("so2") is None else round(float(measures["so2"]), 3),
        "o3": None if measures.get("o3") is None else round(float(measures["o3"]), 3),
        "co": None if measures.get("co") is None else round(float(measures["co"]), 4),
    }
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


def validate_event(event: Dict[str, Any]) -> Tuple[bool, str]:
    """
    Validate an event against Schema v1 contract.
    Rejects negative pollutant readings or events with no pollutant values at all.
    """
    for required in ("event_id", "event_time", "ingest_time", "station_id", "source_type"):
        if not event.get(required):
            return False, f"missing_{required}"
    has_any_pollutant = False
    for f in POLLUTANT_FIELDS:
        val = event.get(f)
        if val is not None:
            try:
                num = float(val)
            except (TypeError, ValueError):
                return False, f"invalid_{f}"
            if num < 0:
                return False, f"negative_{f}"
            has_any_pollutant = True
    if not has_any_pollutant:
        return False, "no_pollutants"
    return True, "ok"
