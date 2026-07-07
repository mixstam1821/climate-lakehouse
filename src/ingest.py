"""
Ingestion stage.

Produces a raw daily climate dataset (temperature, precipitation) for a grid
of lat/lon points over a date range, and writes it as CSV to data/raw/.

Two modes:
  - synthetic (default): generates realistic-looking data with no external
    dependencies or credentials, so the whole pipeline runs out of the box.
  - cds: pulls real ERA5 reanalysis data from the Copernicus Climate Data
    Store. Requires a free CDS API key (~/.cdsapirc) and the `cdsapi` package.

Swapping synthetic -> real data is a one-line change in the Airflow DAG
(call fetch_from_cds instead of generate_synthetic), the rest of the
pipeline (quality check, transform, load) does not need to change because
both paths produce the same column schema.
"""
from __future__ import annotations

import argparse
import math
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import numpy as np

RAW_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"

# Small grid of European points, similar bounding box to what you'd request
# from CDS for a regional ERA5 pull.
GRID_POINTS = [
    ("Thessaloniki", 40.64, 22.94),
    ("Athens", 37.98, 23.73),
    ("Hamburg", 53.55, 9.99),
    ("Leipzig", 51.34, 12.37),
    ("Berlin", 52.52, 13.40),
    ("Vienna", 48.21, 16.37),
    ("Ioannina", 39.66, 20.85),
]

SCHEMA = [
    "date", "station", "lat", "lon",
    "temp_2m_c", "precip_mm", "wind_speed_ms",
]


def generate_synthetic(start: str, end: str, seed: int = 42) -> pd.DataFrame:
    """Generate a plausible daily climate dataset for GRID_POINTS.

    Temperature follows a seasonal sine curve per latitude plus noise.
    Precipitation is a right-skewed distribution with occasional zeros.
    A few intentional data-quality issues are injected (nulls, a duplicate
    row, one out-of-range outlier) so the quality-gate stage has something
    real to catch -- mirrors what you'll actually see in raw ERA5 pulls
    (missing grid cells, sensor glitches).
    """
    rng = np.random.default_rng(seed)
    dates = pd.date_range(start, end, freq="D")

    rows = []
    for name, lat, lon in GRID_POINTS:
        day_of_year = dates.dayofyear.values
        # colder / more seasonal swing further north
        seasonal_amplitude = 8 + (lat - 37) * 0.6
        base_temp = 15 - (lat - 40) * 0.4
        seasonal = seasonal_amplitude * np.sin(2 * math.pi * (day_of_year - 80) / 365)
        noise = rng.normal(0, 2.0, size=len(dates))
        temp = base_temp + seasonal + noise

        precip = np.clip(rng.exponential(2.0, size=len(dates)) - 1.2, 0, None)
        wind = np.clip(rng.normal(4.5, 1.8, size=len(dates)), 0, None)

        for d, t, p, w in zip(dates, temp, precip, wind):
            rows.append((d.date().isoformat(), name, lat, lon,
                         round(float(t), 2), round(float(p), 2), round(float(w), 2)))

    df = pd.DataFrame(rows, columns=SCHEMA)

    # --- inject realistic data-quality issues for the quality gate to catch ---
    n = len(df)
    null_idx = rng.choice(n, size=max(3, n // 200), replace=False)
    df.loc[null_idx, "temp_2m_c"] = np.nan

    # one physically impossible outlier
    outlier_idx = rng.choice(n)
    df.loc[outlier_idx, "temp_2m_c"] = 85.0

    # one duplicated row
    dup_idx = rng.choice(n)
    df = pd.concat([df, df.iloc[[dup_idx]]], ignore_index=True)

    return df


def fetch_from_cds(start: str, end: str, area: list[float]) -> pd.DataFrame:
    """Real ERA5 pull via the Copernicus CDS API. Requires `pip install cdsapi`
    and a configured ~/.cdsapirc. Left as a documented stub -- see README for
    the exact request body. Not called by default so the project runs without
    credentials.
    """
    raise NotImplementedError(
        "Configure ~/.cdsapirc with your CDS API key, then implement the "
        "cdsapi.Client().retrieve(...) call here. See README.md for the "
        "request template and https://cds.climate.copernicus.eu/api-how-to"
    )


def run(start: str = "2025-01-01", end: str = "2025-12-31", out_name: str = "climate_raw.csv") -> Path:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    df = generate_synthetic(start, end)
    out_path = RAW_DIR / out_name
    df.to_csv(out_path, index=False)
    print(f"[ingest] wrote {len(df)} rows to {out_path}")
    return out_path


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest climate data (synthetic by default)")
    parser.add_argument("--start", default="2025-01-01")
    parser.add_argument("--end", default="2025-12-31")
    parser.add_argument("--out", default="climate_raw.csv")
    args = parser.parse_args()
    run(args.start, args.end, args.out)
