"""
Quality gate stage.

Profiles the raw CSV for nulls, duplicates, schema mismatches, and
out-of-range values, and writes a structured JSON report -- the same shape
of output as your data-quality-checker project. If any check fails the
configured threshold, this raises QualityGateError so the Airflow task
fails loudly instead of letting bad data flow downstream.
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

REPORT_DIR = Path(__file__).resolve().parent.parent / "data" / "quality_reports"

EXPECTED_SCHEMA = {
    "date": "object",
    "station": "object",
    "lat": "float64",
    "lon": "float64",
    "temp_2m_c": "float64",
    "precip_mm": "float64",
    "wind_speed_ms": "float64",
}

# Physically plausible ranges for this dataset (European stations).
VALUE_RANGES = {
    "temp_2m_c": (-30, 45),
    "precip_mm": (0, 300),
    "wind_speed_ms": (0, 50),
}

# Fail the pipeline if more than this fraction of rows are null in any column.
NULL_FRACTION_THRESHOLD = 0.05


class QualityGateError(Exception):
    pass


def profile(df: pd.DataFrame) -> dict:
    report: dict = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "row_count": int(len(df)),
        "column_count": int(len(df.columns)),
        "schema_check": {},
        "null_check": {},
        "duplicate_check": {},
        "range_check": {},
        "passed": True,
        "failures": [],
    }

    # --- schema ---
    actual = {c: str(df[c].dtype) for c in df.columns}
    missing_cols = [c for c in EXPECTED_SCHEMA if c not in df.columns]
    type_mismatches = {
        c: {"expected": EXPECTED_SCHEMA[c], "actual": actual[c]}
        for c in EXPECTED_SCHEMA
        if c in actual and actual[c] != EXPECTED_SCHEMA[c]
    }
    report["schema_check"] = {
        "expected_columns": list(EXPECTED_SCHEMA.keys()),
        "actual_columns": list(df.columns),
        "missing_columns": missing_cols,
        "type_mismatches": type_mismatches,
    }
    if missing_cols:
        report["passed"] = False
        report["failures"].append(f"missing columns: {missing_cols}")

    # --- nulls ---
    for col in df.columns:
        null_count = int(df[col].isna().sum())
        null_frac = null_count / len(df) if len(df) else 0
        report["null_check"][col] = {"null_count": null_count, "null_fraction": round(null_frac, 4)}
        if null_frac > NULL_FRACTION_THRESHOLD:
            report["passed"] = False
            report["failures"].append(f"{col}: null fraction {null_frac:.2%} exceeds {NULL_FRACTION_THRESHOLD:.0%}")

    # --- duplicates ---
    dup_count = int(df.duplicated().sum())
    report["duplicate_check"] = {"exact_duplicate_rows": dup_count}
    if dup_count > 0:
        report["failures"].append(f"{dup_count} exact duplicate row(s) found (will be dropped downstream)")
        # duplicates are recoverable (dropped in transform), so don't fail the gate

    # --- value ranges ---
    for col, (lo, hi) in VALUE_RANGES.items():
        if col not in df.columns:
            continue
        out_of_range = df[(df[col].notna()) & ((df[col] < lo) | (df[col] > hi))]
        report["range_check"][col] = {
            "expected_range": [lo, hi],
            "out_of_range_count": int(len(out_of_range)),
        }
        if len(out_of_range) > 0:
            report["passed"] = False
            report["failures"].append(
                f"{col}: {len(out_of_range)} value(s) outside plausible range [{lo}, {hi}]"
            )

    return report


def run(raw_path: Path, strict: bool = True) -> dict:
    df = pd.read_csv(raw_path)
    report = profile(df)

    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    report_path = REPORT_DIR / f"{raw_path.stem}_quality_report.json"
    report_path.write_text(json.dumps(report, indent=2))
    print(f"[quality_gate] report written to {report_path}")
    print(f"[quality_gate] passed={report['passed']}  failures={report['failures']}")

    if strict and not report["passed"]:
        raise QualityGateError(f"Quality gate failed: {report['failures']}")

    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run data quality checks on raw climate data")
    parser.add_argument("--input", default="data/raw/climate_raw.csv")
    parser.add_argument("--no-strict", action="store_true", help="Don't raise on failure, just report")
    args = parser.parse_args()
    run(Path(args.input), strict=not args.no_strict)
