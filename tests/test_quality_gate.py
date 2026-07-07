import pandas as pd
import pytest

from src.quality_gate import profile, QualityGateError, EXPECTED_SCHEMA


def make_valid_df(n=10):
    return pd.DataFrame({
        "date": pd.date_range("2025-01-01", periods=n).astype(str),
        "station": ["Athens"] * n,
        "lat": [37.98] * n,
        "lon": [23.73] * n,
        "temp_2m_c": [15.0] * n,
        "precip_mm": [1.0] * n,
        "wind_speed_ms": [3.0] * n,
    })


def test_clean_data_passes():
    df = make_valid_df()
    report = profile(df)
    assert report["passed"] is True
    assert report["failures"] == []


def test_missing_column_fails():
    df = make_valid_df().drop(columns=["wind_speed_ms"])
    report = profile(df)
    assert report["passed"] is False
    assert "wind_speed_ms" in report["schema_check"]["missing_columns"]


def test_out_of_range_temperature_fails():
    df = make_valid_df()
    df.loc[0, "temp_2m_c"] = 999.0
    report = profile(df)
    assert report["passed"] is False
    assert report["range_check"]["temp_2m_c"]["out_of_range_count"] == 1


def test_high_null_fraction_fails():
    df = make_valid_df(n=100)
    df.loc[:10, "temp_2m_c"] = None  # 11% nulls, above 5% threshold
    report = profile(df)
    assert report["passed"] is False
    assert report["null_check"]["temp_2m_c"]["null_fraction"] > 0.05


def test_duplicates_flagged_but_not_fatal_alone():
    df = pd.concat([make_valid_df(), make_valid_df().iloc[[0]]], ignore_index=True)
    report = profile(df)
    assert report["duplicate_check"]["exact_duplicate_rows"] == 1
    # duplicates alone (with no other issues) should not fail the gate --
    # they're recoverable in the transform stage
    assert report["passed"] is True


def test_expected_schema_columns_match_generator():
    # guards against ingest.py and quality_gate.py schemas drifting apart
    df = make_valid_df()
    assert set(EXPECTED_SCHEMA.keys()) == set(df.columns)
