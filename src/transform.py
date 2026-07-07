"""
Transform + load stage (PySpark).

Reads the raw CSV, cleans it (drops exact duplicates, drops the rows that
failed the quality gate's range check), computes station-level monthly
aggregates, and writes the result as Parquet partitioned by year/month --
the same layout pattern you'd use for an AWS Glue -> S3 -> Athena table.

Run standalone:
    python src/transform.py --input data/raw/climate_raw.csv --lake-dir data/lake
"""
from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

VALUE_RANGES = {
    "temp_2m_c": (-30, 45),
    "precip_mm": (0, 300),
    "wind_speed_ms": (0, 50),
}


def get_spark(app_name: str = "climate-lakehouse") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", "4")  # small local dataset, keep it light
        .config("spark.driver.memory", "1g")
        .getOrCreate()
    )


def clean(df):
    """Drop exact duplicates and rows outside physically plausible ranges.
    Mirrors the checks in quality_gate.py -- the gate decides whether the
    *batch* is healthy enough to proceed; this step decides what happens
    to the individual *rows* that tripped a check.
    """
    df = df.dropDuplicates()
    for col, (lo, hi) in VALUE_RANGES.items():
        df = df.filter(F.col(col).isNull() | ((F.col(col) >= lo) & (F.col(col) <= hi)))
    return df


def enrich(df):
    """Add calculated columns: year/month for partitioning, and a simple
    heat-index-style 'feels_like' column as an example of business logic
    layered on top of raw measurements.
    """
    df = df.withColumn("date", F.to_date("date"))
    df = df.withColumn("year", F.year("date")).withColumn("month", F.month("date"))
    df = df.withColumn(
        "feels_like_c",
        F.col("temp_2m_c") - (F.col("wind_speed_ms") * F.lit(0.3)).cast("double"),
    )
    return df


def monthly_aggregates(df):
    return (
        df.groupBy("station", "year", "month")
        .agg(
            F.round(F.avg("temp_2m_c"), 2).alias("avg_temp_c"),
            F.round(F.min("temp_2m_c"), 2).alias("min_temp_c"),
            F.round(F.max("temp_2m_c"), 2).alias("max_temp_c"),
            F.round(F.sum("precip_mm"), 2).alias("total_precip_mm"),
            F.round(F.avg("wind_speed_ms"), 2).alias("avg_wind_ms"),
            F.count("*").alias("obs_count"),
        )
        .orderBy("station", "year", "month")
    )


def run(input_path: str, lake_dir: str) -> None:
    spark = get_spark()
    try:
        raw = spark.read.option("header", True).option("inferSchema", True).csv(input_path)
        cleaned = clean(raw)
        enriched = enrich(cleaned)

        daily_path = str(Path(lake_dir) / "daily_observations")
        enriched.write.mode("overwrite").partitionBy("year", "month").parquet(daily_path)
        print(f"[transform] wrote daily observations -> {daily_path}")

        monthly = monthly_aggregates(enriched)
        monthly_path = str(Path(lake_dir) / "monthly_aggregates")
        monthly.write.mode("overwrite").partitionBy("year").parquet(monthly_path)
        print(f"[transform] wrote monthly aggregates -> {monthly_path}")

        print("[transform] sample of monthly aggregates:")
        monthly.show(10, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Transform raw climate CSV into a partitioned Parquet lake")
    parser.add_argument("--input", default="data/raw/climate_raw.csv")
    parser.add_argument("--lake-dir", default="data/lake")
    args = parser.parse_args()
    run(args.input, args.lake_dir)
