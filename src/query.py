"""
Query layer.

DuckDB can query a Hive-partitioned Parquet lake directly with SQL,
no server needed -- a lightweight local stand-in for what Athena/Trino
does against S3 in production. Swapping to real Athena later just means
swapping the connection, the SQL and the partition layout stay the same.

Run standalone:
    python src/query.py
"""
from __future__ import annotations

from pathlib import Path

import duckdb

LAKE_DIR = Path(__file__).resolve().parent.parent / "data" / "lake"

EXAMPLE_QUERIES = {
    "monthly_temp_by_station": f"""
        SELECT station, year, month, avg_temp_c, total_precip_mm
        FROM read_parquet('{LAKE_DIR}/monthly_aggregates/**/*.parquet', hive_partitioning=1)
        ORDER BY station, year, month
    """,
    "warmest_station_per_month": f"""
        SELECT year, month, station, avg_temp_c
        FROM (
            SELECT *, RANK() OVER (PARTITION BY year, month ORDER BY avg_temp_c DESC) AS rnk
            FROM read_parquet('{LAKE_DIR}/monthly_aggregates/**/*.parquet', hive_partitioning=1)
        )
        WHERE rnk = 1
        ORDER BY year, month
    """,
    "wettest_months": f"""
        SELECT station, year, month, total_precip_mm
        FROM read_parquet('{LAKE_DIR}/monthly_aggregates/**/*.parquet', hive_partitioning=1)
        ORDER BY total_precip_mm DESC
        LIMIT 10
    """,
}


def run_query(name: str) -> None:
    sql = EXAMPLE_QUERIES[name]
    con = duckdb.connect()
    print(f"\n--- {name} ---")
    print(con.execute(sql).df().to_string(index=False))


if __name__ == "__main__":
    for name in EXAMPLE_QUERIES:
        run_query(name)
