"""
Runs the full pipeline sequentially, without requiring Airflow to be
installed. This is the fastest way to try the project locally.

For the orchestrated version with scheduling, retries, and a UI, use the
Airflow DAG in dags/climate_pipeline_dag.py via docker compose instead
(see README.md).

Usage:
    python run_pipeline.py
    python run_pipeline.py --start 2025-01-01 --end 2025-12-31
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from src import ingest, quality_gate, transform, query  # noqa: E402


def main(start: str, end: str, skip_quality_gate: bool) -> None:
    print("=" * 60)
    print("STAGE 1/4: ingest")
    print("=" * 60)
    raw_path = ingest.run(start=start, end=end)

    print("\n" + "=" * 60)
    print("STAGE 2/4: quality gate")
    print("=" * 60)
    quality_gate.run(raw_path, strict=not skip_quality_gate)

    print("\n" + "=" * 60)
    print("STAGE 3/4: transform + load")
    print("=" * 60)
    transform.run(str(raw_path), lake_dir="data/lake")

    print("\n" + "=" * 60)
    print("STAGE 4/4: query examples")
    print("=" * 60)
    for name in query.EXAMPLE_QUERIES:
        query.run_query(name)

    print("\nPipeline complete. Explore data/lake/ with DuckDB or the query examples above.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the full climate-lakehouse pipeline sequentially")
    parser.add_argument("--start", default="2025-01-01")
    parser.add_argument("--end", default="2025-12-31")
    parser.add_argument(
        "--skip-quality-gate",
        action="store_true",
        help="Report quality issues without failing the pipeline (the synthetic data has a couple of intentional issues to demonstrate the gate)",
    )
    args = parser.parse_args()
    main(args.start, args.end, args.skip_quality_gate)
