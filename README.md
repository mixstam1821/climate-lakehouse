# climate-lakehouse

An orchestrated pipeline that ingests climate data (ERA5-style), validates it
with an automated quality gate, transforms it with PySpark, and lands it in a
partitioned Parquet lake — queryable directly with SQL. Same production
pattern as AWS Glue → S3 → Athena, built and runnable locally with open-source
tools.

This is the third piece of a small connected portfolio:

- [`data-quality-checker`](https://github.com/mixstam1821/data-quality-checker) — profiles and validates datasets before they enter a pipeline
- [`etl-pipeline`](https://github.com/mixstam1821/etl-pipeline) — clean Extract → Transform → Load with PySpark + SQL
- **`climate-lakehouse`** (this repo) — adds orchestration (Airflow), a modern lakehouse layout, a SQL query layer, and applies the whole stack to real climate/satellite-style data instead of generic tabular data

## Architecture

```
ERA5 / EUMETSAT source
        │
        ▼
     Airflow  (daily schedule, retries)
        │
        ▼
  Quality gate  (nulls, duplicates, schema, range checks — fails the DAG on bad data)
        │
        ▼
  PySpark transform  (clean, enrich, aggregate)
        │
        ▼
  Parquet lake, partitioned by year/month  (MinIO/S3-compatible)
        │
        ▼
  DuckDB / Trino  (SQL query layer, stands in for Athena)
```

The quality gate is a hard dependency, not a side check: if it fails, the
Airflow task fails and the transform step never runs on bad data.

## Quickstart (no Airflow, no credentials — runs in under a minute)

```bash
pip install -r requirements.txt
python run_pipeline.py --skip-quality-gate
```

This generates a synthetic but realistic daily climate dataset (temperature,
precipitation, wind speed) for seven European stations, runs it through the
quality gate, transforms it with PySpark into a partitioned Parquet lake, and
runs three example SQL queries against it with DuckDB.

Drop `--skip-quality-gate` to see the gate actually fail — the synthetic
generator intentionally injects a null cluster, one physically impossible
outlier, and a duplicate row, so the gate has something real to catch. That's
deliberate: it's the same kind of thing you'll hit in a real ERA5 pull
(missing grid cells, sensor glitches, retry duplicates).

## Running with real orchestration (Airflow)

```bash
docker compose up
```

Then open `localhost:8080` (default Airflow standalone credentials are
printed in the container logs on first boot) and trigger the
`climate_lakehouse_pipeline` DAG. It runs the exact same four stages
(`ingest → quality_gate → transform_load → query_examples`) as
`run_pipeline.py`, but scheduled, retried, and observable in the Airflow UI.

## Querying the lake directly

```python
import duckdb
duckdb.sql("""
    SELECT station, year, month, avg_temp_c, total_precip_mm
    FROM read_parquet('data/lake/monthly_aggregates/**/*.parquet', hive_partitioning=1)
    ORDER BY avg_temp_c DESC
    LIMIT 10
""").show()
```

`src/query.py` has three ready-made examples (monthly averages, warmest
station per month, wettest months). Because the lake is Hive-partitioned
Parquet, the exact same SQL works unmodified against Athena or Trino once
this moves to real S3 — only the connection changes.

## Swapping in real data

`src/ingest.py` ships with a synthetic generator so the whole pipeline runs
with zero setup. To pull real ERA5 reanalysis data instead:

1. Get a free CDS API key: https://cds.climate.copernicus.eu/api-how-to
2. Save it to `~/.cdsapirc`
3. `pip install cdsapi`
4. Implement the `retrieve()` call in `ingest.fetch_from_cds` (stubbed with
   the exact spot to fill in) and point the Airflow DAG's `_ingest_task` at
   it instead of `ingest.run`

Everything downstream (quality gate, transform, lake schema, queries) is
unchanged, because both ingestion paths produce the same column schema.

## Project layout

```
climate-lakehouse/
├── dags/
│   └── climate_pipeline_dag.py   # Airflow DAG: ingest → quality_gate → transform → query
├── src/
│   ├── ingest.py                 # synthetic generator + CDS API stub
│   ├── quality_gate.py           # profiling + validation, JSON report output
│   ├── transform.py              # PySpark clean/enrich/aggregate, partitioned Parquet write
│   └── query.py                  # DuckDB SQL examples against the lake
├── tests/
│   └── test_quality_gate.py      # pytest unit tests for the quality logic
├── data/                         # raw CSVs, quality reports, Parquet lake (gitignored contents)
├── run_pipeline.py               # sequential runner, no Airflow needed
├── docker-compose.yml            # Airflow standalone, for the orchestrated version
├── requirements.txt
└── .github/workflows/ci.yml      # runs tests + full pipeline on every push
```

## Why this design

- **Quality gate is a real gate, not a report.** `strict=True` raises
  `QualityGateError` and fails the Airflow task — bad data physically cannot
  reach the transform step. Toggle it off only for local exploration.
- **Same schema, two ingestion paths.** Swapping synthetic data for real CDS
  pulls is a one-line change because both paths are contracted to the same
  column schema — nothing downstream needs to know which one ran.
- **Hive partitioning from day one.** `year=YYYY/month=M/` partitioning
  means the lake is already laid out the way Athena/Glue/Trino expect, so
  moving from local Parquet to real S3 is a path change, not a redesign.
- **Runs two ways on purpose.** `run_pipeline.py` for fast local iteration
  and CI, `docker compose up` for the orchestrated, scheduled, retry-aware
  version — same underlying stage functions, no duplicated logic.

## Tests

```bash
pytest tests/ -v
```

Covers the quality gate's schema, null-fraction, range, and duplicate checks
against both clean and deliberately broken synthetic data.
