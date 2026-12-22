# FinOpsFlow, Week 1: Billing Ingestion and OLAP Infrastructure

Streams large, messy AWS Cost and Usage Report and Azure cost-detail files (CSV, NDJSON, Parquet) into one **canonical, decimal-safe Parquet dataset**, then loads it into a local **DuckDB** database with ready-made analytical queries. Every row is traceable to its source file and row; every dollar is reconciled.

> **Status:** the supplied research report and existing repository were not available when this was built, so nothing here is derived from them. See `docs/01_research_analysis.md` section 7 for what remains to reconcile.

## Quick start

```bash
pip install -r requirements.txt && export PYTHONPATH=src
python -m finopsflow generate --rows 50000 --out data/raw
python -m finopsflow ingest   --input data/raw --parquet data/parquet/billing --replace
python -m finopsflow load     --db data/finopsflow.duckdb --parquet data/parquet/billing
python -m finopsflow query cost_by_provider --db data/finopsflow.duckdb
python -m pytest -q
```

## What it does

| Requirement | Where |
|---|---|
| Ingest CSV / JSON / Parquet, different schemas | `src/finopsflow/ingestion`, `config/mappings.yaml` |
| Missing values, duplicates, malformed rows, mixed timestamps | `transformation/normalize.py`, `validation/quality.py`, `pipeline.py` |
| Common AWS + Azure schema, decimal-safe | `schema.py` (DECIMAL(28,10)) |
| Batch / streaming, no full loads | Arrow incremental readers; memory flat from 1M to 5M rows |
| Traceability, logging, validation, reconciliation | `source_file/row`, run reports, rejects Parquet |
| DuckDB init, schema, Parquet integration | `sql/001_schema.sql`, `database/duck.py` |
| Provider, daily, monthly, service, account, resource analysis | `sql/analytics/*.sql` |
| Tests and benchmarks | `tests/` (34), `benchmarks/` |

## Layout

```
config/mappings.yaml    column aliases and category maps
src/finopsflow/         ingestion, transformation, validation, storage, database, analytics, datagen, pipeline, cli
sql/                    schema, rollups, analytics/*.sql
tests/                  pytest suite
benchmarks/             run_benchmark.py + results/*.json (measured)
docs/                   8 reports (Markdown + PDF in docs/pdf)
scripts/                benchmark report and PDF builders
data/                   sample raw files, generated Parquet, DuckDB file
```

## Headline measured results (1 vCPU, 4 GB; see docs/07)

See `docs/07_testing_benchmark_report.md` for the full tables. Ingestion reconciled exactly to the generator's expected totals at 100k, 1M and 5M rows, with peak memory staying under 1 GB for ingestion.

## Known limitations

Dedup is per run (use `--replace`), 64-bit hash collision risk (~1e-6 at 5M rows), synthetic data only, single-machine benchmarks, month-first date assumption, no currency conversion, FOCUS conformance not claimed. Details in `docs/03_technical_design.md` section 6.
