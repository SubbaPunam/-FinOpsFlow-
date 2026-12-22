# Installation and Setup Guide

## Requirements

Python 3.11 or newer (developed on 3.12), about 2 GB free disk for the 5M-row benchmark, 4 GB RAM recommended for 5M rows.

## Install

```bash
git clone <your repository URL> finopsflow && cd finopsflow   # or unzip the delivered archive
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
pip install -e .            # optional: installs the finopsflow package
export PYTHONPATH=src       # needed if you skip "pip install -e ."
```

## Run the pipeline end to end

```bash
python -m finopsflow generate --rows 50000 --out data/raw            # synthetic AWS + Azure files + manifest.json
python -m finopsflow ingest   --input data/raw --parquet data/parquet/billing --replace
python -m finopsflow load     --db data/finopsflow.duckdb --parquet data/parquet/billing
python -m finopsflow query                                           # list queries
python -m finopsflow query cost_by_provider --db data/finopsflow.duckdb
python -m finopsflow query resource_cost --db data/finopsflow.duckdb --limit 10
```

Exit codes: `ingest` returns 1 if any file failed or reconciliation did not match; 2 if no input was found.

## Run the tests

```bash
python -m pytest -q          # 34 tests, a few seconds
```

## Run the benchmarks

```bash
python benchmarks/run_benchmark.py --rows 100000  --stage all
for s in generate ingest database; do python benchmarks/run_benchmark.py --rows 1000000 --stage $s; done
for s in generate ingest database; do python benchmarks/run_benchmark.py --rows 5000000 --stage $s; done
python scripts/make_benchmark_report.py       # regenerates docs/07_testing_benchmark_report.md
```

Benchmark data is written under `/tmp/finopsflow_bench` (override with `--work`). Results land in `benchmarks/results/bench_<rows>.json`. Run each stage as its own process to get per-stage peak memory.

## Build the PDF reports

```bash
python scripts/build_pdfs.py     # needs pandoc, wkhtmltopdf and the Mermaid CLI (mmdc)
```

## Using real data

Place CUR or Azure cost-detail exports under `data/raw/` (any sub-folders). If a header is not recognised, add its normalised alias (lower-case, punctuation removed) to `config/mappings.yaml`; no code change is needed. Do not commit real billing files: `data/` is git-ignored.

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `cannot detect provider from headers` | Add aliases to `config/mappings.yaml` |
| Many `invalid_timestamp` rejects | Format not in `TS_FORMATS` (`transformation/normalize.py`) |
| Doubled totals after re-ingesting | Old Parquet still present; use `ingest --replace` |
| DuckDB out of memory on load | Lower `memory_limit` pressure by closing other processes; the sort spills to `<db dir>/.duckdb_tmp` |
