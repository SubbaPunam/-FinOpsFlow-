"""Benchmark one dataset size, one stage per process so peak RSS is per stage.

    python benchmarks/run_benchmark.py --rows 1000000 --stage generate
    python benchmarks/run_benchmark.py --rows 1000000 --stage ingest
    python benchmarks/run_benchmark.py --rows 1000000 --stage database
    python benchmarks/run_benchmark.py --rows 100000  --stage all      # runs the three in sequence (same process)

Results merge into benchmarks/results/bench_<rows>.json. Nothing is estimated: every number is measured.
"""
from __future__ import annotations

import argparse
import json
import logging
import platform
import resource
import shutil
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import duckdb  # noqa: E402
import psutil  # noqa: E402

from finopsflow.analytics.queries import list_queries, time_query  # noqa: E402
from finopsflow.config import PipelineConfig  # noqa: E402
from finopsflow.database import build_rollups, connect, init_schema, load_parquet  # noqa: E402
from finopsflow.datagen import generate_dataset  # noqa: E402
from finopsflow.pipeline import run_pipeline  # noqa: E402

RESULTS = ROOT / "benchmarks" / "results"


def peak_mb() -> float:
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)  # Linux: KiB


def dir_bytes(p: Path, pattern: str = "*") -> int:
    return sum(f.stat().st_size for f in p.rglob(pattern) if f.is_file())


def load(rows: int) -> dict:
    f = RESULTS / f"bench_{rows}.json"
    return json.loads(f.read_text()) if f.exists() else {"rows_requested": rows}


def save(rows: int, data: dict) -> None:
    RESULTS.mkdir(parents=True, exist_ok=True)
    (RESULTS / f"bench_{rows}.json").write_text(json.dumps(data, indent=2, default=str))


def stage_generate(rows: int, work: Path, res: dict) -> None:
    if work.exists():
        shutil.rmtree(work)
    t0 = time.perf_counter()
    m = generate_dataset(work / "raw", rows)
    res["generate"] = {
        "seconds": round(time.perf_counter() - t0, 2), "peak_rss_mb": peak_mb(),
        "source_data_rows": m["source_data_rows"], "raw_bytes": dir_bytes(work / "raw", "*.*") - (work / "raw" / "manifest.json").stat().st_size,
        "files": [{"name": Path(x["path"]).name, "format": x["format"], "rows": x["data_rows"], "bytes": x["bytes"]} for x in m["files"]],
        "injected": m["injected"],
    }
    res["_manifest"] = {k: m[k] for k in ("expected_valid_rows", "expected_total_by_currency", "source_data_rows", "injected")}


def stage_ingest(rows: int, work: Path, res: dict) -> None:
    pq_dir = work / "parquet"
    if pq_dir.exists():
        shutil.rmtree(pq_dir)
    cfg = PipelineConfig(parquet_dir=pq_dir / "billing", reject_dir=work / "rejects", report_dir=work / "reports")
    files = [p for p in (work / "raw").rglob("*") if p.suffix in {".csv", ".ndjson", ".parquet"}]
    t0 = time.perf_counter()
    rep = run_pipeline(files, cfg)
    dt = time.perf_counter() - t0
    man = res.get("_manifest", {})
    res["ingest"] = {
        "seconds": round(dt, 2), "peak_rss_mb": peak_mb(), "rows_read": rep.rows_read, "rows_written": rep.rows_written,
        "rows_per_second": round(rep.rows_read / dt), "duplicates": rep.duplicates, "rejected": rep.rejected,
        "malformed": rep.malformed, "reconciled": rep.reconciliation.ok, "failed_files": rep.failed_files,
        "parquet_bytes": dir_bytes(pq_dir, "*.parquet"),
        "matches_manifest": bool(man) and rep.rows_written == man["expected_valid_rows"] and all(
            str(rep.reconciliation.by_currency[c].written).rstrip("0").rstrip(".") == v.rstrip("0").rstrip(".")
            for c, v in man["expected_total_by_currency"].items()),
        "parquet_files": [{"name": Path(f.output).name, "rows": f.rows_written, "bytes": Path(f.output).stat().st_size} for f in rep.files if f.output],
    }
    res["ingest"]["compression_ratio_vs_raw"] = round(res["generate"]["raw_bytes"] / res["ingest"]["parquet_bytes"], 2) if "generate" in res else None


def stage_database(rows: int, work: Path, res: dict) -> None:
    db = work / "finopsflow.duckdb"
    for p in work.glob("finopsflow.duckdb*"):
        p.unlink()
    out: dict = {}
    glob = str(work / "parquet" / "billing" / "**" / "*.parquet")
    con = connect(db, memory_limit="2GB", temp_dir=work / "duck_tmp")
    t0 = time.perf_counter(); init_schema(con); out["init_seconds"] = round(time.perf_counter() - t0, 4)
    t0 = time.perf_counter(); n = load_parquet(con, glob); out["load_seconds"] = round(time.perf_counter() - t0, 2); out["fact_rows"] = n
    t0 = time.perf_counter(); r = build_rollups(con); out["rollup_seconds"] = round(time.perf_counter() - t0, 2); out["rollup_rows"] = r
    con.execute("CHECKPOINT")
    q = {}
    for name in list_queries():
        q[name] = time_query(con, name, repeats=3, limit=20)
    out["queries_on_duckdb_tables"] = q
    direct = {}
    cur = con.cursor()
    sqls = {
        "cost_by_provider": "SELECT provider, billing_currency, SUM(billed_cost) FROM read_parquet(?, hive_partitioning=false) GROUP BY ALL",
        "monthly_spend": "SELECT provider, billing_currency, date_trunc('month', charge_date) m, SUM(billed_cost) FROM read_parquet(?, hive_partitioning=false) GROUP BY ALL",
        "resource_cost_top20": "SELECT resource_id, SUM(billed_cost) c FROM read_parquet(?, hive_partitioning=false) WHERE resource_id IS NOT NULL GROUP BY 1 ORDER BY c DESC LIMIT 20",
    }
    for name, sql in sqls.items():
        runs = []
        for _ in range(3):
            t0 = time.perf_counter(); cur.execute(sql, [glob]).fetchall(); runs.append(time.perf_counter() - t0)
        direct[name] = {"first_s": runs[0], "median_s": sorted(runs)[1], "min_s": min(runs)}
    out["queries_directly_on_parquet"] = direct
    # same aggregates on the fact table (no rollup) for an apples-to-apples comparison
    fact = {}
    for name, sql in {
        "cost_by_provider": "SELECT provider, billing_currency, SUM(billed_cost) FROM billing_facts GROUP BY ALL",
        "monthly_spend": "SELECT provider, billing_currency, date_trunc('month', charge_date) m, SUM(billed_cost) FROM billing_facts GROUP BY ALL",
        "resource_cost_top20": "SELECT resource_id, SUM(billed_cost) c FROM billing_facts WHERE resource_id IS NOT NULL GROUP BY 1 ORDER BY c DESC LIMIT 20",
    }.items():
        runs = []
        for _ in range(3):
            t0 = time.perf_counter(); cur.execute(sql).fetchall(); runs.append(time.perf_counter() - t0)
        fact[name] = {"first_s": runs[0], "median_s": sorted(runs)[1], "min_s": min(runs)}
    out["queries_on_fact_table_no_rollup"] = fact
    cur.close(); con.close()
    out["db_bytes"] = sum(p.stat().st_size for p in work.glob("finopsflow.duckdb*"))
    out["peak_rss_mb"] = peak_mb()
    res["database"] = out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, required=True)
    ap.add_argument("--stage", choices=["generate", "ingest", "database", "all"], required=True)
    ap.add_argument("--work", default="/tmp/finopsflow_bench")
    a = ap.parse_args()
    logging.basicConfig(level=logging.WARNING)
    work = Path(a.work) / str(a.rows)
    res = load(a.rows)
    res["environment"] = {"python": platform.python_version(), "duckdb": duckdb.__version__, "cpu_count": psutil.cpu_count(),
                          "ram_gb": round(psutil.virtual_memory().total / 2**30, 1), "platform": platform.platform()}
    stages = {"generate": stage_generate, "ingest": stage_ingest, "database": stage_database}
    for s in (["generate", "ingest", "database"] if a.stage == "all" else [a.stage]):
        stages[s](a.rows, work, res)
        save(a.rows, res)
        print(f"[{a.rows}] {s}: " + json.dumps({k: v for k, v in res[s].items() if not isinstance(v, (dict, list))}))


if __name__ == "__main__":
    main()
