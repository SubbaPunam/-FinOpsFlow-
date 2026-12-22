"""Named analytical queries stored as .sql files under sql/analytics/."""
from __future__ import annotations

import re
import time
from pathlib import Path

import duckdb
import pyarrow as pa

from ..database.duck import SQL_DIR

ANALYTICS_DIR = SQL_DIR / "analytics"
DEFAULTS = {"limit": 20}


def list_queries() -> list[str]:
    return sorted(p.stem for p in ANALYTICS_DIR.glob("*.sql"))


def run_query(con: duckdb.DuckDBPyConnection, name: str, **params) -> pa.Table:
    path = ANALYTICS_DIR / f"{name}.sql"
    if not path.exists():
        raise KeyError(f"unknown query {name!r}; available: {', '.join(list_queries())}")
    sql = path.read_text()
    used = set(re.findall(r"\$(\w+)", sql))
    bound = {k: params.get(k, DEFAULTS.get(k)) for k in used}
    cur = con.cursor()  # own cursor: unaffected by unfetched results on the caller's connection
    try:
        return cur.sql(sql, params=bound or None).to_arrow_table()
    finally:
        cur.close()


def time_query(con: duckdb.DuckDBPyConnection, name: str, repeats: int = 3, **params) -> dict:
    """Wall-clock seconds for each repeat (first run is the cold one)."""
    runs = []
    rows = 0
    for _ in range(repeats):
        t0 = time.perf_counter()
        rows = run_query(con, name, **params).num_rows
        runs.append(time.perf_counter() - t0)
    return {"query": name, "result_rows": rows, "first_s": runs[0], "median_s": sorted(runs)[len(runs) // 2], "min_s": min(runs)}
