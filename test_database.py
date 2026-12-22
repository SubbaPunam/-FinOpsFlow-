"""DuckDB initialisation, Parquet loading and SQL aggregations."""
from decimal import Decimal

import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from finopsflow.analytics import list_queries, run_query
from finopsflow.database import build_rollups, connect, init_schema, load_parquet, table_stats


@pytest.fixture(scope="module")
def con(processed):
    cfg, report, _ = processed
    c = connect(":memory:")
    init_schema(c)
    load_parquet(c, str(cfg.parquet_dir / "**" / "*.parquet"))
    build_rollups(c)
    yield c
    c.close()


def test_database_initialisation(con):
    tables = {r[0] for r in con.execute("SHOW TABLES").fetchall()}
    assert {"billing_facts", "daily_rollup"} <= tables
    cols = {r[0]: r[1] for r in con.execute("DESCRIBE billing_facts").fetchall()}
    assert cols["billed_cost"] == "DECIMAL(28,10)" and cols["row_hash"] == "UBIGINT"


def test_init_schema_is_idempotent(con):
    init_schema(con)  # resets
    assert con.execute("SELECT COUNT(*) FROM billing_facts").fetchone()[0] == 0


def test_load_matches_parquet(processed):
    cfg, report, _ = processed
    c = connect(":memory:")
    init_schema(c)
    assert load_parquet(c, str(cfg.parquet_dir / "**" / "*.parquet")) == report.rows_written
    build_rollups(c)
    assert table_stats(c)["billing_facts_rows"] == report.rows_written
    assert c.execute("SELECT SUM(line_items) FROM daily_rollup").fetchone()[0] == report.rows_written


def test_provider_totals_equal_pyarrow_sums(con, processed):
    cfg, _, _ = processed
    con.execute("DELETE FROM billing_facts"); load_parquet(con, str(cfg.parquet_dir / "**" / "*.parquet")); build_rollups(con)
    t = pq.read_table(cfg.parquet_dir)
    res = run_query(con, "cost_by_provider").to_pylist()
    for r in res:
        sub = t.filter(pc.and_(pc.equal(t["provider"], r["provider"]), pc.equal(t["billing_currency"], r["billing_currency"])))
        assert r["total_cost"] == pc.sum(sub["billed_cost"]).as_py()


def test_monthly_and_daily_sums_equal_total(con):
    total = {(r["provider"], r["billing_currency"]): r["total_cost"] for r in run_query(con, "cost_by_provider").to_pylist()}
    for q, col in (("monthly_spend", "monthly_cost"), ("daily_spend", "daily_cost")):
        sums = {}
        for r in run_query(con, q).to_pylist():
            k = (r["provider"], r["billing_currency"]); sums[k] = sums.get(k, Decimal(0)) + r[col]
        assert sums == total, q


def test_service_account_resource_queries(con):
    total = {(r["provider"], r["billing_currency"]): r["total_cost"] for r in run_query(con, "cost_by_provider").to_pylist()}
    for q, col in (("service_cost", "service_cost"), ("account_cost", "account_cost")):
        sums = {}
        for r in run_query(con, q).to_pylist():
            k = (r["provider"], r["billing_currency"]); sums[k] = sums.get(k, Decimal(0)) + r[col]
        assert sums == total, q
    top = run_query(con, "resource_cost", limit=5).to_pylist()
    assert len(top) == 5 and top[0]["resource_cost"] >= top[-1]["resource_cost"]


def test_rollup_agrees_with_fact_table(con):
    a = con.execute("SELECT SUM(billed_cost) FROM billing_facts").fetchone()[0]
    b = con.execute("SELECT SUM(billed_cost) FROM daily_rollup").fetchone()[0]
    assert a == b


def test_all_named_queries_run(con):
    for q in list_queries():
        assert run_query(con, q, limit=3).num_rows > 0, q


def test_unknown_query_raises(con):
    with pytest.raises(KeyError):
        run_query(con, "nope")
