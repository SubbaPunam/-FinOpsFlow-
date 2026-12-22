"""Schema normalisation: alias columns, timestamp formats, decimals, categories."""
from datetime import date, datetime
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq

from conftest import make_cfg
from finopsflow.config import load_mappings
from finopsflow.pipeline import run_pipeline
from finopsflow.schema import CANONICAL_SCHEMA
from finopsflow.transformation.normalize import normalize_batch, parse_decimal, parse_timestamps


def _norm(rows: dict, provider: str):
    raw = pa.table({k: pa.array(v, pa.string()) for k, v in rows.items()})
    return normalize_batch(raw, provider, load_mappings(), source_file="t.csv", source_format="csv", row_offset=0, run_id="r1")


def test_timestamp_formats_normalise_to_same_instant():
    arr = pa.array(["2024-03-05T10:00:00Z", "2024-03-05T10:00:00.000000Z", "2024-03-05 10:00:00",
                    "2024-03-05T10:00:00.0000000Z", "2024-03-05T10:00:00+00:00", "03/05/2024 10:00:00"])
    assert set(parse_timestamps(arr).to_pylist()) == {datetime(2024, 3, 5, 10)}
    assert parse_timestamps(pa.array(["03/05/2024", "2024-03-05"])).to_pylist() == [datetime(2024, 3, 5)] * 2


def test_unparseable_timestamps_become_null():
    assert parse_timestamps(pa.array(["not-a-date", "2024-13-45", "", None])).null_count == 4


def test_decimal_parsing_is_exact():
    out, bad = parse_decimal(pa.array(["0.1", "0.2", "-3.5", "1,234.50", "1e-06", "0.12345678905", "abc", None]))
    v = out.to_pylist()
    assert v[0] + v[1] == Decimal("0.3")  # would be 0.30000000000000004 as float
    assert v[2] == Decimal("-3.5") and v[3] == Decimal("1234.5") and v[4] == Decimal("0.000001")
    assert v[5] == Decimal("0.1234567890")  # half-even rounding to 10 places
    assert v[6] is None and v[7] is None and bad == 1


def test_aws_cur_slash_and_underscore_headers_equivalent():
    base = {"usageaccountid": ["111"]}
    slash = _norm({"lineitemusageaccountid": ["111"], "lineitemproductcode": ["AmazonEC2"], "lineitemusagestartdate": ["2024-01-02T03:00:00Z"],
                   "lineitemunblendedcost": ["1.5"], "lineitemcurrencycode": ["usd"]}, "aws")
    assert slash.reject_reason[0].as_py() is None
    row = slash.table.to_pylist()[0]
    assert row["billed_cost"] == Decimal("1.5") and row["billing_currency"] == "USD"
    assert row["service_category"] == "Compute" and row["charge_date"] == date(2024, 1, 2)
    assert row["billing_period_start"] == date(2024, 1, 1)  # derived when the column is absent


def test_azure_alias_variants():
    for cost_col, cur_col, sub_col in [("costinbillingcurrency", "billingcurrencycode", "subscriptionid"),
                                       ("pretaxcost", "currency", "subscriptionguid")]:
        n = _norm({sub_col: ["s-1"], "metercategory": ["Storage"], "date": ["03/05/2024"], cost_col: ["2.25"], cur_col: ["EUR"]}, "azure")
        r = n.table.to_pylist()[0]
        assert n.reject_reason[0].as_py() is None
        assert (r["sub_account_id"], r["billed_cost"], r["billing_currency"], r["service_category"]) == ("s-1", Decimal("2.25"), "EUR", "Storage")


def test_missing_values_and_reject_priority():
    n = _norm({"lineitemusageaccountid": [None, "1", "1", "1", "1"], "lineitemproductcode": ["x", "x", "x", "x", "x"],
               "lineitemusagestartdate": ["2024-01-01", "bad", "2024-01-01", "2024-01-01", "2024-01-01"],
               "lineitemunblendedcost": ["1", "1", None, "2", "2"], "lineitemcurrencycode": ["USD", "USD", "USD", "US", "USD"]}, "aws")
    assert n.reject_reason.to_pylist() == ["missing_account", "invalid_timestamp", "invalid_cost", "invalid_currency", None]


def test_unknown_service_gets_other_category():
    n = _norm({"lineitemusageaccountid": ["1"], "lineitemproductcode": ["BrandNewService"], "lineitemusagestartdate": ["2024-01-01"],
               "lineitemunblendedcost": ["1"], "lineitemcurrencycode": ["USD"], "lineitemlineitemtype": ["SomethingNew"]}, "aws")
    r = n.table.to_pylist()[0]
    assert r["service_category"] == "Other" and r["charge_category"] == "other"


def test_parquet_output_schema_and_traceability(processed):
    cfg, report, _ = processed
    files = sorted(cfg.parquet_dir.rglob("*.parquet"))
    assert files
    for f in files:
        assert pq.read_schema(f).remove_metadata().equals(CANONICAL_SCHEMA.remove_metadata())
    t = pq.read_table(cfg.parquet_dir)
    assert t.schema.field("billed_cost").type == pa.decimal128(28, 10)
    assert set(t.column("source_format").unique().to_pylist()) == {"csv", "json", "parquet"}
    assert t.column("source_file").null_count == 0 and t.column("run_id").unique().to_pylist() == [report.run_id]
    assert t.column("source_row").to_pandas().min() >= 1
    assert t.num_rows == report.rows_written
