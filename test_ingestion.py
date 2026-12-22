"""AWS / Azure ingestion across CSV, JSON and Parquet, plus invalid, duplicate and malformed rows."""
from pathlib import Path

import pyarrow.parquet as pq

from conftest import make_cfg
from finopsflow.pipeline import run_pipeline


def _file(report, name):
    return next(f for f in report.files if f.path.endswith(name))


def test_every_file_ingested(processed):
    _, report, _ = processed
    assert report.failed_files == 0
    assert {f.provider for f in report.files} == {"aws", "azure"}
    assert {f.format for f in report.files} == {"csv", "json", "parquet"}


def test_aws_csv_ingestion(processed):
    _, report, _ = processed
    f = _file(report, "aws_cur_part-001.csv")
    assert f.provider == "aws" and f.rows_written > 9000 and f.batches > 1


def test_aws_parquet_ingestion(processed):
    _, report, _ = processed
    f = _file(report, "aws_cur_part-parquet.parquet")
    assert f.provider == "aws" and f.rows_written > 1500


def test_azure_csv_ingestion(processed):
    _, report, _ = processed
    f = _file(report, "azure_ea_part-001.csv")
    assert f.provider == "azure" and f.rows_written > 7000


def test_azure_json_ingestion(processed):
    _, report, _ = processed
    f = _file(report, "azure_legacy_part-001.ndjson")
    assert f.provider == "azure" and f.rows_written == 400 and f.malformed == 1


def test_row_accounting_matches_manifest(processed):
    """Exact: valid rows, duplicates, rejects and malformed lines equal what the generator injected."""
    _, report, m = processed
    inj = m["injected"]
    assert report.rows_written == m["expected_valid_rows"]
    assert report.duplicates == inj["duplicate"]
    assert report.rejected == inj["missing_cost"] + inj["bad_date"] + inj["missing_account"]
    assert report.malformed == inj["malformed_lines"]
    assert report.rows_read == m["source_data_rows"]


def test_duplicates_detected_across_batches(processed):
    _, report, _ = processed
    f = _file(report, "aws_cur_part-001.csv")
    assert f.batches > 1 and f.duplicates > 0


def test_invalid_records_quarantined_with_reasons(processed):
    cfg, report, m = processed
    inj = m["injected"]
    total = {}
    for f in report.files:
        for k, v in f.reject_reasons.items():
            total[k] = total.get(k, 0) + v
    assert total["invalid_cost"] == inj["missing_cost"]
    assert total["invalid_timestamp"] == inj["bad_date"]
    assert total["missing_account"] == inj["missing_account"]
    assert total["malformed_row"] == inj["malformed_lines"]
    rejects = [pq.read_table(p) for p in cfg.reject_dir.glob("*.parquet")]
    assert sum(t.num_rows for t in rejects) == report.rejected + report.malformed
    assert all(t.schema.names[:3] == ["run_id", "provider", "source_file"] for t in rejects)


def test_missing_resource_ids_are_kept(processed):
    cfg, _, m = processed
    tbl = pq.read_table(cfg.parquet_dir)
    nulls = tbl.column("resource_id").null_count
    assert nulls >= m["injected"]["missing_resource"]  # plus non-usage lines (tax, fee, credit)


def test_bad_file_does_not_stop_run(tmp_path, dataset):
    out, manifest = dataset
    bad = tmp_path / "broken.csv"
    bad.write_text("foo,bar\n1,2\n")
    good = Path(next(f["path"] for f in manifest["files"] if f["path"].endswith("azure_legacy_part-001.ndjson")))
    report = run_pipeline([bad, good], make_cfg(tmp_path))
    st = {Path(f.path).name: f for f in report.files}
    assert st["broken.csv"].status == "failed" and "cannot detect provider" in st["broken.csv"].error
    assert st[good.name].status == "ok" and report.failed_files == 1 and not report.ok


def test_gzip_and_bom_csv_inputs(tmp_path, dataset):
    import gzip
    import shutil
    out, manifest = dataset
    src = Path(next(f["path"] for f in manifest["files"] if f["path"].endswith("azure_ea_part-001.csv")))
    gz = tmp_path / "azure_ea.csv.gz"
    with open(src, "rb") as f, gzip.open(gz, "wb") as g:
        shutil.copyfileobj(f, g)
    bom = tmp_path / "azure_bom.csv"
    bom.write_bytes(b"\xef\xbb\xbf" + src.read_bytes())
    base = run_pipeline([src], make_cfg(tmp_path / "a")).rows_written
    for p in (gz, bom):
        rep = run_pipeline([p], make_cfg(tmp_path / ("out_" + p.name)))
        assert rep.failed_files == 0 and rep.rows_written == base
