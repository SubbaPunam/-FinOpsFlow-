"""Streaming behaviour on a larger dataset (multi-file, multi-batch)."""
import resource
from decimal import Decimal
from pathlib import Path

import pytest

from conftest import make_cfg
from finopsflow.datagen import generate_dataset
from finopsflow.pipeline import run_pipeline


@pytest.mark.slow
def test_300k_rows_streamed_and_reconciled(tmp_path):
    m = generate_dataset(tmp_path / "raw", 300_000, chunk_rows=100_000)
    cfg = make_cfg(tmp_path, block=2 * 1024 * 1024)
    cfg.parquet_batch_rows = 50_000
    cfg.json_batch_rows = 5_000
    report = run_pipeline([Path(f["path"]) for f in m["files"]], cfg)
    assert report.ok and report.rows_written == m["expected_valid_rows"]
    assert report.duplicates == m["injected"]["duplicate"]
    assert max(f.batches for f in report.files) > 3  # genuinely streamed
    for cur, expected in m["expected_total_by_currency"].items():
        assert report.reconciliation.by_currency[cur].written == Decimal(expected)
    # whole 300k-row run (generator + pipeline) stays well under 1.5 GB resident
    assert resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024 < 1500
