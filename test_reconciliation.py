"""Source -> processed reconciliation and the dedup structure itself."""
from decimal import Decimal

import numpy as np

from finopsflow.validation.quality import Deduper


def test_totals_match_generator_manifest_exactly(processed):
    _, report, m = processed
    rec = report.reconciliation
    assert rec.ok
    for cur, expected in m["expected_total_by_currency"].items():
        assert rec.by_currency[cur].written == Decimal(expected)
        assert rec.by_currency[cur].parquet_verified == Decimal(expected)


def test_identity_source_equals_buckets(processed):
    _, report, _ = processed
    for t in report.reconciliation.by_currency.values():
        assert t.source == t.written + t.duplicates + t.rejected


def test_run_report_written_to_disk(processed):
    cfg, report, _ = processed
    assert (cfg.report_dir / f"{report.run_id}.json").exists()


def test_deduper_within_and_across_batches():
    d = Deduper()
    h1 = np.array([1, 2, 2, 3], dtype=np.uint64)
    assert d.mark(h1, np.ones(4, bool)).tolist() == [False, False, True, False]
    h2 = np.array([3, 4, 5, 1], dtype=np.uint64)
    assert d.mark(h2, np.ones(4, bool)).tolist() == [True, False, False, True]
    assert len(d) == 5


def test_deduper_ignores_non_candidates():
    d = Deduper()
    h = np.array([7, 7], dtype=np.uint64)
    assert d.mark(h, np.array([False, True])).tolist() == [False, False]  # invalid row neither dup nor remembered
