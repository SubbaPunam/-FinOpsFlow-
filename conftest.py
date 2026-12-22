import json
from pathlib import Path

import pytest

from finopsflow.config import PipelineConfig
from finopsflow.datagen import generate_dataset
from finopsflow.pipeline import run_pipeline


def make_cfg(tmp: Path, block: int = 256 * 1024) -> PipelineConfig:
    return PipelineConfig(parquet_dir=tmp / "pq", reject_dir=tmp / "rej", report_dir=tmp / "rep", csv_block_bytes=block,
                          json_batch_rows=100, parquet_batch_rows=500)


@pytest.fixture(scope="session")
def dataset(tmp_path_factory):
    out = tmp_path_factory.mktemp("raw")
    manifest = generate_dataset(out, 20_000, chunk_rows=10_000)
    return out, manifest


@pytest.fixture(scope="session")
def processed(dataset, tmp_path_factory):
    """Whole synthetic dataset pushed through the pipeline once (small CSV blocks => many batches)."""
    out, manifest = dataset
    tmp = tmp_path_factory.mktemp("proc")
    cfg = make_cfg(tmp)
    report = run_pipeline([Path(f["path"]) for f in manifest["files"]], cfg)
    return cfg, report, manifest
