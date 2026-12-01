from pathlib import Path

import pytest

from tools.benchmark import run_benchmark
from tools.generate_test_files import generate_pair


@pytest.mark.parametrize("file_format", ["xml", "csv"])
def test_headless_benchmark_matches_manifest_and_preserves_sources(
    tmp_path: Path,
    file_format: str,
) -> None:
    data_directory = tmp_path / ".test_data"
    pair = generate_pair(data_directory, file_format, 8_192, chunk_size=113, row_width=128)

    report = run_benchmark(
        pair.file_a,
        pair.file_b,
        pair.manifest,
        job_directory=data_directory / "benchmark_storage",
        max_memory_mb=64,
        duckdb_threads=2,
    )

    assert report["passed"] is True
    assert report["finding_counts"]["insert"] == 1
    assert report["finding_counts"]["update"] == 1
    assert report["finding_counts"]["delete"] == 1
    assert report["sources_unchanged"] is True
    assert report["level_timings_seconds"]["Records"] is not None
    assert report["level_timings_seconds"]["Fields"] is not None
