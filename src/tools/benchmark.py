"""Run a headless, read-only comparison against a generated expected-result manifest."""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import Counter
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

from agent import AgentConfig, ComparisonAgent, ComparisonSource
from agent.openai_adapter import AgentProviderError, LLMMessage, LLMResponse
from common.comparison_config import ComparisonConfig, ComparisonLevels
from common.comparison_result import ComparisonType, Difference
from connectors.local import LocalFileConnector
from jobs.runner import ComparisonJobRunner, JobStatus
from storage.duckdb_store import RecordSide
from tools.benchmark_large_files import _peak_memory_bytes, _sha256

_LEVEL_METHODS = (
    ("Raw bytes", "_run_raw"),
    ("Metadata", "_run_metadata"),
    ("XML structure", "_run_xml"),
    ("Records", "_run_records"),
    ("Fields", "_run_fields"),
    ("Financial", "_run_financial"),
    ("Reconciliation", "_run_reconciliation"),
)
_EXPECTED_RECORD_TYPES = ("insert", "update", "delete")


class _NoAIProvider:
    def complete(self, messages: list[LLMMessage]) -> LLMResponse:
        raise AgentProviderError("AI is disabled for this benchmark.")


def _fingerprint(path: Path) -> tuple[int, int, str]:
    stat_before = path.stat()
    digest = _sha256(path)
    stat_after = path.stat()
    before = (stat_before.st_size, stat_before.st_mtime_ns)
    after = (stat_after.st_size, stat_after.st_mtime_ns)
    if before != after:
        raise ValueError(f"{path} changed while its source fingerprint was being read")
    return stat_after.st_size, stat_after.st_mtime_ns, digest


def _instrument_levels(agent: ComparisonAgent, timings: dict[str, float]) -> None:
    for label, method_name in _LEVEL_METHODS:
        original = getattr(agent, method_name)

        def timed(
            *args: Any,
            _original: Callable[..., Any] = original,
            _label: str = label,
            **kwargs: Any,
        ) -> Any:
            started = time.perf_counter()
            try:
                return _original(*args, **kwargs)
            finally:
                timings[_label] = timings.get(_label, 0.0) + time.perf_counter() - started

        setattr(agent, method_name, timed)


def _key_from_location(location: str, key_field: str) -> str | None:
    _, separator, encoded_key = location.partition("key=")
    if not separator:
        return None
    key_parts = json.loads(encoded_key)
    accepted_names = {key_field, f"@{key_field}"}
    for part in key_parts:
        if isinstance(part, list) and len(part) == 2 and part[0] in accepted_names:
            return str(part[1])
    return None


def _field_value(record: Any, field: str) -> Any:
    if not isinstance(record, dict):
        return None
    for name in (field, f"{field}.#text"):
        if name in record:
            return record[name]
    return None


def _validate_findings(
    findings: Iterable[Difference],
    expected: dict[str, Any],
    *,
    key_field: str,
) -> tuple[dict[str, int], list[str]]:
    counts: Counter[str] = Counter()
    expected_differences = expected["expected_differences"]
    expected_keys = {
        kind: Counter(str(item["key"]) for item in expected_differences[kind])
        for kind in _EXPECTED_RECORD_TYPES
    }
    observed_keys = {kind: Counter() for kind in _EXPECTED_RECORD_TYPES}
    expected_update_values = {
        str(item["key"]): (item["value_a"], item["value_b"])
        for item in expected_differences["update"]
    }
    observed_update_values: dict[str, tuple[Any, Any]] = {}

    for finding in findings:
        kind = finding.comparison_type.value
        counts[kind] += 1
        if kind not in observed_keys:
            continue
        record_key = _key_from_location(finding.location, key_field)
        if record_key is None:
            continue
        observed_keys[kind][record_key] += 1
        if kind == "update" and record_key in expected_update_values:
            observed_update_values[record_key] = (
                _field_value(finding.value_a, "value"),
                _field_value(finding.value_b, "value"),
            )

    failures: list[str] = []
    for kind in _EXPECTED_RECORD_TYPES:
        if counts[kind] != sum(expected_keys[kind].values()):
            failures.append(
                f"Expected {sum(expected_keys[kind].values())} {kind} finding(s), "
                f"found {counts[kind]}."
            )
        if observed_keys[kind] != expected_keys[kind]:
            failures.append(f"Observed {kind} record keys do not match the expected JSON.")
    for key, values in expected_update_values.items():
        if observed_update_values.get(key) != values:
            failures.append(
                f"Updated values for record key {key!r} do not match the expected JSON."
            )
    return dict(counts), failures


def run_benchmark(
    file_a: str | Path,
    file_b: str | Path,
    expected_path: str | Path,
    *,
    job_directory: str | Path | None = None,
    max_memory_mb: int = 1536,
    duckdb_threads: int = 4,
    max_total_differences: int = 1_000_000,
) -> dict[str, Any]:
    """Compare two generated files, measure the run, and verify sources and expected findings."""
    manifest_path = Path(expected_path).expanduser().resolve()
    if manifest_path.parent.name != ".test_data":
        raise ValueError("The expected JSON must be stored in a .test_data directory")
    with manifest_path.open(encoding="utf-8") as stream:
        expected = json.load(stream)

    path_a = Path(file_a).expanduser().resolve()
    path_b = Path(file_b).expanduser().resolve()
    if path_a == path_b:
        raise ValueError("File A and File B must be different source files")
    if path_a.parent != manifest_path.parent or path_b.parent != manifest_path.parent:
        raise ValueError("Both source files must be adjacent to the expected JSON")
    if not path_a.is_file() or not path_b.is_file():
        raise FileNotFoundError("Both comparison source files must exist")
    for label, path in (("file_a", path_a), ("file_b", path_b)):
        if expected["files"][label]["name"] != path.name:
            raise ValueError(f"{label} filename does not match the expected JSON")

    data_directory = manifest_path.parent
    storage_directory = (
        Path(job_directory).expanduser().resolve()
        if job_directory is not None
        else data_directory / "benchmark_storage"
    )
    if storage_directory != data_directory and data_directory not in storage_directory.parents:
        raise ValueError("The benchmark job directory must be inside the .test_data directory")

    fingerprints_before = {path_a: _fingerprint(path_a), path_b: _fingerprint(path_b)}
    for label, path in (("file_a", path_a), ("file_b", path_b)):
        expected_digest = expected["files"][label]["sha256"]
        if fingerprints_before[path][0] != int(expected["size_bytes_per_file"]):
            raise ValueError(f"{path.name} size does not match the expected JSON")
        if fingerprints_before[path][2] != expected_digest:
            raise ValueError(f"{path.name} SHA-256 does not match the expected JSON")

    file_format = expected["format"]
    if file_format not in {"xml", "csv"}:
        raise ValueError("The expected JSON format must be 'xml' or 'csv'")
    key_field = "id"
    config = ComparisonConfig(
        max_memory_mb=max_memory_mb,
        duckdb_threads=duckdb_threads,
        max_total_differences=max_total_differences,
        levels=ComparisonLevels(
            raw=True,
            schema=file_format == "xml",
            metadata=True,
            records=True,
            fields=True,
            financial=False,
            reconciliation=False,
        ),
        record_key=[key_field],
    )
    connector = LocalFileConnector()
    source_a = ComparisonSource.from_connector(connector, str(path_a))
    source_b = ComparisonSource.from_connector(connector, str(path_b))
    agent = ComparisonAgent(
        _NoAIProvider(),
        config=AgentConfig(enable_config_proposals=False),
    )
    level_timings: dict[str, float] = {}
    _instrument_levels(agent, level_timings)

    def worker(context: Any) -> dict[str, Any]:
        result = agent.compare(context, source_a, source_b)
        findings = context.store.iter_differences()
        counts, failures = _validate_findings(findings, expected, key_field=key_field)
        record_counts = {
            "file_a": context.store.count_records(RecordSide.FILE_A),
            "file_b": context.store.count_records(RecordSide.FILE_B),
        }
        if record_counts != expected["record_counts"]:
            failures.append("Parsed record counts do not match the expected JSON.")
        return {
            "finding_counts": counts,
            "record_counts": record_counts,
            "truncated": result.truncated,
            "expected_failures": failures,
            "warnings": list(result.warnings),
        }

    comparison_started = time.perf_counter()
    with ComparisonJobRunner(storage_directory, max_workers=1, max_active_jobs=1) as runner:
        job_id = runner.submit(
            worker,
            config=config,
            source_sizes_bytes=(
                source_a.metadata.size_bytes,
                source_b.metadata.size_bytes,
            ),
        )
        snapshot = runner.wait(job_id)
    total_seconds = time.perf_counter() - comparison_started
    if snapshot.status not in {JobStatus.COMPLETED, JobStatus.TRUNCATED}:
        raise RuntimeError(f"Comparison job {snapshot.status.value}: {snapshot.error}")

    fingerprints_after = {path_a: _fingerprint(path_a), path_b: _fingerprint(path_b)}
    sources_unchanged = fingerprints_after == fingerprints_before
    worker_result = snapshot.result
    failures = list(worker_result["expected_failures"])
    if worker_result["truncated"]:
        failures.append("The comparison was truncated.")
    if not sources_unchanged:
        failures.append("A source file's size, modification time, or SHA-256 changed.")

    return {
        "passed": not failures,
        "failures": failures,
        "format": file_format,
        "files": [path_a.name, path_b.name],
        "total_seconds": total_seconds,
        "peak_process_memory_bytes": _peak_memory_bytes(),
        "level_timings_seconds": {
            label: level_timings.get(label) for label, _ in _LEVEL_METHODS
        },
        "finding_counts": worker_result["finding_counts"],
        "sources_unchanged": sources_unchanged,
        "truncated": worker_result["truncated"],
    }


def _print_report(report: dict[str, Any]) -> None:
    print(f"Result: {'PASS' if report['passed'] else 'FAIL'}")
    print(f"Format: {report['format']}")
    print(f"Files: {report['files'][0]} vs {report['files'][1]}")
    print(f"Comparison total time: {report['total_seconds']:.2f} s")
    peak_bytes = report["peak_process_memory_bytes"]
    print(f"Peak Python process memory: {peak_bytes:,} bytes ({peak_bytes / 1024**2:.1f} MiB)")
    print(f"Source files unchanged (size, mtime, SHA-256): {report['sources_unchanged']}")
    print("Per-level timings:")
    for label, _ in _LEVEL_METHODS:
        seconds = report["level_timings_seconds"][label]
        print(f"  {label}: {seconds:.2f} s" if seconds is not None else f"  {label}: not run")
    print("Findings by type:")
    for comparison_type in ComparisonType:
        count = report["finding_counts"].get(comparison_type.value, 0)
        print(f"  {comparison_type.value}: {count}")
    for failure in report["failures"]:
        print(f"FAIL: {failure}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--file-a", required=True, type=Path)
    parser.add_argument("--file-b", required=True, type=Path)
    parser.add_argument("--expected", required=True, type=Path)
    parser.add_argument("--job-directory", type=Path)
    parser.add_argument("--max-memory-mb", type=int, default=1536)
    parser.add_argument("--duckdb-threads", type=int, default=4)
    parser.add_argument("--max-total-differences", type=int, default=1_000_000)
    args = parser.parse_args(argv)
    try:
        report = run_benchmark(
            args.file_a,
            args.file_b,
            args.expected,
            job_directory=args.job_directory,
            max_memory_mb=args.max_memory_mb,
            duckdb_threads=args.duckdb_threads,
            max_total_differences=args.max_total_differences,
        )
    except (OSError, KeyError, ValueError, RuntimeError, json.JSONDecodeError) as exc:
        print(f"Benchmark failed: {exc}", file=sys.stderr)
        return 2
    _print_report(report)
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
