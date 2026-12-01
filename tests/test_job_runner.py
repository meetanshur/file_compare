import os
import threading
import time
from types import SimpleNamespace
from uuid import uuid4

import duckdb
import pytest

from common.comparison_config import ComparisonConfig
from common.comparison_result import ComparisonType, Difference
from jobs.runner import (
    ComparisonJobRunner,
    InsufficientWorkDirectorySpaceError,
    JobCapacityError,
    JobStatus,
)
from storage.duckdb_store import StorageError


def test_job_uses_sixty_percent_of_configured_memory_for_duckdb(tmp_path) -> None:
    config = ComparisonConfig(max_memory_mb=64, duckdb_threads=2)

    def worker(context):
        memory_limit, temp_directory, threads, preserve_insertion_order = (
            context.store._require_connection()
            .execute(
                "SELECT current_setting('memory_limit'), current_setting('temp_directory'), "
                "current_setting('threads'), current_setting('preserve_insertion_order')"
            )
            .fetchone()
        )
        context.report_progress(10, 10)
        return memory_limit, temp_directory, threads, preserve_insertion_order

    with ComparisonJobRunner(tmp_path / "jobs", max_workers=1) as runner:
        job_id = runner.submit(worker, config=config)
        snapshot = runner.wait(job_id, timeout=10)

    assert snapshot.status is JobStatus.COMPLETED
    assert snapshot.result[0] == "38.0 MiB"
    assert snapshot.result[1].endswith(f"{job_id}_tmp")
    assert snapshot.result[2:] == (2, False)
    assert not (tmp_path / "jobs" / f"{job_id}_tmp").exists()
    assert snapshot.percent == 100
    assert snapshot.rows_processed == 10
    assert snapshot.eta_seconds == 0


def test_job_reports_progress_and_estimated_time(tmp_path) -> None:
    started = threading.Event()
    release = threading.Event()

    def worker(context):
        context.report_progress(25, 100)
        started.set()
        assert release.wait(timeout=10)

    with ComparisonJobRunner(tmp_path / "jobs", max_workers=1) as runner:
        job_id = runner.submit(worker)
        assert started.wait(timeout=10)
        snapshot = runner.get_job(job_id)
        release.set()
        completed = runner.wait(job_id, timeout=10)

    assert snapshot.status is JobStatus.RUNNING
    assert snapshot.percent == 25
    assert snapshot.rows_processed == 25
    assert snapshot.total_rows == 100
    assert snapshot.eta_seconds is not None
    assert snapshot.eta_seconds > 0
    assert completed.status is JobStatus.COMPLETED


def test_job_failure_is_visible_in_status(tmp_path) -> None:
    def worker(_context):
        raise RuntimeError("comparison failed")

    with ComparisonJobRunner(tmp_path / "jobs", max_workers=1) as runner:
        job_id = runner.submit(worker)
        snapshot = runner.wait(job_id, timeout=10)
        database_path = runner.database_path(job_id)

    assert snapshot.status is JobStatus.FAILED
    assert snapshot.error == "comparison failed"
    assert not (tmp_path / "jobs" / f"{job_id}_tmp").exists()
    assert not database_path.exists()


def test_job_error_includes_and_logs_original_duckdb_error(tmp_path, caplog) -> None:
    def worker(_context):
        error = duckdb.OutOfMemoryException("could not allocate block of size 256.0 KiB")
        raise StorageError("Could not compare stored records in DuckDB.") from error

    with ComparisonJobRunner(tmp_path / "jobs", max_workers=1) as runner:
        job_id = runner.submit(worker)
        snapshot = runner.wait(job_id, timeout=10)

    assert snapshot.status is JobStatus.FAILED
    assert "Could not compare stored records in DuckDB." in snapshot.error
    assert "could not allocate block of size 256.0 KiB" in snapshot.error
    assert "could not allocate block of size 256.0 KiB" in caplog.text


def test_job_status_is_truncated_when_finding_limit_is_reached(tmp_path) -> None:
    def worker(context):
        context.store.insert_differences(
            Difference(
                comparison_type=ComparisonType.FIELD,
                location=str(index),
                message="Values differ",
            )
            for index in range(2)
        )

    with ComparisonJobRunner(tmp_path / "jobs", max_workers=1) as runner:
        job_id = runner.submit(worker, config=ComparisonConfig(max_total_differences=1))
        snapshot = runner.wait(job_id, timeout=10)

    assert snapshot.status is JobStatus.TRUNCATED


def test_running_job_can_be_cancelled_cooperatively(tmp_path) -> None:
    started = threading.Event()
    release = threading.Event()

    def worker(context):
        assert context.store.temp_directory.is_dir()
        started.set()
        assert release.wait(timeout=10)
        context.raise_if_cancelled()

    with ComparisonJobRunner(tmp_path / "jobs", max_workers=1) as runner:
        job_id = runner.submit(worker)
        assert started.wait(timeout=10)
        runner.cancel(job_id)
        release.set()
        snapshot = runner.wait(job_id, timeout=10)
        database_path = runner.database_path(job_id)

    assert snapshot.status is JobStatus.CANCELLED
    assert not (tmp_path / "jobs" / f"{job_id}_tmp").exists()
    assert not database_path.exists()


def test_preflight_rejects_insufficient_work_directory_space(tmp_path, monkeypatch) -> None:
    work_directory = tmp_path / "configured-work"
    worker_started = False

    def worker(_context):
        nonlocal worker_started
        worker_started = True

    def disk_usage(path):
        assert path == work_directory.resolve()
        return SimpleNamespace(free=599)

    monkeypatch.setattr("jobs.runner.shutil.disk_usage", disk_usage)
    with ComparisonJobRunner(tmp_path / "jobs", max_workers=1) as runner:
        with pytest.raises(InsufficientWorkDirectorySpaceError) as error:
            runner.submit(
                worker,
                config=ComparisonConfig(work_directory=work_directory),
                source_sizes_bytes=(100, 100),
            )

    message = str(error.value)
    assert str(work_directory.resolve()) in message
    assert "599 bytes available" in message
    assert "600 bytes required" in message
    assert "FILE_COMPARE_WORK_DIR" in message
    assert worker_started is False


def test_job_uses_configured_work_directory_and_retains_success_database(tmp_path) -> None:
    work_directory = tmp_path / "configured-work"

    def worker(context):
        assert context.work_directory == work_directory.resolve()
        assert context.store.database_path.parent == work_directory.resolve()
        assert context.store.temp_directory.parent == work_directory.resolve()

    with ComparisonJobRunner(tmp_path / "default-jobs", max_workers=1) as runner:
        job_id = runner.submit(worker, config=ComparisonConfig(work_directory=work_directory))
        snapshot = runner.wait(job_id, timeout=10)
        database_path = runner.database_path(job_id)

    assert snapshot.status is JobStatus.COMPLETED
    assert database_path.exists()
    assert not (work_directory / f"{job_id}_tmp").exists()


def test_explicit_work_directories_override_environment_variable(tmp_path, monkeypatch) -> None:
    environment_directory = tmp_path / "environment-work"
    runner_directory = tmp_path / "runner-work"
    configured_directory = tmp_path / "config-work"
    monkeypatch.setenv("FILE_COMPARE_WORK_DIR", str(environment_directory))

    def worker(context):
        assert context.work_directory == configured_directory.resolve()
        assert context.store.database_path.parent == configured_directory.resolve()

    with ComparisonJobRunner(runner_directory, max_workers=1) as runner:
        job_id = runner.submit(
            worker,
            config=ComparisonConfig(work_directory=configured_directory),
        )
        snapshot = runner.wait(job_id, timeout=10)

    assert snapshot.status is JobStatus.COMPLETED
    assert (runner_directory / f"{job_id}.duckdb").exists() is False
    assert (environment_directory / f"{job_id}.duckdb").exists() is False
    assert (configured_directory / f"{job_id}.duckdb").exists()


def test_explicit_runner_directory_overrides_environment_variable(tmp_path, monkeypatch) -> None:
    environment_directory = tmp_path / "environment-work"
    runner_directory = tmp_path / "runner-work"
    monkeypatch.setenv("FILE_COMPARE_WORK_DIR", str(environment_directory))

    def worker(context):
        assert context.work_directory == runner_directory.resolve()
        assert context.store.database_path.parent == runner_directory.resolve()

    with ComparisonJobRunner(runner_directory, max_workers=1) as runner:
        job_id = runner.submit(worker)
        snapshot = runner.wait(job_id, timeout=10)

    assert snapshot.status is JobStatus.COMPLETED
    assert (runner_directory / f"{job_id}.duckdb").exists()
    assert not (environment_directory / f"{job_id}.duckdb").exists()


def test_retention_deletes_old_result_and_keeps_new_result(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv("FILE_COMPARE_RESULT_RETENTION_HOURS", raising=False)
    work_directory = tmp_path / "jobs"
    work_directory.mkdir()
    old_job_id = uuid4()
    new_job_id = uuid4()
    old_database = work_directory / f"{old_job_id}.duckdb"
    old_wal = work_directory / f"{old_job_id}.duckdb.wal"
    old_temp = work_directory / f"{old_job_id}_tmp"
    new_database = work_directory / f"{new_job_id}.duckdb"
    old_database.write_bytes(b"old database")
    old_wal.write_bytes(b"old wal")
    old_temp.mkdir()
    (old_temp / "spill").write_bytes(b"old spill")
    new_database.write_bytes(b"new database")
    old_timestamp = time.time() - 48 * 60 * 60
    for path in (old_database, old_wal, old_temp):
        os.utime(path, (old_timestamp, old_timestamp))

    with ComparisonJobRunner(work_directory, max_workers=1) as runner:
        report = runner.cleanup_expired_results(retention_hours=24)

    assert report.results_deleted == 1
    assert not old_database.exists()
    assert not old_wal.exists()
    assert not old_temp.exists()
    assert new_database.exists()


def test_submit_cleans_expired_results_before_starting_worker(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv("FILE_COMPARE_RESULT_RETENTION_HOURS", raising=False)
    work_directory = tmp_path / "jobs"
    work_directory.mkdir()
    expired_database = work_directory / f"{uuid4()}.duckdb"
    expired_database.write_bytes(b"expired")
    old_timestamp = time.time() - 48 * 60 * 60
    os.utime(expired_database, (old_timestamp, old_timestamp))

    def worker(_context):
        assert not expired_database.exists()

    with ComparisonJobRunner(work_directory, max_workers=1) as runner:
        job_id = runner.submit(
            worker,
            config=ComparisonConfig(result_retention_hours=1),
        )
        snapshot = runner.wait(job_id, timeout=10)

    assert snapshot.status is JobStatus.COMPLETED
    assert not expired_database.exists()


def test_retention_never_deletes_running_job_database(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv("FILE_COMPARE_RESULT_RETENTION_HOURS", raising=False)
    work_directory = tmp_path / "jobs"
    started = threading.Event()
    release = threading.Event()

    def worker(_context):
        started.set()
        assert release.wait(timeout=10)

    with ComparisonJobRunner(work_directory, max_workers=1) as runner:
        job_id = runner.submit(worker)
        assert started.wait(timeout=10)
        database_path = runner.database_path(job_id)
        old_timestamp = time.time() - 48 * 60 * 60
        os.utime(database_path, (old_timestamp, old_timestamp))
        temp_directory = work_directory / f"{job_id}_tmp"
        os.utime(temp_directory, (old_timestamp, old_timestamp))

        report = runner.cleanup_expired_results(retention_hours=1)

        assert report.results_deleted == 0
        assert database_path.exists()
        assert temp_directory.exists()
        clear_report = runner.clear_finished_results()
        assert clear_report.results_deleted == 0
        assert database_path.exists()
        assert temp_directory.exists()
        release.set()
        assert runner.wait(job_id, timeout=10).status is JobStatus.COMPLETED


def test_cleanup_ignores_unknown_files_and_protects_displayed_result(tmp_path) -> None:
    work_directory = tmp_path / "jobs"
    work_directory.mkdir()
    finished_job_id = uuid4()
    displayed_job_id = uuid4()
    finished_database = work_directory / f"{finished_job_id}.duckdb"
    displayed_database = work_directory / f"{displayed_job_id}.duckdb"
    unknown_database = work_directory / "notes.duckdb"
    unknown_file = work_directory / "keep.txt"
    finished_database.write_bytes(b"finished")
    displayed_database.write_bytes(b"displayed")
    unknown_database.write_bytes(b"unknown")
    unknown_file.write_bytes(b"keep")

    with ComparisonJobRunner(work_directory, max_workers=1) as runner:
        runner.set_displayed_result("stale-ui-session", finished_job_id)
        runner.set_displayed_result("ui-session", displayed_job_id)
        report = runner.clear_finished_results(protected_job_ids=(displayed_job_id,))

    assert report.results_deleted == 1
    assert not finished_database.exists()
    assert displayed_database.exists()
    assert unknown_database.exists()
    assert unknown_file.exists()


def test_locked_result_file_returns_warning_without_raising(
    tmp_path,
    monkeypatch,
    caplog,
) -> None:
    work_directory = tmp_path / "jobs"
    work_directory.mkdir()
    job_id = uuid4()
    database_path = work_directory / f"{job_id}.duckdb"
    database_path.write_bytes(b"locked")
    old_timestamp = time.time() - 48 * 60 * 60
    os.utime(database_path, (old_timestamp, old_timestamp))

    with ComparisonJobRunner(work_directory, max_workers=1) as runner:
        original_delete = runner._delete_artifact

        def fail_for_locked_database(path):
            if path == database_path:
                raise PermissionError("file is locked")
            original_delete(path)

        monkeypatch.setattr(runner, "_delete_artifact", fail_for_locked_database)
        report = runner.cleanup_expired_results(retention_hours=1)

    assert database_path.exists()
    assert any("file is locked" in warning for warning in report.warnings)
    assert any(database_path.name in warning for warning in report.warnings)
    assert "Could not delete result file" in caplog.text


def test_runner_rejects_jobs_above_capacity(tmp_path) -> None:
    started = threading.Event()
    release = threading.Event()

    def worker(_context):
        started.set()
        assert release.wait(timeout=10)

    with ComparisonJobRunner(
        tmp_path / "jobs",
        max_workers=1,
        max_active_jobs=1,
    ) as runner:
        job_id = runner.submit(worker)
        assert started.wait(timeout=10)
        with pytest.raises(JobCapacityError):
            runner.submit(worker)
        release.set()
        assert runner.wait(job_id, timeout=10).status is JobStatus.COMPLETED
