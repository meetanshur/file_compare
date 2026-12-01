"""Background execution and progress tracking for comparison jobs."""

from __future__ import annotations

import logging
import shutil
import threading
import time
from collections.abc import Callable, Iterable
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any, TypeVar
from uuid import UUID, uuid4

from common.comparison_config import (
    WORK_DIRECTORY_ENV,
    ComparisonConfig,
    resolve_result_retention_hours,
    resolve_work_directory,
)
from storage.duckdb_store import DuckDBStore

logger = logging.getLogger(__name__)

JobResult = TypeVar("JobResult")
JobWorker = Callable[["ComparisonJobContext"], JobResult]


class JobStatus(StrEnum):
    """Lifecycle state of a comparison job."""

    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    TRUNCATED = "truncated"
    FAILED = "failed"
    CANCELLED = "cancelled"


class JobCapacityError(RuntimeError):
    """The runner has reached its configured active-job capacity."""


class JobNotFoundError(KeyError):
    """No job with the requested identifier exists in this runner."""


class InsufficientWorkDirectorySpaceError(ValueError):
    """The selected work directory cannot hold the estimated comparison data."""


class JobCancelledError(Exception):
    """Raised by a worker when its job has been cancelled."""


@dataclass(frozen=True)
class JobSnapshot:
    """Immutable status and progress information for a job."""

    job_id: UUID
    status: JobStatus
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    percent: float | None
    rows_processed: int
    total_rows: int | None
    eta_seconds: float | None
    result: Any = None
    error: str | None = None


@dataclass(frozen=True)
class ResultStorageStats:
    """Count and disk usage of recognized job artifacts in one work directory."""

    result_count: int
    bytes_used: int
    warnings: tuple[str, ...] = ()


@dataclass(frozen=True)
class ResultCleanupReport:
    """Outcome of deleting eligible result databases and temporary directories."""

    results_deleted: int = 0
    bytes_freed: int = 0
    warnings: tuple[str, ...] = ()


@dataclass
class _JobState:
    job_id: UUID
    config: ComparisonConfig
    worker: JobWorker[Any]
    status: JobStatus = JobStatus.PENDING
    created_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    started_at: datetime | None = None
    started_monotonic: float | None = None
    finished_at: datetime | None = None
    rows_processed: int = 0
    total_rows: int | None = None
    result: Any = None
    error: str | None = None
    cancel_event: threading.Event = field(default_factory=threading.Event)
    future: Future[None] | None = None


class ComparisonJobContext:
    """Resources and cooperative controls supplied to a comparison worker."""

    def __init__(
        self,
        job_id: UUID,
        config: ComparisonConfig,
        store: DuckDBStore,
        cancel_event: threading.Event,
        report_progress: Callable[[int, int | None], None],
        work_directory: Path | None = None,
    ) -> None:
        self.job_id = job_id
        self.config = config
        self.store = store
        self.work_directory = work_directory
        self._cancel_event = cancel_event
        self._report_progress = report_progress

    def report_progress(self, rows_processed: int, total_rows: int | None = None) -> None:
        """Update row counts; ETA is estimated only when a total is known."""
        self.raise_if_cancelled()
        self._report_progress(rows_processed, total_rows)

    def raise_if_cancelled(self) -> None:
        """Allow long-running workers to stop promptly when cancellation is requested."""
        if self._cancel_event.is_set():
            raise JobCancelledError("Comparison job was cancelled")


class ComparisonJobRunner:
    """Run comparisons in background threads with a DuckDB store per job."""

    def __init__(
        self,
        database_directory: str | Path,
        *,
        max_workers: int = 2,
        max_active_jobs: int = 8,
    ) -> None:
        if max_workers < 1:
            raise ValueError("max_workers must be greater than zero")
        if max_active_jobs < max_workers:
            raise ValueError("max_active_jobs must be at least max_workers")

        self.database_directory = Path(database_directory).expanduser().resolve()
        self.database_directory.mkdir(parents=True, exist_ok=True)
        self.max_active_jobs = max_active_jobs
        self._executor = ThreadPoolExecutor(
            max_workers=max_workers,
            thread_name_prefix="file-compare",
        )
        self._lock = threading.RLock()
        self._jobs: dict[UUID, _JobState] = {}
        self._database_paths: dict[UUID, Path] = {}
        self._displayed_results: dict[str, UUID] = {}
        self._pending_cleanup_warnings: list[str] = []
        self._closed = False

    def submit(
        self,
        worker: JobWorker[JobResult],
        *,
        config: ComparisonConfig | None = None,
        source_sizes_bytes: tuple[int | None, int | None] | None = None,
    ) -> UUID:
        """Submit a worker and immediately return its job identifier."""
        if not callable(worker):
            raise TypeError("worker must be callable")

        job_config = (config if config is not None else ComparisonConfig()).model_copy(deep=True)
        work_directory = (
            resolve_work_directory(job_config.work_directory, self.database_directory)
            if job_config.work_directory is not None
            else self.database_directory
        )
        with self._lock:
            if self._closed:
                raise RuntimeError("Comparison job runner is shut down")
            active_count = sum(
                state.status in {JobStatus.PENDING, JobStatus.RUNNING}
                for state in self._jobs.values()
            )
            if active_count >= self.max_active_jobs:
                raise JobCapacityError("The maximum number of active comparison jobs was reached")

            cleanup_report = self.cleanup_expired_results(
                work_directory,
                retention_hours=job_config.result_retention_hours,
            )
            self._pending_cleanup_warnings.extend(cleanup_report.warnings)
            self._preflight_work_directory(work_directory, source_sizes_bytes)
            job_id = uuid4()
            state = _JobState(job_id=job_id, config=job_config, worker=worker)
            self._database_paths[job_id] = work_directory / f"{job_id}.duckdb"
            self._jobs[job_id] = state
            state.future = self._executor.submit(self._execute, state)
            return job_id

    @staticmethod
    def _preflight_work_directory(
        work_directory: Path,
        source_sizes_bytes: tuple[int | None, int | None] | None,
    ) -> None:
        work_directory.mkdir(parents=True, exist_ok=True)
        if source_sizes_bytes is None:
            return
        size_a, size_b = source_sizes_bytes
        if size_a is None or size_b is None:
            raise ValueError(
                f"Cannot estimate required free space for work directory '{work_directory}': "
                "one or both source sizes are unavailable."
            )
        if size_a < 0 or size_b < 0:
            raise ValueError("Source sizes must be zero or greater for work-directory preflight")
        combined_size = size_a + size_b
        required_bytes = 3 * combined_size
        free_bytes = shutil.disk_usage(work_directory).free
        if free_bytes < required_bytes:
            raise InsufficientWorkDirectorySpaceError(
                f"Insufficient free space in work directory '{work_directory}': "
                f"{free_bytes:,} bytes available; {required_bytes:,} bytes required "
                "(3x combined input size). "
                f"Set {WORK_DIRECTORY_ENV} to a directory on another drive."
            )

    def database_path(self, job_id: UUID) -> Path:
        """Return the persisted DuckDB path for a known job."""
        with self._lock:
            if job_id not in self._database_paths:
                raise JobNotFoundError(str(job_id))
            return self._database_paths[job_id]

    def set_displayed_result(self, session_id: str, job_id: UUID | None) -> None:
        """Protect the result currently selected by one Streamlit session."""
        with self._lock:
            if job_id is None:
                self._displayed_results.pop(session_id, None)
            else:
                self._displayed_results[session_id] = job_id

    def drain_cleanup_warnings(self) -> tuple[str, ...]:
        """Return and clear warnings collected during automatic retention cleanup."""
        with self._lock:
            warnings = tuple(self._pending_cleanup_warnings)
            self._pending_cleanup_warnings.clear()
            return warnings

    def result_storage_stats(
        self,
        work_directory: str | Path | None = None,
    ) -> ResultStorageStats:
        """Return size and count for recognized result artifacts only."""
        directory = self._normalize_work_directory(work_directory)
        with self._lock:
            artifacts, warnings = self._collect_job_artifacts(directory)
            result_count = 0
            bytes_used = 0
            for job_artifacts in artifacts.values():
                result_count += "database" in job_artifacts
                for path in job_artifacts.values():
                    try:
                        bytes_used += self._artifact_size(path)
                    except OSError as exc:
                        warning = f"Could not inspect result artifact {path}: {exc}"
                        logger.warning(warning, exc_info=True)
                        warnings.append(warning)
            return ResultStorageStats(result_count, bytes_used, tuple(warnings))

    def cleanup_expired_results(
        self,
        work_directory: str | Path | None = None,
        *,
        retention_hours: int | None = None,
        protected_job_ids: Iterable[UUID] = (),
    ) -> ResultCleanupReport:
        """Delete expired artifacts, protecting active and displayed results."""
        directory = self._normalize_work_directory(work_directory)
        configured_hours = (
            ComparisonConfig().result_retention_hours
            if retention_hours is None
            else retention_hours
        )
        try:
            effective_hours = resolve_result_retention_hours(configured_hours)
        except ValueError as exc:
            logger.warning("Skipping result retention cleanup: %s", exc)
            return ResultCleanupReport(warnings=(str(exc),))
        if effective_hours == 0:
            return ResultCleanupReport()

        cutoff = time.time() - effective_hours * 60 * 60
        with self._lock:
            return self._delete_job_artifacts(
                directory,
                cutoff=cutoff,
                protected_job_ids=self._protected_job_ids(protected_job_ids),
            )

    def clear_finished_results(
        self,
        work_directory: str | Path | None = None,
        *,
        protected_job_ids: Iterable[UUID] = (),
    ) -> ResultCleanupReport:
        """Delete finished artifacts except explicitly protected and active jobs."""
        directory = self._normalize_work_directory(work_directory)
        with self._lock:
            return self._delete_job_artifacts(
                directory,
                cutoff=None,
                protected_job_ids=self._protected_job_ids(
                    protected_job_ids,
                    include_displayed_results=False,
                ),
            )

    def _protected_job_ids(
        self,
        additional: Iterable[UUID],
        *,
        include_displayed_results: bool = True,
    ) -> set[UUID]:
        protected = set(additional)
        if include_displayed_results:
            protected.update(self._displayed_results.values())
        protected.update(
            job_id
            for job_id, state in self._jobs.items()
            if state.status in {JobStatus.PENDING, JobStatus.RUNNING}
        )
        return protected

    def _delete_job_artifacts(
        self,
        work_directory: Path,
        *,
        cutoff: float | None,
        protected_job_ids: set[UUID],
    ) -> ResultCleanupReport:
        artifacts, warnings = self._collect_job_artifacts(work_directory)
        results_deleted = 0
        bytes_freed = 0
        for job_id, job_artifacts in artifacts.items():
            if job_id in protected_job_ids:
                continue
            try:
                newest_mtime = max(path.stat().st_mtime for path in job_artifacts.values())
            except FileNotFoundError:
                continue
            except OSError as exc:
                warning = f"Could not inspect result artifacts for job {job_id}: {exc}"
                logger.warning(warning, exc_info=True)
                warnings.append(warning)
                continue
            if cutoff is not None and newest_mtime >= cutoff:
                continue

            for artifact_type, path in job_artifacts.items():
                try:
                    size = self._artifact_size(path)
                    self._delete_artifact(path)
                except FileNotFoundError:
                    continue
                except OSError as exc:
                    warning = f"Could not delete result file '{path}': {exc}"
                    logger.warning(warning, exc_info=True)
                    warnings.append(warning)
                    continue
                bytes_freed += size
                if artifact_type == "database":
                    results_deleted += 1
        return ResultCleanupReport(results_deleted, bytes_freed, tuple(warnings))

    def _normalize_work_directory(self, work_directory: str | Path | None) -> Path:
        return Path(work_directory or self.database_directory).expanduser().resolve()

    @staticmethod
    def _collect_job_artifacts(
        work_directory: Path,
    ) -> tuple[dict[UUID, dict[str, Path]], list[str]]:
        artifacts: dict[UUID, dict[str, Path]] = {}
        warnings: list[str] = []
        try:
            paths = work_directory.iterdir()
            for path in paths:
                if path.is_symlink():
                    continue
                if path.name.endswith(".duckdb.wal"):
                    artifact_type = "wal"
                    id_text = path.name[: -len(".duckdb.wal")]
                    valid_type = path.is_file()
                elif path.name.endswith(".duckdb"):
                    artifact_type = "database"
                    id_text = path.name[: -len(".duckdb")]
                    valid_type = path.is_file()
                elif path.name.endswith("_tmp"):
                    artifact_type = "temporary"
                    id_text = path.name[: -len("_tmp")]
                    valid_type = path.is_dir()
                else:
                    continue
                try:
                    job_id = UUID(id_text)
                except ValueError:
                    continue
                if str(job_id) != id_text or not valid_type:
                    continue
                artifacts.setdefault(job_id, {})[artifact_type] = path
        except FileNotFoundError:
            return artifacts, warnings
        except OSError as exc:
            warning = f"Could not list work directory {work_directory}: {exc}"
            logger.warning(warning, exc_info=True)
            warnings.append(warning)
        return artifacts, warnings

    @staticmethod
    def _artifact_size(path: Path) -> int:
        if path.is_dir():
            return sum(
                child.stat().st_size
                for child in path.rglob("*")
                if child.is_file() and not child.is_symlink()
            )
        return path.stat().st_size

    @staticmethod
    def _delete_artifact(path: Path) -> None:
        if path.is_symlink():
            raise OSError("refusing to delete a symbolic link")
        if path.is_dir():
            shutil.rmtree(path)
        else:
            path.unlink()

    def get_job(self, job_id: UUID) -> JobSnapshot:
        """Return a consistent snapshot of a known job."""
        with self._lock:
            state = self._jobs.get(job_id)
            if state is None:
                raise JobNotFoundError(str(job_id))
            return self._snapshot(state, time.monotonic())

    def cancel(self, job_id: UUID) -> JobSnapshot:
        """Request cancellation; running workers must check their context."""
        with self._lock:
            state = self._jobs.get(job_id)
            if state is None:
                raise JobNotFoundError(str(job_id))
            if state.status in {
                JobStatus.COMPLETED,
                JobStatus.TRUNCATED,
                JobStatus.FAILED,
                JobStatus.CANCELLED,
            }:
                return self._snapshot(state, time.monotonic())

            state.cancel_event.set()
            if state.future is not None and state.future.cancel():
                state.status = JobStatus.CANCELLED
                state.finished_at = datetime.now(UTC)
            return self._snapshot(state, time.monotonic())

    def wait(self, job_id: UUID, timeout: float | None = None) -> JobSnapshot:
        """Wait for a job to finish and return its final snapshot."""
        with self._lock:
            state = self._jobs.get(job_id)
            if state is None:
                raise JobNotFoundError(str(job_id))
            future = state.future
        if future is not None:
            future.result(timeout=timeout)
        return self.get_job(job_id)

    def _execute(self, state: _JobState) -> None:
        with self._lock:
            if state.status is JobStatus.CANCELLED:
                return
            state.status = JobStatus.RUNNING
            state.started_at = datetime.now(UTC)
            state.started_monotonic = time.monotonic()

        database_path = self._database_paths[state.job_id]
        duckdb_memory_mb = max(1, state.config.max_memory_mb * 3 // 5)

        try:
            with DuckDBStore(
                database_path,
                job_id=state.job_id,
                max_memory_mb=duckdb_memory_mb,
                duckdb_threads=state.config.duckdb_threads,
                cleanup_temp_directory=True,
                max_total_differences=state.config.max_total_differences,
            ) as store:
                context = ComparisonJobContext(
                    state.job_id,
                    state.config,
                    store,
                    state.cancel_event,
                    lambda rows, total: self._update_progress(state, rows, total),
                    database_path.parent,
                )
                result = state.worker(context)
                context.raise_if_cancelled()
                final_status = JobStatus.TRUNCATED if store.truncated else JobStatus.COMPLETED
            with self._lock:
                state.result = result
                state.status = final_status
                state.finished_at = datetime.now(UTC)
        except JobCancelledError:
            cleanup_error = self._cleanup_job_files(database_path)
            with self._lock:
                state.status = JobStatus.CANCELLED
                if cleanup_error is not None:
                    state.error = (
                        f"Comparison was cancelled, but job-file cleanup failed: {cleanup_error}"
                    )
                state.finished_at = datetime.now(UTC)
        except Exception as exc:
            logger.exception("Comparison job %s failed", state.job_id)
            cleanup_error = self._cleanup_job_files(database_path)
            user_error = str(exc) or type(exc).__name__
            cause = exc.__cause__
            if cause is not None:
                cause_message = str(cause) or type(cause).__name__
                user_error = f"{user_error} (caused by: {cause_message})"
            if cleanup_error is not None:
                user_error = f"{user_error} (job-file cleanup failed: {cleanup_error})"
            with self._lock:
                state.status = JobStatus.FAILED
                state.error = user_error
                state.finished_at = datetime.now(UTC)

    @staticmethod
    def _cleanup_job_files(database_path: Path) -> str | None:
        paths = (
            database_path.parent / f"{database_path.stem}_tmp",
            database_path,
            Path(f"{database_path}.wal"),
        )
        errors: list[str] = []
        for path in paths:
            try:
                if path.is_dir():
                    shutil.rmtree(path)
                else:
                    path.unlink()
            except FileNotFoundError:
                continue
            except OSError as exc:
                logger.exception("Could not remove job file %s", path)
                errors.append(f"{path}: {exc}")
        return "; ".join(errors) if errors else None

    def _update_progress(
        self,
        state: _JobState,
        rows_processed: int,
        total_rows: int | None,
    ) -> None:
        if rows_processed < 0:
            raise ValueError("rows_processed must be zero or greater")
        if total_rows is not None and total_rows < 0:
            raise ValueError("total_rows must be zero or greater")
        if total_rows is not None and rows_processed > total_rows:
            raise ValueError("rows_processed cannot exceed total_rows")

        with self._lock:
            if rows_processed < state.rows_processed:
                raise ValueError("rows_processed cannot move backwards")
            state.rows_processed = rows_processed
            if total_rows is not None:
                state.total_rows = total_rows
            elif state.total_rows is not None and rows_processed > state.total_rows:
                raise ValueError("rows_processed cannot exceed the previously reported total")

    def _snapshot(self, state: _JobState, now_monotonic: float) -> JobSnapshot:
        percent: float | None = None
        eta_seconds: float | None = None
        if state.status in {JobStatus.COMPLETED, JobStatus.TRUNCATED}:
            percent = 100.0
            eta_seconds = 0.0
        elif state.total_rows is not None:
            if state.total_rows == 0:
                percent = 0.0
            else:
                percent = min(100.0, state.rows_processed * 100.0 / state.total_rows)
                if state.rows_processed > 0 and state.started_monotonic is not None:
                    elapsed = now_monotonic - state.started_monotonic
                    if elapsed > 0 and state.total_rows > state.rows_processed:
                        eta_seconds = (
                            elapsed
                            * (state.total_rows - state.rows_processed)
                            / state.rows_processed
                        )
        return JobSnapshot(
            job_id=state.job_id,
            status=state.status,
            created_at=state.created_at,
            started_at=state.started_at,
            finished_at=state.finished_at,
            percent=percent,
            rows_processed=state.rows_processed,
            total_rows=state.total_rows,
            eta_seconds=eta_seconds,
            result=state.result,
            error=state.error,
        )

    def shutdown(self, *, wait: bool = True, cancel_pending: bool = False) -> None:
        """Stop accepting jobs and shut down worker threads."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            if cancel_pending:
                for state in self._jobs.values():
                    if state.status in {JobStatus.PENDING, JobStatus.RUNNING}:
                        self.cancel(state.job_id)
        self._executor.shutdown(wait=wait, cancel_futures=cancel_pending)

    def __enter__(self) -> ComparisonJobRunner:
        return self

    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> None:
        self.shutdown()
