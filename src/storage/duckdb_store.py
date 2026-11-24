"""Bounded-batch DuckDB storage for records and comparison findings."""

from __future__ import annotations

import hashlib
import json
import shutil
import threading
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from enum import StrEnum
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import duckdb

from common.comparison_result import ComparisonType, Difference, Severity
from common.comparison_rules import ComparisonRules


class StorageError(RuntimeError):
    """A persistent storage operation failed."""


class RecordSide(StrEnum):
    """Input file a stored record belongs to."""

    FILE_A = "A"
    FILE_B = "B"


@dataclass(frozen=True)
class StoredRecord:
    """A record fetched from persistent storage."""

    record_id: int
    side: RecordSide
    record_key: list[list[Any]] | None
    payload: dict[str, Any]


@dataclass(frozen=True)
class PersistResult:
    """Outcome of persisting a bounded stream of findings."""

    inserted: int
    total_persisted: int
    truncated: bool


def _json_default(value: Any) -> str:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    raise TypeError(f"Value of type {type(value).__name__} is not JSON serializable")


def _serialize_json(value: Any) -> str:
    return json.dumps(
        value,
        default=_json_default,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def _resolve_record_key(record: Mapping[str, Any], field: str) -> str | None:
    if field in record:
        return field
    attribute_field = field if field.startswith("@") else f"@{field}"
    return attribute_field if attribute_field in record else None


class DuckDBStore:
    """Store streamed records and findings in a job-scoped DuckDB database."""

    def __init__(
        self,
        database_path: str | Path,
        *,
        job_id: UUID | None = None,
        max_memory_mb: int = 512,
        duckdb_threads: int = 4,
        temp_directory: str | Path | None = None,
        cleanup_temp_directory: bool = False,
        max_total_differences: int = 1_000_000,
        batch_size: int = 50_000,
    ) -> None:
        if max_total_differences < 0:
            raise ValueError("max_total_differences must be zero or greater")
        if batch_size < 1:
            raise ValueError("batch_size must be greater than zero")
        if max_memory_mb < 1:
            raise ValueError("max_memory_mb must be greater than zero")
        if duckdb_threads < 1:
            raise ValueError("duckdb_threads must be greater than zero")

        self.database_path = Path(database_path)
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        self.temp_directory = (
            Path(temp_directory)
            if temp_directory is not None
            else self.database_path.parent / f"{self.database_path.stem}_tmp"
        )
        self.temp_directory.mkdir(parents=True, exist_ok=True)
        self.max_total_differences = max_total_differences
        self.max_memory_mb = max_memory_mb
        self.duckdb_threads = duckdb_threads
        self.cleanup_temp_directory = cleanup_temp_directory
        self.batch_size = batch_size
        self._lock = threading.RLock()
        self._connection: duckdb.DuckDBPyConnection | None = None

        try:
            self._connection = duckdb.connect(
                str(self.database_path),
                config={
                    "memory_limit": f"{max_memory_mb}MiB",
                    "threads": str(duckdb_threads),
                    "preserve_insertion_order": "false",
                    "temp_directory": str(self.temp_directory),
                },
            )
            self._initialize_schema()
            stored_job_id = self._get_metadata("job_id")
            if stored_job_id is None:
                stored_job_id = str(job_id or uuid4())
                self._set_metadata("job_id", stored_job_id)
            elif job_id is not None and stored_job_id != str(job_id):
                raise ValueError("The database already belongs to a different comparison job")
            self.job_id = UUID(stored_job_id)
            self._difference_count = self.count_differences()
            self._truncated = self._get_metadata("truncated") == "true"
        except (duckdb.Error, OSError) as exc:
            self._close_after_initialization_failure()
            if self.cleanup_temp_directory:
                try:
                    shutil.rmtree(self.temp_directory)
                except FileNotFoundError:
                    pass
                except OSError as cleanup_exc:
                    raise StorageError(
                        f"Could not initialize DuckDB storage or clean up its temporary "
                        f"directory: {cleanup_exc}"
                    ) from exc
            raise StorageError(
                "Could not initialize DuckDB storage; check database and temporary-directory "
                "permissions and free disk space."
            ) from exc
        except ValueError:
            self._close_after_initialization_failure()
            if self.cleanup_temp_directory:
                try:
                    shutil.rmtree(self.temp_directory)
                except FileNotFoundError:
                    pass
            raise

    def _initialize_schema(self) -> None:
        connection = self._require_connection()
        connection.execute("CREATE SEQUENCE IF NOT EXISTS record_id_sequence")
        connection.execute("CREATE SEQUENCE IF NOT EXISTS difference_id_sequence")
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS store_metadata (
                key VARCHAR PRIMARY KEY,
                value VARCHAR NOT NULL
            )
            """
        )
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS comparison_records (
                record_id BIGINT NOT NULL DEFAULT nextval('record_id_sequence'),
                side VARCHAR NOT NULL CHECK (side IN ('A', 'B')),
                record_key_text VARCHAR,
                row_hash VARCHAR NOT NULL
            )
            """
        )
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS comparison_record_payloads (
                record_id BIGINT NOT NULL,
                payload JSON NOT NULL,
                comparison_payload JSON
            )
            """
        )
        self._migrate_wide_comparison_records()
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS comparison_differences (
                difference_id BIGINT PRIMARY KEY DEFAULT nextval('difference_id_sequence'),
                payload JSON NOT NULL
            )
            """
        )
        connection.execute("CREATE SEQUENCE IF NOT EXISTS field_record_id_sequence")
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS field_comparison_records (
                record_id BIGINT NOT NULL DEFAULT nextval('field_record_id_sequence'),
                side VARCHAR NOT NULL CHECK (side IN ('A', 'B')),
                record_key_text VARCHAR NOT NULL,
                row_hash VARCHAR NOT NULL
            )
            """
        )
        connection.execute(
            "ALTER TABLE field_comparison_records ADD COLUMN IF NOT EXISTS row_hash VARCHAR"
        )
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS field_comparison_values (
                side VARCHAR NOT NULL CHECK (side IN ('A', 'B')),
                record_id BIGINT NOT NULL,
                field_name VARCHAR NOT NULL,
                field_position INTEGER NOT NULL,
                field_value VARCHAR NOT NULL,
                comparison_value VARCHAR NOT NULL,
                data_type VARCHAR NOT NULL,
                source_type VARCHAR NOT NULL
            )
            """
        )
        self._migrate_wide_field_comparison_records()

    def _migrate_wide_comparison_records(self) -> None:
        connection = self._require_connection()
        columns = {
            str(row[1])
            for row in connection.execute("PRAGMA table_info('comparison_records')").fetchall()
        }
        if "payload" not in columns:
            return

        connection.execute("BEGIN TRANSACTION")
        try:
            connection.execute(
                """
                CREATE TABLE comparison_records_narrow (
                    record_id BIGINT NOT NULL,
                    side VARCHAR NOT NULL CHECK (side IN ('A', 'B')),
                    record_key_text VARCHAR,
                    row_hash VARCHAR NOT NULL
                )
                """
            )
            connection.execute(
                """
                INSERT INTO comparison_records_narrow
                    (record_id, side, record_key_text, row_hash)
                SELECT record_id, side,
                    coalesce(record_key_text, CAST(record_key AS VARCHAR)),
                    sha256(CAST(coalesce(comparison_payload, payload) AS VARCHAR))
                FROM comparison_records
                """
            )
            connection.execute(
                """
                INSERT INTO comparison_record_payloads (record_id, payload, comparison_payload)
                SELECT record_id, payload, comparison_payload
                FROM comparison_records
                """
            )
            connection.execute("DROP TABLE comparison_records")
            connection.execute("ALTER TABLE comparison_records_narrow RENAME TO comparison_records")
            connection.execute("COMMIT")
        except Exception:
            connection.execute("ROLLBACK")
            raise

    def _migrate_wide_field_comparison_records(self) -> None:
        connection = self._require_connection()
        columns = {
            str(row[1])
            for row in connection.execute(
                "PRAGMA table_info('field_comparison_records')"
            ).fetchall()
        }
        if "field_order" not in columns and "payload" not in columns:
            return

        connection.execute("BEGIN TRANSACTION")
        try:
            connection.execute(
                """
                CREATE TABLE field_comparison_records_narrow (
                    record_id BIGINT NOT NULL,
                    side VARCHAR NOT NULL CHECK (side IN ('A', 'B')),
                    record_key_text VARCHAR NOT NULL,
                    row_hash VARCHAR NOT NULL
                )
                """
            )
            connection.execute(
                """
                INSERT INTO field_comparison_records_narrow
                    (record_id, side, record_key_text, row_hash)
                SELECT record_id, side, record_key_text, coalesce(row_hash, '')
                FROM field_comparison_records
                """
            )
            connection.execute("DROP TABLE field_comparison_records")
            connection.execute(
                "ALTER TABLE field_comparison_records_narrow RENAME TO field_comparison_records"
            )
            connection.execute("COMMIT")
        except Exception:
            connection.execute("ROLLBACK")
            raise

    def _require_connection(self) -> duckdb.DuckDBPyConnection:
        if self._connection is None:
            raise StorageError("DuckDB storage is closed")
        return self._connection

    def _get_metadata(self, key: str) -> str | None:
        row = (
            self._require_connection()
            .execute("SELECT value FROM store_metadata WHERE key = ?", [key])
            .fetchone()
        )
        return None if row is None else str(row[0])

    def _set_metadata(self, key: str, value: str) -> None:
        self._require_connection().execute(
            """
            INSERT INTO store_metadata (key, value) VALUES (?, ?)
            ON CONFLICT (key) DO UPDATE SET value = excluded.value
            """,
            [key, value],
        )

    def _close_after_initialization_failure(self) -> None:
        if self._connection is not None:
            self._connection.close()
            self._connection = None

    @property
    def truncated(self) -> bool:
        """Whether the configured persisted-finding limit stopped the job."""
        return self._truncated

    def insert_records(
        self,
        side: RecordSide,
        records: Iterable[Mapping[str, Any]],
        *,
        key_fields: Sequence[str] = (),
        trim_keys: bool = False,
        key_case_sensitive: bool = True,
        comparison_transform: Callable[[Mapping[str, Any]], Mapping[str, Any]] | None = None,
        cancellation_check: Callable[[], None] | None = None,
    ) -> int:
        """Persist a record stream in bounded batches and return its row count."""
        if not isinstance(side, RecordSide):
            raise ValueError("side must be a RecordSide value")
        inserted = 0
        batch: list[tuple[str, str | None, str, str, str | None]] = []

        with self._lock:
            self._require_connection()
            try:
                for record in records:
                    if cancellation_check is not None:
                        cancellation_check()
                    missing_keys = [
                        field for field in key_fields if _resolve_record_key(record, field) is None
                    ]
                    if missing_keys:
                        raise ValueError(f"Record is missing key fields: {', '.join(missing_keys)}")
                    key = None
                    comparison_record = dict(record)
                    if key_fields:
                        key = []
                        for field in key_fields:
                            resolved_field = _resolve_record_key(record, field)
                            if resolved_field is None:
                                raise ValueError(
                                    f"Record is missing key fields: {', '.join(key_fields)}"
                                )
                            value = record[resolved_field]
                            if trim_keys or not key_case_sensitive:
                                value = str(value)
                                if trim_keys:
                                    value = value.strip()
                                if not key_case_sensitive:
                                    value = value.casefold()
                            key.append([field, value])
                            comparison_record[field] = value
                    if comparison_transform is not None:
                        comparison_record = dict(comparison_transform(comparison_record))
                    key_text = None if key is None else _serialize_json(key)
                    payload_json = _serialize_json(record)
                    comparison_payload_json = (
                        None if comparison_record == record else _serialize_json(comparison_record)
                    )
                    row_hash = hashlib.sha256(
                        (comparison_payload_json or payload_json).encode("utf-8")
                    ).hexdigest()
                    batch.append(
                        (
                            side.value,
                            key_text,
                            row_hash,
                            payload_json,
                            comparison_payload_json,
                        )
                    )
                    if len(batch) >= self.batch_size:
                        self._insert_record_batch(batch)
                        inserted += len(batch)
                        batch.clear()
                if batch:
                    self._insert_record_batch(batch)
                    inserted += len(batch)
            except (duckdb.Error, OSError) as exc:
                raise StorageError(
                    "Could not persist records to DuckDB; check free disk space and storage "
                    "permissions."
                ) from exc
        return inserted

    def reset_field_records(self) -> None:
        """Clear any prior field-comparison input for this job-scoped store."""
        with self._lock:
            try:
                connection = self._require_connection()
                connection.execute("DELETE FROM field_comparison_values")
                connection.execute("DELETE FROM field_comparison_records")
            except duckdb.Error as exc:
                raise StorageError("Could not reset field-comparison records.") from exc

    def insert_field_records(
        self,
        side: RecordSide,
        records: Iterable[object],
        *,
        key_fields: Sequence[str],
        trim_keys: bool = False,
        key_case_sensitive: bool = True,
        cancellation_check: Callable[[], None] | None = None,
    ) -> int:
        """Persist parser field values and type metadata in bounded batches."""
        if not isinstance(side, RecordSide):
            raise ValueError("side must be a RecordSide value")
        if not key_fields:
            raise ValueError("At least one record key field must be configured")

        inserted = 0
        record_batch: list[tuple[int, str, str, str, str]] = []
        value_batch: list[tuple[str, int, str, int, str, str, str, str]] = []
        with self._lock:
            connection = self._require_connection()
            try:
                next_id_row = connection.execute(
                    "SELECT coalesce(max(record_id), 0) + 1 FROM field_comparison_records"
                ).fetchone()
                if next_id_row is None:
                    raise StorageError("Could not allocate a field record identifier.")
                next_record_id = int(next_id_row[0])
                for record in records:
                    if cancellation_check is not None:
                        cancellation_check()
                    fields = getattr(record, "fields", None)
                    if not isinstance(fields, Mapping):
                        raise TypeError("Field records must expose a fields mapping")
                    missing_keys = [
                        field for field in key_fields if _resolve_record_key(fields, field) is None
                    ]
                    if missing_keys:
                        raise ValueError(f"Record is missing key fields: {', '.join(missing_keys)}")
                    key: list[list[str]] = []
                    for field in key_fields:
                        resolved_field = _resolve_record_key(fields, field)
                        if resolved_field is None:
                            raise ValueError(
                                f"Record is missing key fields: {', '.join(key_fields)}"
                            )
                        typed_value = fields[resolved_field]
                        value = str(typed_value.value)
                        if trim_keys:
                            value = value.strip()
                        if not key_case_sensitive:
                            value = value.casefold()
                        key.append([field, value])
                    key_json = _serialize_json(key)
                    record_id = next_record_id
                    next_record_id += 1
                    hash_parts = []
                    for position, (name, typed_value) in enumerate(fields.items()):
                        hash_parts.append([name, typed_value.value, typed_value.data_type])
                        value_batch.append(
                            (
                                side.value,
                                record_id,
                                name,
                                position,
                                typed_value.value,
                                typed_value.comparison_value,
                                typed_value.data_type,
                                typed_value.source_type,
                            )
                        )
                    row_hash = hashlib.sha256(
                        _serialize_json(hash_parts).encode("utf-8")
                    ).hexdigest()
                    record_batch.append((record_id, side.value, key_json, row_hash))
                    inserted += 1
                    if len(record_batch) >= self.batch_size:
                        self._insert_field_record_batch(record_batch, value_batch)
                        record_batch.clear()
                        value_batch.clear()
                if record_batch:
                    self._insert_field_record_batch(record_batch, value_batch)
            except (duckdb.Error, OSError) as exc:
                raise StorageError(
                    "Could not persist field records to DuckDB; check free disk space and "
                    "storage permissions."
                ) from exc
        return inserted

    def _insert_field_record_batch(
        self,
        record_batch: list[tuple[int, str, str, str, str]],
        value_batch: list[tuple[str, int, str, int, str, str, str, str]],
    ) -> None:
        connection = self._require_connection()
        connection.execute("BEGIN TRANSACTION")
        try:
            record_appender = connection.appender(
                "field_comparison_records",
                columns=[
                    "record_id",
                    "side",
                    "record_key",
                    "record_key_text",
                    "row_hash",
                ],
            )
            record_appender.append_rows(record_batch)
            record_appender.flush()
            value_appender = connection.appender(
                "field_comparison_values",
                columns=[
                    "side",
                    "record_id",
                    "field_name",
                    "field_position",
                    "field_value",
                    "comparison_value",
                    "data_type",
                    "source_type",
                ],
            )
            value_appender.append_rows(value_batch)
            value_appender.flush()
            connection.execute("COMMIT")
        except duckdb.Error:
            connection.execute("ROLLBACK")
            raise

    def create_field_record_indexes(self) -> None:
        """Retained as a compatibility no-op; DuckDB joins do not need ART indexes."""

    def iter_field_comparison_differences(
        self,
        *,
        comparison_rules: ComparisonRules | None = None,
        severity: Severity = Severity.ERROR,
        cancellation_check: Callable[[], None] | None = None,
        batch_size: int = 1_000,
    ) -> Iterator[Difference]:
        """Yield schema and typed-value findings from DuckDB in bounded batches."""
        if batch_size < 1:
            raise ValueError("batch_size must be greater than zero")
        rules = comparison_rules
        with self._lock:
            connection = self._require_connection()
            try:
                schemas: dict[str, dict[str, int]] = {"A": {}, "B": {}}
                schema_cursor = connection.execute(
                    """
                    SELECT side, field_name, min(field_position) AS field_position
                    FROM field_comparison_values
                    GROUP BY side, field_name
                    ORDER BY side, field_position
                    """
                )
                while rows := schema_cursor.fetchmany(batch_size):
                    if cancellation_check is not None:
                        cancellation_check()
                    for side, field_name, field_position in rows:
                        schemas[str(side)][str(field_name)] = int(field_position)

                fields_a = schemas["A"]
                fields_b = schemas["B"]
                ignored = {
                    name
                    for name in fields_a.keys() | fields_b.keys()
                    if rules is not None and rules.is_ignored(name)
                }
                removed = sorted(
                    (name, position) for name, position in fields_a.items() if name not in fields_b
                )
                added = sorted(
                    (name, position) for name, position in fields_b.items() if name not in fields_a
                )
                added_by_position = {position: name for name, position in added}
                paired_added: set[str] = set()
                paired_removed: set[str] = set()
                for old_name, position in removed:
                    new_name = added_by_position.get(position)
                    if new_name is None or old_name in ignored or new_name in ignored:
                        continue
                    paired_removed.add(old_name)
                    paired_added.add(new_name)
                    yield Difference(
                        comparison_type=ComparisonType.FIELD,
                        location=f"schema.position[{position}]",
                        message=f"Field renamed from {old_name!r} to {new_name!r}",
                        severity=severity,
                        value_a={"field": old_name, "position": position},
                        value_b={"field": new_name, "position": position},
                    )
                for name, position in removed:
                    if name not in paired_removed and name not in ignored:
                        yield Difference(
                            comparison_type=ComparisonType.FIELD,
                            location=f"schema.{name}",
                            message=f"Field {name!r} was removed from file B",
                            severity=severity,
                            value_a={"field": name, "position": position},
                            value_b=None,
                        )
                for name, position in added:
                    if name not in paired_added and name not in ignored:
                        yield Difference(
                            comparison_type=ComparisonType.FIELD,
                            location=f"schema.{name}",
                            message=f"Field {name!r} was added in file B",
                            severity=severity,
                            value_a=None,
                            value_b={"field": name, "position": position},
                        )
                for name in sorted(fields_a.keys() & fields_b.keys()):
                    if name not in ignored and fields_a[name] != fields_b[name]:
                        yield Difference(
                            comparison_type=ComparisonType.FIELD,
                            location=f"schema.{name}",
                            message=(
                                f"Field {name!r} moved from column {fields_a[name] + 1} "
                                f"to column {fields_b[name] + 1}"
                            ),
                            severity=severity,
                            value_a={"field": name, "position": fields_a[name]},
                            value_b={"field": name, "position": fields_b[name]},
                        )

                comparable_fields = sorted((fields_a.keys() & fields_b.keys()) - ignored)
                if not comparable_fields:
                    return

                placeholders = ", ".join("?" for _ in comparable_fields)
                parameters: list[object] = [*comparable_fields, *comparable_fields]
                limit_clause = ""
                if self.max_total_differences:
                    limit_clause = "LIMIT ?"
                    parameters.append(max(1, self.max_total_differences - self._difference_count))
                connection.execute("DROP TABLE IF EXISTS field_changed_record_pairs")
                connection.execute(
                    """
                    CREATE TEMP TABLE field_changed_record_pairs AS
                    WITH key_counts AS (
                        SELECT side, record_key_text, count(*) AS record_count
                        FROM field_comparison_records
                        GROUP BY side, record_key_text
                    ),
                    unique_a AS (
                        SELECT r.record_key_text, r.record_id, r.row_hash
                        FROM field_comparison_records r
                        JOIN key_counts c USING (side, record_key_text)
                        WHERE r.side = 'A' AND c.record_count = 1
                    ),
                    unique_b AS (
                        SELECT r.record_key_text, r.record_id, r.row_hash
                        FROM field_comparison_records r
                        JOIN key_counts c USING (side, record_key_text)
                        WHERE r.side = 'B' AND c.record_count = 1
                    )
                    SELECT
                        a.record_key_text,
                        a.record_id AS record_a,
                        b.record_id AS record_b
                    FROM unique_a a
                    INNER JOIN unique_b b USING (record_key_text)
                    WHERE a.row_hash IS DISTINCT FROM b.row_hash
                    """
                )
                cursor = connection.execute(
                    f"""
                    WITH a_values AS (
                        SELECT
                            p.record_key_text,
                            v.field_name,
                            v.field_value,
                            v.comparison_value,
                            v.data_type,
                            v.source_type
                        FROM field_changed_record_pairs p
                        JOIN field_comparison_values v
                          ON v.side = 'A' AND v.record_id = p.record_a
                        WHERE v.field_name IN ({placeholders})
                    ),
                    b_values AS (
                        SELECT
                            p.record_key_text,
                            v.field_name,
                            v.field_value,
                            v.comparison_value,
                            v.data_type,
                            v.source_type
                        FROM field_changed_record_pairs p
                        JOIN field_comparison_values v
                          ON v.side = 'B' AND v.record_id = p.record_b
                        WHERE v.field_name IN ({placeholders})
                    )
                    SELECT
                        coalesce(a.record_key_text, b.record_key_text) AS record_key_text,
                        coalesce(a.field_name, b.field_name) AS field_name,
                        a.field_value AS value_a,
                        b.field_value AS value_b,
                        a.data_type AS type_a,
                        b.data_type AS type_b,
                        a.source_type AS source_a,
                        b.source_type AS source_b
                    FROM a_values a
                    FULL OUTER JOIN b_values b
                      ON a.record_key_text = b.record_key_text
                     AND a.field_name = b.field_name
                    ORDER BY record_key_text, field_name
                    {limit_clause}
                    """,
                    parameters,
                )
                try:
                    while rows := cursor.fetchmany(batch_size):
                        if cancellation_check is not None:
                            cancellation_check()
                        for (
                            key_text,
                            field_name,
                            value_a,
                            value_b,
                            type_a,
                            type_b,
                            source_a,
                            source_b,
                        ) in rows:
                            if rules is not None and type_a is not None and type_b is not None:
                                is_date_format_difference = rules.is_date_format_difference(
                                    str(value_a), str(value_b)
                                )
                                if is_date_format_difference:
                                    yield Difference(
                                        comparison_type=ComparisonType.FIELD,
                                        location=(
                                            f"key={_serialize_json(json.loads(key_text))} "
                                            f"field={field_name}"
                                        ),
                                        message=f"Date format differs for field {field_name!r}",
                                        severity=severity,
                                        value_a=value_a,
                                        value_b=value_b,
                                    )
                                    if rules.option(str(field_name), "treat_equal_dates_as_same"):
                                        continue
                                if rules.equal_values(
                                    str(field_name),
                                    str(value_a),
                                    str(value_b),
                                    type_a=str(type_a),
                                    type_b=str(type_b),
                                ):
                                    continue
                            key = json.loads(key_text)
                            yield Difference(
                                comparison_type=ComparisonType.FIELD,
                                location=f"key={_serialize_json(key)} field={field_name}",
                                message=f"Field {field_name!r} differs in value or data type",
                                severity=severity,
                                value_a=None
                                if type_a is None
                                else {
                                    "value": value_a,
                                    "data_type": type_a,
                                    "source_type": source_a,
                                },
                                value_b=None
                                if type_b is None
                                else {
                                    "value": value_b,
                                    "data_type": type_b,
                                    "source_type": source_b,
                                },
                            )
                finally:
                    connection.execute("DROP TABLE IF EXISTS field_changed_record_pairs")
            except duckdb.Error as exc:
                raise StorageError("Could not compare field values in DuckDB.") from exc

    def iter_record_comparison_differences(
        self,
        *,
        cancellation_check: Callable[[], None] | None = None,
        comparison_rules: ComparisonRules | None = None,
        batch_size: int = 1_000,
    ) -> Iterator[Difference]:
        """Yield SQL-joined differences, including order-insensitive duplicate-group checks."""
        if batch_size < 1:
            raise ValueError("batch_size must be greater than zero")

        with self._lock:
            connection = self._require_connection()
            try:
                connection.execute("DROP TABLE IF EXISTS record_comparison_findings")
                limit_clause = ""
                if self.max_total_differences:
                    remaining = self.max_total_differences - self._difference_count
                    limit_clause = f"LIMIT {max(1, remaining)}"
                connection.execute(
                    f"""
                    CREATE TEMP TABLE record_comparison_findings AS
                    WITH key_counts AS (
                        SELECT side, record_key_text, count(*) AS record_count
                        FROM comparison_records
                        WHERE record_key_text IS NOT NULL
                        GROUP BY side, record_key_text
                    ),
                    duplicate_keys AS (
                        SELECT record_key_text
                        FROM key_counts
                        WHERE record_count > 1
                    ),
                    unique_a AS (
                        SELECT r.record_id, r.record_key_text, r.row_hash
                        FROM comparison_records r
                        JOIN key_counts c USING (side, record_key_text)
                        WHERE r.side = 'A' AND c.record_count = 1
                    ),
                    unique_b AS (
                        SELECT r.record_id, r.record_key_text, r.row_hash
                        FROM comparison_records r
                        JOIN key_counts c USING (side, record_key_text)
                        WHERE r.side = 'B' AND c.record_count = 1
                    ),
                    duplicate_hash_counts AS (
                        SELECT
                            r.side,
                            r.record_key_text,
                            r.row_hash,
                            count(*) AS record_count,
                            min(r.record_id) AS record_id
                        FROM comparison_records r
                        JOIN duplicate_keys d USING (record_key_text)
                        GROUP BY r.side, r.record_key_text, r.row_hash
                    ),
                    duplicate_hash_findings AS (
                        SELECT
                            coalesce(a.record_key_text, b.record_key_text) AS record_key_text,
                            a.record_id AS record_a,
                            b.record_id AS record_b,
                            coalesce(a.record_count, 0) AS count_a,
                            coalesce(b.record_count, 0) AS count_b
                        FROM (
                            SELECT record_key_text, row_hash, record_count, record_id
                            FROM duplicate_hash_counts WHERE side = 'A'
                        ) a
                        FULL OUTER JOIN (
                            SELECT record_key_text, row_hash, record_count, record_id
                            FROM duplicate_hash_counts WHERE side = 'B'
                        ) b USING (record_key_text, row_hash)
                        WHERE a.record_count IS NULL OR b.record_count IS NULL
                    ),
                    record_findings AS (
                        SELECT
                            CASE
                                WHEN a.record_id IS NULL THEN 'insert'
                                WHEN b.record_id IS NULL THEN 'delete'
                                ELSE 'update'
                            END AS comparison_type,
                            coalesce(a.record_key_text, b.record_key_text) AS record_key_text,
                            a.record_id AS record_a,
                            b.record_id AS record_b
                        FROM unique_a a
                        FULL OUTER JOIN unique_b b
                          ON a.record_key_text = b.record_key_text
                        WHERE a.record_id IS NULL
                           OR b.record_id IS NULL
                           OR a.row_hash IS DISTINCT FROM b.row_hash
                    )
                    SELECT
                        'duplicate_key' AS comparison_type,
                        record_key_text,
                        side,
                        record_count,
                        NULL::BIGINT AS record_a,
                        NULL::BIGINT AS record_b,
                        NULL::BIGINT AS count_a,
                        NULL::BIGINT AS count_b,
                        'duplicate_warning' AS detail
                    FROM key_counts
                    WHERE record_count > 1
                    UNION ALL
                    SELECT
                        'duplicate_key',
                        record_key_text,
                        'A vs B',
                        NULL::BIGINT,
                        NULL::BIGINT,
                        NULL::BIGINT,
                        coalesce(sum(record_count) FILTER (WHERE side = 'A'), 0),
                        coalesce(sum(record_count) FILTER (WHERE side = 'B'), 0),
                        'group_size'
                    FROM key_counts
                    WHERE record_key_text IN (SELECT record_key_text FROM duplicate_keys)
                    GROUP BY record_key_text
                    HAVING coalesce(sum(record_count) FILTER (WHERE side = 'A'), 0)
                        != coalesce(sum(record_count) FILTER (WHERE side = 'B'), 0)
                    UNION ALL
                    SELECT
                        'duplicate_key',
                        record_key_text,
                        'A vs B',
                        NULL::BIGINT,
                        record_a,
                        record_b,
                        count_a,
                        count_b,
                        'record_mismatch'
                    FROM duplicate_hash_findings
                    UNION ALL
                    SELECT
                        comparison_type,
                        record_key_text,
                        NULL::VARCHAR,
                        NULL::BIGINT,
                        record_a,
                        record_b,
                        NULL::BIGINT,
                        NULL::BIGINT,
                        'record'
                    FROM record_findings
                    ORDER BY comparison_type, record_key_text, side, detail
                    {limit_clause}
                    """
                )
                offset = 0
                while True:
                    if cancellation_check is not None:
                        cancellation_check()
                    rows = connection.execute(
                        """
                        SELECT
                            comparison_type, record_key_text, side, record_count,
                            record_a, record_b, count_a, count_b, detail
                        FROM record_comparison_findings
                        ORDER BY comparison_type, record_key_text, side, detail
                        LIMIT ? OFFSET ?
                        """,
                        [batch_size, offset],
                    ).fetchall()
                    if not rows:
                        break
                    offset += len(rows)
                    record_ids = {
                        int(record_id)
                        for row in rows
                        for record_id in (row[4], row[5])
                        if record_id is not None
                    }
                    payloads: dict[int, Any] = {}
                    if record_ids:
                        placeholders = ", ".join("?" for _ in record_ids)
                        payload_rows = connection.execute(
                            f"""
                            SELECT record_id, payload
                            FROM comparison_record_payloads
                            WHERE record_id IN ({placeholders})
                            """,
                            list(record_ids),
                        ).fetchall()
                        payloads = {
                            int(record_id): (
                                json.loads(payload) if isinstance(payload, str) else payload
                            )
                            for record_id, payload in payload_rows
                        }
                    for (
                        comparison_type,
                        record_key_text,
                        side,
                        record_count,
                        record_a,
                        record_b,
                        count_a,
                        count_b,
                        detail,
                    ) in rows:
                        if cancellation_check is not None:
                            cancellation_check()
                        key = json.loads(record_key_text)
                        key_text = _serialize_json(key)
                        if comparison_type == ComparisonType.DUPLICATE_KEY.value:
                            if detail == "duplicate_warning":
                                message = (
                                    f"Duplicate record key appears {record_count} times in "
                                    f"file {side}."
                                )
                                severity = Severity.WARNING
                                value_a = {"key": key, "count": record_count}
                                value_b = None
                            elif detail == "group_size":
                                message = (
                                    f"Duplicate-key group size differs: file A has {count_a}, "
                                    f"file B has {count_b}."
                                )
                                severity = Severity.ERROR
                                value_a = {"record_count": count_a}
                                value_b = {"record_count": count_b}
                            else:
                                message = (
                                    "Duplicate-key record set differs "
                                    "(compared order-insensitively)."
                                )
                                severity = Severity.ERROR
                                value_a = (
                                    None
                                    if record_a is None
                                    else {
                                        "record_value": payloads[int(record_a)],
                                        "count": count_a,
                                    }
                                )
                                value_b = (
                                    None
                                    if record_b is None
                                    else {
                                        "record_value": payloads[int(record_b)],
                                        "count": count_b,
                                    }
                                )
                            yield Difference(
                                comparison_type=ComparisonType.DUPLICATE_KEY,
                                location=f"side={side} key={key_text}",
                                message=message,
                                severity=severity,
                                value_a=value_a,
                                value_b=value_b,
                            )
                            continue
                        category = ComparisonType(comparison_type)
                        value_a = None if record_a is None else payloads[int(record_a)]
                        value_b = None if record_b is None else payloads[int(record_b)]
                        if (
                            category is ComparisonType.UPDATE
                            and comparison_rules is not None
                            and comparison_rules.records_equal(value_a, value_b)
                        ):
                            continue
                        message = {
                            ComparisonType.INSERT: "Record exists only in file B",
                            ComparisonType.UPDATE: "Record fields differ",
                            ComparisonType.DELETE: "Record exists only in file A",
                        }[category]
                        yield Difference(
                            comparison_type=category,
                            location=f"key={key_text}",
                            message=message,
                            value_a=value_a,
                            value_b=value_b,
                        )
            except duckdb.Error as exc:
                raise StorageError("Could not compare stored records in DuckDB.") from exc
            finally:
                connection.execute("DROP TABLE IF EXISTS record_comparison_findings")

    def _insert_record_batch(
        self, batch: list[tuple[str, str | None, str | None, str, str, str | None]]
    ) -> None:
        connection = self._require_connection()
        connection.execute("BEGIN TRANSACTION")
        try:
            record_ids = [
                int(row[0])
                for row in connection.execute(
                    "SELECT nextval('record_id_sequence') FROM range(?)", [len(batch)]
                ).fetchall()
            ]
            record_appender = connection.appender(
                "comparison_records",
                columns=[
                    "record_id",
                    "side",
                    "record_key",
                    "record_key_text",
                    "row_hash",
                ],
            )
            record_appender.append_rows(
                [
                    (record_id, side, record_key, record_key_text, row_hash)
                    for record_id, (
                        side,
                        record_key,
                        record_key_text,
                        row_hash,
                        _payload,
                        _comparison_payload,
                    ) in zip(record_ids, batch, strict=True)
                ]
            )
            record_appender.flush()
            payload_appender = connection.appender(
                "comparison_record_payloads",
                columns=["record_id", "payload", "comparison_payload"],
            )
            payload_appender.append_rows(
                [
                    (record_id, payload, comparison_payload)
                    for record_id, (
                        _side,
                        _record_key,
                        _record_key_text,
                        _row_hash,
                        payload,
                        comparison_payload,
                    ) in zip(record_ids, batch, strict=True)
                ]
            )
            payload_appender.flush()
            connection.execute("COMMIT")
        except Exception:
            connection.execute("ROLLBACK")
            raise

    def insert_csv_file(
        self,
        side: RecordSide,
        csv_path: str | Path,
        *,
        key_fields: Sequence[str] = (),
    ) -> int:
        """Ingest a CSV file with DuckDB's native streaming CSV reader."""
        if not isinstance(side, RecordSide):
            raise ValueError("side must be a RecordSide value")
        path = Path(csv_path).resolve()
        if not path.is_file():
            raise FileNotFoundError(path)

        with self._lock:
            connection = self._require_connection()
            try:
                describe = connection.execute(
                    """
                    DESCRIBE SELECT * FROM read_csv(
                        ?, header = true, all_varchar = true, auto_detect = true
                    )
                    """,
                    [str(path)],
                )
                columns = [str(row[0]) for row in describe.fetchall()]
                if not columns:
                    raise ValueError(f"{path.name} has no CSV columns")
                missing_keys = [field for field in key_fields if field not in columns]
                if missing_keys:
                    raise ValueError(f"CSV is missing key fields: {', '.join(missing_keys)}")

                def quote_identifier(identifier: str) -> str:
                    return '"' + identifier.replace('"', '""') + '"'

                def quote_literal(value: str) -> str:
                    return "'" + value.replace("'", "''") + "'"

                if key_fields:
                    key_parts = ", ".join(
                        f"json_array({quote_literal(field)}, "
                        f"CAST({quote_identifier(field)} AS VARCHAR))"
                        for field in key_fields
                    )
                    key_json = f"json_array({key_parts})"
                else:
                    key_json = "NULL::JSON"
                payload_parts = ", ".join(
                    f"{quote_identifier(field)} := {quote_identifier(field)}" for field in columns
                )
                payload_json = f"to_json(struct_pack({payload_parts}))"
                force_not_null = "[" + ", ".join(quote_literal(column) for column in columns) + "]"
                before_count = self.count_records(side)
                connection.execute("BEGIN TRANSACTION")
                try:
                    connection.execute(
                        f"""
                        CREATE TEMP TABLE csv_record_staging AS
                        SELECT nextval('record_id_sequence') AS record_id,
                            ?::VARCHAR AS side,
                            {key_json} AS record_key,
                            CAST({key_json} AS VARCHAR) AS record_key_text,
                            {payload_json} AS payload,
                            sha256(CAST({payload_json} AS VARCHAR)) AS row_hash
                        FROM read_csv(
                            ?, header = true, all_varchar = true, auto_detect = true,
                            force_not_null = {force_not_null}
                        )
                        """,
                        [side.value, str(path)],
                    )
                    connection.execute(
                        """
                        INSERT INTO comparison_records
                            (record_id, side, record_key, record_key_text, row_hash)
                        SELECT record_id, side, record_key, record_key_text, row_hash
                        FROM csv_record_staging
                        """
                    )
                    connection.execute(
                        """
                        INSERT INTO comparison_record_payloads (record_id, payload)
                        SELECT record_id, payload FROM csv_record_staging
                        """
                    )
                    connection.execute("DROP TABLE csv_record_staging")
                    connection.execute("COMMIT")
                except Exception:
                    connection.execute("ROLLBACK")
                    raise
                return self.count_records(side) - before_count
            except (duckdb.Error, OSError) as exc:
                raise StorageError(
                    f"Could not ingest CSV file {path.name} with DuckDB; check its format, "
                    "permissions, and available disk space."
                ) from exc

    def count_records(self, side: RecordSide | None = None) -> int:
        """Return the number of records stored, optionally for one input side."""
        with self._lock:
            try:
                if side is None:
                    row = (
                        self._require_connection()
                        .execute("SELECT count(*) FROM comparison_records")
                        .fetchone()
                    )
                else:
                    row = (
                        self._require_connection()
                        .execute(
                            "SELECT count(*) FROM comparison_records WHERE side = ?",
                            [side.value],
                        )
                        .fetchone()
                    )
            except duckdb.Error as exc:
                raise StorageError("Could not count stored records.") from exc
        return int(row[0])

    def iter_records(
        self, side: RecordSide | None = None, *, batch_size: int = 1_000
    ) -> Iterator[StoredRecord]:
        """Yield stored records in bounded batches."""
        if batch_size < 1:
            raise ValueError("batch_size must be greater than zero")

        with self._lock:
            try:
                connection = self._require_connection()
                if side is None:
                    cursor = connection.execute(
                        """
                        SELECT r.record_id, r.side, r.record_key, p.payload
                        FROM comparison_records r
                        JOIN comparison_record_payloads p USING (record_id)
                        ORDER BY r.record_id
                        """
                    )
                else:
                    cursor = connection.execute(
                        """
                        SELECT r.record_id, r.side, r.record_key, p.payload
                        FROM comparison_records r
                        JOIN comparison_record_payloads p USING (record_id)
                        WHERE r.side = ? ORDER BY r.record_id
                        """,
                        [side.value],
                    )
                while rows := cursor.fetchmany(batch_size):
                    for record_id, row_side, record_key, payload in rows:
                        yield StoredRecord(
                            record_id=record_id,
                            side=RecordSide(row_side),
                            record_key=None if record_key is None else json.loads(record_key),
                            payload=json.loads(payload),
                        )
            except duckdb.Error as exc:
                raise StorageError("Could not read stored records.") from exc

    def insert_differences(self, differences: Iterable[Difference]) -> PersistResult:
        """Persist findings in bounded batches until the configured limit is met."""
        inserted = 0
        batch: list[tuple[str]] = []

        with self._lock:
            self._require_connection()
            try:
                for difference in differences:
                    if self._truncated or (
                        self.max_total_differences > 0
                        and self._difference_count >= self.max_total_differences
                    ):
                        self._mark_truncated()
                        break
                    batch.append((_serialize_json(difference.model_dump(mode="json")),))
                    if len(batch) >= self._allowed_batch_size():
                        self._insert_difference_batch(batch)
                        inserted += len(batch)
                        self._difference_count += len(batch)
                        batch.clear()
                        if self._at_difference_limit():
                            self._mark_truncated()
                            break
                if batch:
                    self._insert_difference_batch(batch)
                    inserted += len(batch)
                    self._difference_count += len(batch)
                    if self._at_difference_limit():
                        self._mark_truncated()
            except (duckdb.Error, OSError) as exc:
                raise StorageError(
                    "Could not persist comparison findings to DuckDB; check free disk space "
                    "and storage permissions."
                ) from exc

        return PersistResult(
            inserted=inserted,
            total_persisted=self._difference_count,
            truncated=self._truncated,
        )

    def _allowed_batch_size(self) -> int:
        if self.max_total_differences == 0:
            return self.batch_size
        remaining = self.max_total_differences - self._difference_count
        return min(self.batch_size, remaining)

    def _at_difference_limit(self) -> bool:
        return (
            self.max_total_differences > 0 and self._difference_count >= self.max_total_differences
        )

    def _mark_truncated(self) -> None:
        self._truncated = True
        self._set_metadata("truncated", "true")

    def _insert_difference_batch(self, batch: list[tuple[str]]) -> None:
        connection = self._require_connection()
        connection.execute("BEGIN TRANSACTION")
        try:
            connection.executemany(
                "INSERT INTO comparison_differences (payload) VALUES (?::JSON)", batch
            )
            connection.execute("COMMIT")
        except duckdb.Error:
            connection.execute("ROLLBACK")
            raise

    def count_differences(self, comparison_type: ComparisonType | None = None) -> int:
        """Return persisted finding count, optionally by comparison category."""
        with self._lock:
            try:
                connection = self._require_connection()
                if comparison_type is None:
                    row = connection.execute(
                        "SELECT count(*) FROM comparison_differences"
                    ).fetchone()
                else:
                    row = connection.execute(
                        """
                        SELECT count(*)
                        FROM comparison_differences
                        WHERE json_extract_string(payload, '$.comparison_type') = ?
                        """,
                        [comparison_type.value],
                    ).fetchone()
            except duckdb.Error as exc:
                raise StorageError("Could not count stored findings.") from exc
        return int(row[0])

    def iter_differences(
        self,
        *,
        batch_size: int = 1_000,
        comparison_type: ComparisonType | None = None,
        offset: int = 0,
        limit: int | None = None,
    ) -> Iterator[Difference]:
        """Yield findings in bounded batches, optionally for a page or category."""
        if batch_size < 1:
            raise ValueError("batch_size must be greater than zero")
        if offset < 0 or (limit is not None and limit < 0):
            raise ValueError("offset and limit must be zero or greater")

        with self._lock:
            try:
                connection = self._require_connection()
                query = "SELECT payload FROM comparison_differences"
                parameters: list[Any] = []
                if comparison_type is not None:
                    query += " WHERE json_extract_string(payload, '$.comparison_type') = ?"
                    parameters.append(comparison_type.value)
                query += " ORDER BY difference_id"
                if limit is not None:
                    query += " LIMIT ?"
                    parameters.append(limit)
                if offset:
                    query += " OFFSET ?"
                    parameters.append(offset)
                cursor = connection.execute(query, parameters)
                while rows := cursor.fetchmany(batch_size):
                    for (payload,) in rows:
                        yield Difference.model_validate_json(payload)
            except duckdb.Error as exc:
                raise StorageError("Could not read stored findings.") from exc

    def iter_differences_with_ids(
        self,
        *,
        comparison_type: ComparisonType | None = None,
        offset: int = 0,
        limit: int = 1_000,
    ) -> Iterator[tuple[int, Difference]]:
        """Yield stable persisted finding IDs with a bounded page of findings."""
        if offset < 0 or limit < 0:
            raise ValueError("offset and limit must be zero or greater")
        if limit > 10_000:
            raise ValueError("finding page limit must not exceed 10000")

        with self._lock:
            try:
                connection = self._require_connection()
                query = "SELECT difference_id, payload FROM comparison_differences"
                parameters: list[Any] = []
                if comparison_type is not None:
                    query += " WHERE json_extract_string(payload, '$.comparison_type') = ?"
                    parameters.append(comparison_type.value)
                query += " ORDER BY difference_id"
                query += " LIMIT ?"
                parameters.append(limit)
                if offset:
                    query += " OFFSET ?"
                    parameters.append(offset)
                for difference_id, payload in connection.execute(query, parameters).fetchall():
                    yield int(difference_id), Difference.model_validate_json(payload)
            except duckdb.Error as exc:
                raise StorageError("Could not read stored findings.") from exc

    def close(self) -> None:
        """Close the connection and optionally remove this job's DuckDB spill directory."""
        with self._lock:
            close_error: duckdb.Error | None = None
            if self._connection is not None:
                try:
                    self._connection.close()
                except duckdb.Error as exc:
                    close_error = exc
                finally:
                    self._connection = None
            if self.cleanup_temp_directory:
                try:
                    shutil.rmtree(self.temp_directory)
                except FileNotFoundError:
                    pass
                except OSError as exc:
                    raise StorageError("Could not remove the DuckDB temporary directory.") from exc
            if close_error is not None:
                raise StorageError("Could not close DuckDB storage cleanly.") from close_error

    def __enter__(self) -> DuckDBStore:
        return self

    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> None:
        self.close()
