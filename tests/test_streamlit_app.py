from __future__ import annotations

import json
from pathlib import Path
from uuid import uuid4

import pandas as pd
import pyarrow as pa
from streamlit.testing.v1 import AppTest

from common.comparison_config import Strictness
from common.comparison_result import ComparisonType, Difference
from jobs.runner import ComparisonJobRunner, JobStatus
from ui.app import (
    _COMPARISON_LEVEL_OPTIONS,
    _comparison_config,
    _export_callable,
    _findings_table_rows,
    _load_findings_page,
    _record_summary_value,
)


def test_ui_config_applies_selected_levels_and_preset() -> None:
    config = _comparison_config(
        ["Raw bytes", "Records", "Reconciliation"],
        "lenient",
        record_key=" id, account ",
        currency_field="currency",
        amount_field="amount",
    )

    assert config.levels.raw is True
    assert config.levels.records is True
    assert config.levels.schema_comparison is False
    assert config.levels.metadata is False
    assert config.strictness is Strictness.LENIENT
    assert config.null_equals_empty is True
    assert config.record_key == ["id", "account"]
    assert config.reconciliation_rules.currency_field == "currency"
    assert config.reconciliation_rules.amount_field == "amount"


def test_ui_config_accepts_optional_work_directory(tmp_path) -> None:
    work_directory = tmp_path / "work"

    config = _comparison_config(
        ["Raw bytes"],
        "strict",
        work_directory=str(work_directory),
    )

    assert config.work_directory == work_directory


def test_ui_exposes_all_comparison_levels_and_record_keys_as_xml_attributes() -> None:
    assert _COMPARISON_LEVEL_OPTIONS == (
        "Raw bytes",
        "Metadata",
        "XML structure",
        "Records",
        "Fields",
        "Financial",
        "Reconciliation",
    )

    config = _comparison_config(["Records", "Fields"], "strict", record_key="id")
    assert config.levels.records is True
    assert config.levels.fields is True
    assert config.record_key == ["id"]


def test_record_summary_says_not_run_when_record_level_is_disabled() -> None:
    summary = {
        "records_selected": False,
        "inserted": 0,
        "updated": 0,
        "deleted": 0,
    }

    assert _record_summary_value(summary, "inserted") == "not run"
    assert _record_summary_value(summary, "updated") == "not run"
    assert _record_summary_value(summary, "deleted") == "not run"


def test_findings_table_rows_convert_mixed_values_to_arrow_compatible_strings() -> None:
    findings = [
        (
            1,
            Difference(
                comparison_type=ComparisonType.RAW,
                location="byte=1",
                message="raw value",
                value_a="raw bytes",
                value_b=None,
            ),
        ),
        (
            2,
            Difference(
                comparison_type=ComparisonType.FIELD,
                location="key=1 field=value",
                message="field differs",
                value_a={"z": "café", "a": 1},
                value_b=["changed", {"enabled": True}],
            ),
        ),
        (
            3,
            Difference(
                comparison_type=ComparisonType.UPDATE,
                location="key=2",
                message="record differs",
                value_a=7,
                value_b="scalar",
            ),
        ),
    ]

    rows = _findings_table_rows(findings)
    table = pa.Table.from_pandas(pd.DataFrame(rows), preserve_index=False)

    assert rows[0]["A"] == "raw bytes"
    assert rows[0]["B"] == ""
    assert rows[1]["A"] == json.dumps(
        {"z": "café", "a": 1},
        ensure_ascii=False,
        sort_keys=True,
    )
    assert rows[1]["B"] == json.dumps(
        ["changed", {"enabled": True}],
        ensure_ascii=False,
        sort_keys=True,
    )
    assert rows[2]["A"] == "7"
    assert rows[2]["B"] == "scalar"
    assert table.num_rows == len(findings)


def test_findings_preview_loads_only_the_requested_page() -> None:
    class PagedStore:
        def __init__(self) -> None:
            self.request: tuple[ComparisonType | None, int, int] | None = None

        def iter_differences_with_ids(
            self,
            *,
            comparison_type: ComparisonType | None,
            offset: int,
            limit: int,
        ):
            self.request = (comparison_type, offset, limit)
            return iter(())

    store = PagedStore()

    assert (
        _load_findings_page(
            store,
            comparison_type=ComparisonType.FIELD,
            page=2,
        )
        == []
    )
    assert store.request == (ComparisonType.FIELD, 50, 50)


def test_deferred_exports_work_from_a_finished_job_after_rerun(tmp_path, monkeypatch) -> None:
    runner = ComparisonJobRunner(tmp_path / "jobs", max_workers=1)
    monkeypatch.setattr("ui.app._runner", lambda: runner)
    job_id = runner.submit(
        lambda context: context.store.insert_differences(
            [
                Difference(
                    comparison_type=ComparisonType.RAW,
                    location="byte=1",
                    message="changed",
                )
            ]
        )
    )
    try:
        snapshot = runner.wait(job_id, timeout=5)
        assert snapshot.status is JobStatus.COMPLETED

        csv_data = _export_callable(job_id, "csv", None)()
        jsonl_data = _export_callable(job_id, "jsonl", "AI-generated")()

        assert isinstance(csv_data, str)
        assert "finding_id,comparison_type" in csv_data
        assert "changed" in csv_data
        assert isinstance(jsonl_data, str)
        assert '"record_type":"comparison"' in jsonl_data
        assert '"explanation_label":"AI-generated"' in jsonl_data
        assert '"message":"changed"' in jsonl_data
    finally:
        runner.shutdown()


def test_clear_old_results_sidebar_button_requires_confirmation(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("FILE_COMPARE_WORK_DIR", str(tmp_path))
    monkeypatch.setenv("FILE_COMPARE_RESULT_RETENTION_HOURS", "0")
    result_path = tmp_path / f"{uuid4()}.duckdb"
    unknown_path = tmp_path / "keep-this.txt"
    result_path.write_bytes(b"result database")
    unknown_path.write_bytes(b"unrelated")
    app_path = Path(__file__).resolve().parents[1] / "src" / "ui" / "app.py"

    app = AppTest.from_file(str(app_path), default_timeout=10).run()

    assert not app.exception
    assert app.get_by_key("clear_old_results").disabled
    assert result_path.exists()

    app.get_by_key("confirm_clear_finished_results").set_value(True).run()
    app.get_by_key("clear_old_results").click().run()

    assert not result_path.exists()
    assert unknown_path.exists()
    assert any("Removed 1 result(s)" in item.value for item in app.success)
