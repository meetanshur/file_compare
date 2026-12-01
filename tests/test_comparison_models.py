import json
from decimal import Decimal

import pytest
from pydantic import ValidationError

from common.comparison_config import (
    RESULT_RETENTION_ENV,
    ComparisonConfig,
    ReconciliationRules,
    Strictness,
    WhitespaceMode,
    load_comparison_config,
    resolve_result_retention_hours,
)
from common.comparison_result import (
    ComparisonResult,
    ComparisonSummary,
    ComparisonType,
    Difference,
    Severity,
)


def test_load_yaml_config(tmp_path) -> None:
    config_path = tmp_path / "comparison.yaml"
    config_path.write_text(
        'record_key: [id]\nnumeric_tolerance: "0.05"\nwhitespace: trim\nstrictness: lenient\n'
        "result_retention_hours: 12\n"
        "reconciliation_rules:\n  currency_field: currency\n  amount_field: amount\n",
        encoding="utf-8",
    )

    config = load_comparison_config(config_path)

    assert config.record_key == ["id"]
    assert config.numeric_tolerance == Decimal("0.05")
    assert config.whitespace is WhitespaceMode.TRIM
    assert config.strictness is Strictness.LENIENT
    assert config.result_retention_hours == 12
    assert config.reconciliation_rules.currency_field == "currency"
    assert config.reconciliation_rules.amount_field == "amount"


def test_load_json_config(tmp_path) -> None:
    config_path = tmp_path / "comparison.json"
    config_path.write_text(
        json.dumps({"levels": {"raw": False, "schema": False}, "ignore_fields": ["timestamp"]}),
        encoding="utf-8",
    )

    config = load_comparison_config(config_path)

    assert config.levels.raw is False
    assert config.levels.schema_comparison is False
    assert config.levels.records is True
    assert config.ignore_fields == ["timestamp"]


def test_comparison_config_loads_work_directory_from_file(tmp_path) -> None:
    config_path = tmp_path / "comparison.json"
    work_directory = tmp_path / "comparison-work"
    config_path.write_text(
        json.dumps({"work_directory": str(work_directory)}),
        encoding="utf-8",
    )

    config = load_comparison_config(config_path)

    assert config.work_directory == work_directory


def test_config_rejects_negative_tolerance_and_unknown_fields() -> None:
    with pytest.raises(ValidationError):
        ComparisonConfig(numeric_tolerance=Decimal("-0.01"))
    with pytest.raises(ValidationError):
        ComparisonConfig(max_memory_mb=0)
    with pytest.raises(ValidationError):
        ComparisonConfig(result_retention_hours=-1)
    with pytest.raises(ValidationError):
        ComparisonConfig(unexpected_option=True)
    with pytest.raises(ValidationError):
        ReconciliationRules(amount_field="amount")


def test_result_retention_hours_defaults_and_environment_override(monkeypatch) -> None:
    config = ComparisonConfig()
    assert config.result_retention_hours == 24

    monkeypatch.setenv(RESULT_RETENTION_ENV, "")
    assert resolve_result_retention_hours(config.result_retention_hours) == 24

    monkeypatch.setenv(RESULT_RETENTION_ENV, "0")
    assert resolve_result_retention_hours(config.result_retention_hours) == 0

    monkeypatch.setenv(RESULT_RETENTION_ENV, "-1")
    with pytest.raises(ValueError, match=RESULT_RETENTION_ENV):
        resolve_result_retention_hours(config.result_retention_hours)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("max_total_differences", -1),
        ("duckdb_threads", 0),
    ],
)
def test_config_rejects_invalid_comparison_limits(field: str, value: int) -> None:
    with pytest.raises(ValidationError):
        ComparisonConfig(**{field: value})


def test_result_models_represent_findings_and_aggregate_counts() -> None:
    finding = Difference(
        comparison_type=ComparisonType.UPDATE,
        location="row 3.amount",
        message="Values differ",
        severity=Severity.ERROR,
        value_a=Decimal("10.00"),
        value_b=Decimal("11.00"),
    )
    result = ComparisonResult(
        summary=ComparisonSummary(total_differences=1, updated=1),
    )

    assert finding.value_a == Decimal("10.00")
    assert result.summary.total_differences == 1
    assert result.comparison_id
