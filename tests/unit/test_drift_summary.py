from unittest.mock import create_autospec

from pyspark.sql import DataFrame

from databricks.labs.dqx.anomaly.drift import DriftResult, compute_drift_score, format_drift_summary


def _drift_result(drift_detected: bool, drifted_columns=None, column_scores=None) -> DriftResult:
    return DriftResult(
        drift_detected=drift_detected,
        drift_score=4.0,
        drifted_columns=drifted_columns or [],
        column_scores=column_scores or {},
        recommendation="",
        sample_size=10_000,
    )


def test_format_drift_summary_returns_none_when_no_result():
    assert format_drift_summary(None) == "none"


def test_format_drift_summary_returns_none_when_drift_not_detected():
    assert format_drift_summary(_drift_result(drift_detected=False)) == "none"


def test_format_drift_summary_lists_drifted_columns_with_scores():
    result = _drift_result(
        drift_detected=True,
        drifted_columns=["amount", "quantity"],
        column_scores={"amount": 4.12, "quantity": 3.55},
    )
    assert format_drift_summary(result) == "drift detected: amount=4.12; quantity=3.55"


def test_format_drift_summary_excludes_redacted_columns():
    result = _drift_result(
        drift_detected=True,
        drifted_columns=["salary", "amount"],
        column_scores={"salary": 4.12, "amount": 3.55},
    )

    summary = format_drift_summary(result, redact_columns=["salary"])

    assert "salary" not in summary
    assert summary == "drift detected: amount=3.55"


def test_format_drift_summary_collapses_to_count_when_all_redacted():
    result = _drift_result(
        drift_detected=True,
        drifted_columns=["salary", "ssn"],
        column_scores={"salary": 4.12, "ssn": 3.55},
    )

    summary = format_drift_summary(result, redact_columns=["salary", "ssn"])

    assert "salary" not in summary
    assert "ssn" not in summary
    assert summary == "drift detected (2 features)"


def test_format_drift_summary_handles_empty_redact_iterable():
    result = _drift_result(
        drift_detected=True,
        drifted_columns=["amount"],
        column_scores={"amount": 4.12},
    )
    assert format_drift_summary(result, redact_columns=[]) == "drift detected: amount=4.12"


def test_compute_drift_score_detects_variability_added_to_constant_baseline():
    df = create_autospec(DataFrame)
    df.count.return_value = 1200
    df.dtypes = [("value", "double")]
    df.select.return_value.first.return_value = {"mean_value": 100.0, "std_value": 40.0}

    baseline_stats = {"value": {"mean": 100.0, "std": 0.0}}

    result = compute_drift_score(df, ["value"], baseline_stats, threshold=3.0)

    assert result.column_scores["value"] == 3.0
    assert result.drift_detected
    assert result.drifted_columns == ["value"]

    custom_threshold_result = compute_drift_score(df, ["value"], baseline_stats, threshold=5.0)

    assert custom_threshold_result.column_scores["value"] == 5.0
    assert custom_threshold_result.drift_detected
    assert custom_threshold_result.drifted_columns == ["value"]


def test_compute_drift_score_keeps_constant_baseline_without_variability():
    df = create_autospec(DataFrame)
    df.count.return_value = 1200
    df.dtypes = [("value", "double")]
    df.select.return_value.first.return_value = {"mean_value": 100.0, "std_value": 0.0}

    baseline_stats = {"value": {"mean": 100.0, "std": 0.0}}

    result = compute_drift_score(df, ["value"], baseline_stats, threshold=3.0)

    assert result.column_scores["value"] == 0.0
    assert not result.drift_detected
    assert result.drifted_columns == []


def test_compute_drift_score_keeps_constant_baseline_when_current_std_is_unavailable():
    df = create_autospec(DataFrame)
    df.count.return_value = 1200
    df.dtypes = [("value", "double")]
    df.select.return_value.first.return_value = {"mean_value": 100.0, "std_value": None}

    baseline_stats = {"value": {"mean": 100.0, "std": 0.0}}

    result = compute_drift_score(df, ["value"], baseline_stats, threshold=3.0)

    assert result.column_scores["value"] == 0.0
    assert not result.drift_detected
    assert result.drifted_columns == []


def test_format_drift_summary_accepts_arbitrary_iterable():
    result = _drift_result(
        drift_detected=True,
        drifted_columns=["salary", "amount"],
        column_scores={"salary": 4.12, "amount": 3.55},
    )

    summary = format_drift_summary(result, redact_columns=(c for c in ("salary",)))

    assert "salary" not in summary
    assert summary == "drift detected: amount=3.55"
