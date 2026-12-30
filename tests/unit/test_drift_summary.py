import math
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


def _drift_against_constant_baseline(
    current_mean: float, current_std: float | None, threshold: float = 3.0, baseline_mean: float = 100.0
) -> DriftResult:
    """Drift of one column whose training values were all *baseline_mean* (standard deviation 0)."""
    df = create_autospec(DataFrame)
    df.count.return_value = 1200
    df.dtypes = [("value", "double")]
    df.select.return_value.first.return_value = {"mean_value": current_mean, "std_value": current_std}
    return compute_drift_score(df, ["value"], {"value": {"mean": baseline_mean, "std": 0.0}}, threshold=threshold)


def test_compute_drift_score_detects_variability_added_to_constant_baseline():
    result = _drift_against_constant_baseline(current_mean=100.0, current_std=40.0)

    assert result.column_scores["value"] == 3.0
    assert result.drift_detected
    assert result.drifted_columns == ["value"]

    custom_threshold_result = _drift_against_constant_baseline(current_mean=100.0, current_std=40.0, threshold=5.0)

    assert custom_threshold_result.column_scores["value"] == 5.0
    assert custom_threshold_result.drift_detected
    assert custom_threshold_result.drifted_columns == ["value"]


def test_compute_drift_score_keeps_mean_shift_magnitude_when_constant_baseline_gains_variance():
    result = _drift_against_constant_baseline(current_mean=150.0, current_std=40.0)

    # 0.7 * |150 - 100|: the threshold is a floor, not a replacement for the mean-shift term
    assert result.column_scores["value"] == 35.0
    assert result.drift_score == 35.0
    assert result.drifted_columns == ["value"]


def test_compute_drift_score_detects_constant_baseline_moving_to_another_constant():
    result = _drift_against_constant_baseline(current_mean=2.0, current_std=0.0, baseline_mean=1.0)

    assert result.column_scores["value"] == 3.0
    assert result.drift_detected
    assert result.drifted_columns == ["value"]


def test_compute_drift_score_keeps_constant_baseline_without_variability():
    result = _drift_against_constant_baseline(current_mean=100.0, current_std=0.0)

    assert result.column_scores["value"] == 0.0
    assert not result.drift_detected
    assert not result.drifted_columns


def test_compute_drift_score_ignores_rounding_difference_in_constant_baseline_mean():
    # The same constant averaged over different row counts can differ in its last bit
    baseline_mean = 0.1
    current_mean = math.nextafter(baseline_mean, 1.0)
    assert current_mean != baseline_mean

    result = _drift_against_constant_baseline(current_mean=current_mean, current_std=0.0, baseline_mean=baseline_mean)

    assert result.column_scores["value"] == 0.0
    assert not result.drift_detected
    assert not result.drifted_columns


def test_compute_drift_score_keeps_constant_baseline_when_current_std_is_unavailable():
    result = _drift_against_constant_baseline(current_mean=100.0, current_std=None)

    assert result.column_scores["value"] == 0.0
    assert not result.drift_detected
    assert not result.drifted_columns


def test_format_drift_summary_accepts_arbitrary_iterable():
    result = _drift_result(
        drift_detected=True,
        drifted_columns=["salary", "amount"],
        column_scores={"salary": 4.12, "amount": 3.55},
    )

    summary = format_drift_summary(result, redact_columns=(c for c in ("salary",)))

    assert "salary" not in summary
    assert summary == "drift detected: amount=3.55"
