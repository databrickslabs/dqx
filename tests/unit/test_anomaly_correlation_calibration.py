"""The correlation profile calibrates its severity on held-out rows when there are enough of them."""

from unittest.mock import create_autospec

import numpy as np
from pyspark.sql import DataFrame

from databricks.labs.dqx.anomaly.correlation_detector import MahalanobisDetector
from databricks.labs.dqx.anomaly.training_strategies import calibrate_correlation_severity
from databricks.labs.dqx.anomaly.types import ScoreCalibration


def _frame_with_rows(count: int) -> DataFrame:
    df = create_autospec(DataFrame)
    df.limit.return_value.count.return_value = count
    return df


def _calibrator(results: dict[int, ScoreCalibration], seen: list[int]):
    """A fake calibration keyed by the frame's row count, recording which frames were calibrated."""

    def calibrate(frame: DataFrame) -> ScoreCalibration:
        rows = frame.limit(100).count()
        seen.append(rows)
        return results[rows]

    return calibrate


TRAIN = ScoreCalibration({"p95": 1.0}, {"g1": {"p95": 1.5}}, ("g1", "g2"))
HELD_OUT = ScoreCalibration({"p95": 2.0}, {}, ("g1",))


def test_an_ungrouped_model_with_100_held_out_rows_calibrates_on_them() -> None:
    seen: list[int] = []
    calibration = calibrate_correlation_severity(
        _calibrator({400: TRAIN, 100: HELD_OUT}, seen), _frame_with_rows(400), _frame_with_rows(100), grouped=False
    )
    assert calibration == HELD_OUT
    assert seen == [100]


def test_99_held_out_rows_are_too_few_and_the_training_rows_are_used() -> None:
    seen: list[int] = []
    calibration = calibrate_correlation_severity(
        _calibrator({400: TRAIN, 99: HELD_OUT}, seen), _frame_with_rows(400), _frame_with_rows(99), grouped=False
    )
    assert calibration == TRAIN
    assert seen == [400]


def test_no_held_out_rows_calibrate_on_the_training_rows() -> None:
    # train_ratio = 1.0 leaves no validation split at all.
    calibration = calibrate_correlation_severity(
        _calibrator({400: TRAIN}, []), _frame_with_rows(400), _frame_with_rows(0), grouped=False
    )
    assert calibration == TRAIN


def test_a_grouped_model_takes_global_knots_held_out_and_group_knots_from_training() -> None:
    """Groups need 30 rows of their own; the held-out fifth would leave most groups below that."""
    calibration = calibrate_correlation_severity(
        _calibrator({400: TRAIN, 100: HELD_OUT}, []), _frame_with_rows(400), _frame_with_rows(100), grouped=True
    )
    assert calibration == ScoreCalibration({"p95": 2.0}, {"g1": {"p95": 1.5}}, ("g1", "g2"))


def test_held_out_calibration_keeps_the_alert_rate_near_the_threshold_budget() -> None:
    """Why held-out rows: the 95th-percentile distance of the fitted rows sits below that of new rows.

    100 training rows of 10 Gaussian features, a p95 cut from 100 held-out rows, and 20,000 new rows from
    the same distribution. The in-sample cut flags far more than 5% of the new rows; the held-out cut
    stays near 5%.
    """
    rng = np.random.default_rng(7)
    train, held_out, new = rng.normal(size=(100, 10)), rng.normal(size=(100, 10)), rng.normal(size=(20_000, 10))
    detector = MahalanobisDetector().fit(train)
    # score_samples is higher for more normal rows, so the anomalous tail is the low end.
    new_scores = detector.score_samples(new)
    in_sample_cut = np.quantile(detector.score_samples(train), 0.05)
    held_out_cut = np.quantile(detector.score_samples(held_out), 0.05)
    in_sample_rate = float(np.mean(new_scores <= in_sample_cut))
    held_out_rate = float(np.mean(new_scores <= held_out_cut))
    assert in_sample_rate > 0.10
    assert 0.02 <= held_out_rate <= 0.09
