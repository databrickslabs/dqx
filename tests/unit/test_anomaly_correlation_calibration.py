"""The correlation profile calibrates its severity on held-out rows when there are enough of them."""

from unittest.mock import create_autospec

import numpy as np
from pyspark.sql import DataFrame

from databricks.labs.dqx.anomaly.correlation_detector import MahalanobisDetector
from databricks.labs.dqx.anomaly.training_strategies import MIN_HELD_OUT_CALIBRATION_ROWS, calibration_frame


def _frame_with_rows(count: int) -> DataFrame:
    df = create_autospec(DataFrame)
    df.limit.return_value.count.return_value = count
    return df


def test_enough_held_out_rows_calibrate_on_the_held_out_rows() -> None:
    train_df, val_df = _frame_with_rows(400), _frame_with_rows(MIN_HELD_OUT_CALIBRATION_ROWS)
    assert calibration_frame(train_df, val_df) is val_df


def test_too_few_held_out_rows_calibrate_on_the_training_rows() -> None:
    train_df, val_df = _frame_with_rows(400), _frame_with_rows(MIN_HELD_OUT_CALIBRATION_ROWS - 1)
    assert calibration_frame(train_df, val_df) is train_df


def test_no_held_out_rows_calibrate_on_the_training_rows() -> None:
    # train_ratio = 1.0 leaves no validation split at all.
    train_df, val_df = _frame_with_rows(400), _frame_with_rows(0)
    assert calibration_frame(train_df, val_df) is train_df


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
