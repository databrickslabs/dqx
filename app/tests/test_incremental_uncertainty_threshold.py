"""Tests for the ``incremental_uncertainty_threshold`` admin setting (percent, default 1, 0-50)."""

from unittest.mock import create_autospec

import pytest
from pydantic import ValidationError

from databricks_labs_dqx_app.backend.routes.v1.config import (
    IncrementalUncertaintyThresholdIn,
    get_incremental_uncertainty_threshold,
    save_incremental_uncertainty_threshold,
)
from databricks_labs_dqx_app.backend.services.app_settings_service import AppSettingsService
from databricks_labs_dqx_app.backend.services.incremental_planner import (
    INCREMENTAL_UNCERTAINTY_THRESHOLD_DEFAULT,
    INCREMENTAL_UNCERTAINTY_THRESHOLD_MAX,
)


@pytest.fixture
def svc(sql_executor_mock):
    return AppSettingsService(sql_executor_mock), sql_executor_mock


@pytest.mark.parametrize(
    "stored, expected",
    [
        ([], INCREMENTAL_UNCERTAINTY_THRESHOLD_DEFAULT),
        ([("2.5",)], 2.5),
        ([("0",)], 0.0),
        ([("50",)], 50.0),
        ([("lots",)], INCREMENTAL_UNCERTAINTY_THRESHOLD_DEFAULT),
        ([("-1",)], INCREMENTAL_UNCERTAINTY_THRESHOLD_DEFAULT),
        ([("75",)], INCREMENTAL_UNCERTAINTY_THRESHOLD_DEFAULT),
    ],
)
def test_get_reads_the_stored_percent_or_the_default(svc, stored, expected):
    s, sql = svc
    sql.query.return_value = stored
    assert s.get_incremental_uncertainty_threshold() == expected


def test_save_persists_the_percent_under_its_key(svc):
    s, sql = svc
    assert s.save_incremental_uncertainty_threshold(5) == 5.0
    kwargs = sql.upsert.call_args.kwargs
    assert kwargs["key_cols"]["setting_key"] == "incremental_uncertainty_threshold"
    assert kwargs["value_cols"]["setting_value"] == "5.0"


def test_default_is_one_percent():
    assert INCREMENTAL_UNCERTAINTY_THRESHOLD_DEFAULT == 1.0


@pytest.mark.parametrize("value", [0, 0.5, INCREMENTAL_UNCERTAINTY_THRESHOLD_MAX])
def test_request_accepts_the_allowed_range(value):
    assert (
        IncrementalUncertaintyThresholdIn(incremental_uncertainty_threshold=value).incremental_uncertainty_threshold
        == value
    )


@pytest.mark.parametrize("value", [-0.1, INCREMENTAL_UNCERTAINTY_THRESHOLD_MAX + 0.1])
def test_request_rejects_values_outside_the_range(value):
    with pytest.raises(ValidationError):
        IncrementalUncertaintyThresholdIn(incremental_uncertainty_threshold=value)


def test_routes_read_and_save_the_setting():
    settings = create_autospec(AppSettingsService, instance=True)
    settings.get_incremental_uncertainty_threshold.return_value = 3.0
    out = get_incremental_uncertainty_threshold(settings)
    assert out.incremental_uncertainty_threshold == 3.0
    assert out.incremental_uncertainty_threshold_default == INCREMENTAL_UNCERTAINTY_THRESHOLD_DEFAULT
    assert out.incremental_uncertainty_threshold_max == INCREMENTAL_UNCERTAINTY_THRESHOLD_MAX
    save_incremental_uncertainty_threshold(
        IncrementalUncertaintyThresholdIn(incremental_uncertainty_threshold=3), settings, "admin@example.com"
    )
    settings.save_incremental_uncertainty_threshold.assert_called_once_with(3.0, user_email="admin@example.com")
