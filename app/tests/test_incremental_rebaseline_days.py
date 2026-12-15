"""Tests for the ``incremental_rebaseline_days`` admin setting (whole days, default 7, 1-365)."""

from unittest.mock import create_autospec

import pytest
from pydantic import ValidationError

from databricks_labs_dqx_app.backend.routes.v1.config import (
    IncrementalRebaselineDaysIn,
    get_incremental_rebaseline_days,
    save_incremental_rebaseline_days,
)
from databricks_labs_dqx_app.backend.services.app_settings_service import AppSettingsService
from databricks_labs_dqx_app.backend.services.incremental_planner import INCREMENTAL_REBASELINE_DAYS_DEFAULT


@pytest.fixture
def svc(sql_executor_mock):
    return AppSettingsService(sql_executor_mock), sql_executor_mock


@pytest.mark.parametrize(
    "stored, expected",
    [
        ([], INCREMENTAL_REBASELINE_DAYS_DEFAULT),
        ([("3",)], 3),
        ([("0",)], INCREMENTAL_REBASELINE_DAYS_DEFAULT),
        ([("-2",)], INCREMENTAL_REBASELINE_DAYS_DEFAULT),
        ([("weekly",)], INCREMENTAL_REBASELINE_DAYS_DEFAULT),
    ],
)
def test_get_reads_the_stored_days_or_the_default(svc, stored, expected):
    s, sql = svc
    sql.query.return_value = stored
    assert s.get_incremental_rebaseline_days() == expected


def test_save_persists_the_days_under_its_key(svc):
    s, sql = svc
    assert s.save_incremental_rebaseline_days(14) == 14
    kwargs = sql.upsert.call_args.kwargs
    assert kwargs["key_cols"]["setting_key"] == "incremental_rebaseline_days"
    assert kwargs["value_cols"]["setting_value"] == "14"


@pytest.mark.parametrize("value", [0, 366])
def test_request_rejects_values_outside_the_range(value):
    with pytest.raises(ValidationError):
        IncrementalRebaselineDaysIn(incremental_rebaseline_days=value)


def test_routes_read_and_save_the_setting():
    settings = create_autospec(AppSettingsService, instance=True)
    settings.get_incremental_rebaseline_days.return_value = 10
    out = get_incremental_rebaseline_days(settings)
    assert (out.incremental_rebaseline_days, out.incremental_rebaseline_days_default) == (
        10,
        INCREMENTAL_REBASELINE_DAYS_DEFAULT,
    )
    save_incremental_rebaseline_days(IncrementalRebaselineDaysIn(incremental_rebaseline_days=10), settings, "a@x")
    settings.save_incremental_rebaseline_days.assert_called_once_with(10, user_email="a@x")
