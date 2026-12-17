"""Timestamp limits are read in the Spark session time zone, not the Python client's (#1711)."""

import os
from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone

import pytest
from pyspark.sql import Column

from databricks.labs.dqx.check_funcs import (
    is_data_fresh,
    is_in_list,
    is_in_range,
    is_not_greater_than,
    is_not_less_than,
)
from tests.conftest import apply_tz

# Timestamps at 11:59:59, 12:00:00 and 16:00:00 UTC (as instants) or wall-clock time (as TIMESTAMP_NTZ), around a
# 12:00:00 limit: only the first is below it. The DATE column holds 2024-01-01 in every row.
_TIMESTAMPS_AROUND_NOON_SQL = (
    "SELECT * FROM VALUES "
    "(1, TIMESTAMP_LTZ'2024-01-01 11:59:59+00:00', TIMESTAMP_NTZ'2024-01-01 11:59:59', DATE'2024-01-01'), "
    "(2, TIMESTAMP_LTZ'2024-01-01 12:00:00+00:00', TIMESTAMP_NTZ'2024-01-01 12:00:00', DATE'2024-01-01'), "
    "(3, TIMESTAMP_LTZ'2024-01-01 16:00:00+00:00', TIMESTAMP_NTZ'2024-01-01 16:00:00', DATE'2024-01-01') "
    "AS t(id, ts, ts_ntz, d)"
)


@pytest.fixture
def new_york_client(set_utc_timezone):
    """Sets the Python client's time zone to New York (as on a laptop over Databricks Connect) for the test."""
    original = os.environ.get("TZ")
    apply_tz("America/New_York")
    yield
    apply_tz(original)


def _flagged_ids(spark, condition: Callable[[], Column], session_time_zone: str = "UTC") -> list[int]:
    """Returns the ids flagged by the check *condition* builds, with the session time zone set to *session_time_zone*.

    *condition* is called after the session time zone is set, so the check is built as it would be in a run.
    """
    original = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", session_time_zone)
        rows = spark.sql(_TIMESTAMPS_AROUND_NOON_SQL).select("id", condition().alias("r")).collect()
    finally:
        spark.conf.set("spark.sql.session.timeZone", original)
    return sorted(row["id"] for row in rows if row["r"] is not None)


@pytest.mark.parametrize("limit", ["2024-01-01T12:00:00", datetime(2024, 1, 1, 12, 0, 0)])
def test_timestamp_limit_does_not_depend_on_the_client_time_zone(spark, new_york_client, limit):
    """A timestamp limit without an offset is read in the Spark session time zone, not the Python client's.

    The client is in New York and the session in UTC, so the limit is still 12:00 UTC and only the 11:59:59 row is
    flagged.
    """
    assert _flagged_ids(spark, lambda: is_not_less_than("ts", limit)) == [1]


@pytest.mark.parametrize(
    "condition, expected_ids",
    [
        # Two limits: rows outside 12:00 to 15:00 UTC are flagged.
        (lambda: is_in_range("ts", "2024-01-01T12:00:00", datetime(2024, 1, 1, 15, 0, 0)), [1, 3]),
        # A datetime in a list of allowed values: rows other than 12:00 UTC are flagged.
        (lambda: is_in_list("ts", [datetime(2024, 1, 1, 12, 0, 0)]), [1, 3]),
        # A base timestamp: rows more than 60 minutes before 13:30 UTC are flagged.
        (lambda: is_data_fresh("ts", 60, base_timestamp="2024-01-01T13:30:00"), [1, 2]),
        # A DATE column against a timestamp limit at its own midnight: not below it.
        (lambda: is_not_less_than("d", "2024-01-01T00:00:00"), []),
    ],
)
def test_other_checks_with_timestamp_limits_do_not_depend_on_the_client_time_zone(
    spark, new_york_client, condition, expected_ids
):
    """Every check that takes a timestamp limit reads it in the session time zone (UTC here), not New York."""
    assert _flagged_ids(spark, condition) == expected_ids


@pytest.mark.parametrize("session_time_zone", ["UTC", "America/New_York", "Asia/Tokyo"])
@pytest.mark.parametrize("limit", ["2024-01-01T12:00:00", datetime(2024, 1, 1, 12, 0, 0)])
def test_timestamp_limit_compares_timestamp_ntz_column_as_wall_clock_time(
    spark, set_utc_timezone, session_time_zone, limit
):
    """A TIMESTAMP_NTZ column is compared with a limit without an offset as wall-clock time, in any session time zone."""
    assert _flagged_ids(spark, lambda: is_not_less_than("ts_ntz", limit), session_time_zone) == [1]


@pytest.mark.parametrize(
    "limit, session_time_zone, expected_ids",
    [
        # Without an offset, the limit is 12:00 in the session time zone, as a SQL TIMESTAMP literal is.
        ("2024-01-01T12:00:00", "America/New_York", [1, 2, 3]),
        ("2024-01-01 12", "UTC", [1]),
        ("2024-01-01T11:59:59.500", "UTC", [1]),
        (datetime(2024, 1, 1, 11, 59, 59, 500000), "UTC", [1]),
        # A date is midnight in the session time zone: every row is before 2024-01-02.
        (date(2024, 1, 2), "UTC", [1, 2, 3]),
        # With an offset, it's an exact instant whatever the session time zone.
        ("2024-01-01T12:00:00+00:00", "America/New_York", [1]),
        ("2024-01-01T12:00:00z", "America/New_York", [1]),
        ("2024-01-01T07:00:00-05:00", "Asia/Tokyo", [1]),
        (datetime(2024, 1, 1, 12, 0, 0, tzinfo=timezone.utc), "America/New_York", [1]),
        # An offset Spark can't parse (beyond +/-18:00) is passed in UTC: this is 12:00 UTC.
        (datetime(2024, 1, 2, 6, 1, 0, tzinfo=timezone(timedelta(hours=18, minutes=1))), "UTC", [1]),
    ],
)
def test_timestamp_limit_follows_the_session_time_zone_unless_it_has_an_offset(
    spark, set_utc_timezone, limit, session_time_zone, expected_ids
):
    """A limit without an offset follows the session time zone; one with an offset is an exact instant."""
    assert _flagged_ids(spark, lambda: is_not_less_than("ts", limit), session_time_zone) == expected_ids


@pytest.mark.parametrize(
    "condition",
    [
        # Later than datetime.max in UTC: every row is below it.
        lambda: is_not_less_than("ts", datetime.max.replace(tzinfo=timezone(timedelta(hours=-19)))),
        # Earlier than datetime.min in UTC: every row is above it.
        lambda: is_not_greater_than("ts", datetime.min.replace(tzinfo=timezone(timedelta(hours=19)))),
    ],
    ids=["beyond-max", "beyond-min"],
)
def test_timestamp_limit_beyond_the_datetime_range_is_not_null(spark, condition: Callable[[], Column]):
    """A limit whose instant is beyond the datetime range in UTC still compares, instead of becoming NULL.

    Its offset (-19:00 / +19:00) is one Spark can't parse, so passing it through would make the limit NULL, and a
    NULL limit flags no row.
    """
    assert _flagged_ids(spark, condition) == [1, 2, 3]
