"""Timestamp limits are read in the Spark session time zone, not the Python client's (#1711)."""

from datetime import datetime, timezone

import pytest

from databricks.labs.dqx.check_funcs import is_not_less_than
from tests.conftest import apply_tz


# Timestamps at 11:59:59, 12:00:00 and 16:00:00 UTC (as instants) or wall-clock time (as TIMESTAMP_NTZ), around a
# 12:00:00 limit: only the first is below it.
_TIMESTAMPS_AROUND_NOON_SQL = (
    "SELECT * FROM VALUES (1, TIMESTAMP_LTZ'2024-01-01 11:59:59+00:00', TIMESTAMP_NTZ'2024-01-01 11:59:59'), "
    "(2, TIMESTAMP_LTZ'2024-01-01 12:00:00+00:00', TIMESTAMP_NTZ'2024-01-01 12:00:00'), "
    "(3, TIMESTAMP_LTZ'2024-01-01 16:00:00+00:00', TIMESTAMP_NTZ'2024-01-01 16:00:00') AS t(id, ts, ts_ntz)"
)


def _ids_below_limit(spark, column: str, limit, session_time_zone: str) -> list[int]:
    """Returns the ids that is_not_less_than flags for *limit*, with the session time zone set to *session_time_zone*."""
    original = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", session_time_zone)
        rows = spark.sql(_TIMESTAMPS_AROUND_NOON_SQL).select("id", is_not_less_than(column, limit).alias("r")).collect()
    finally:
        spark.conf.set("spark.sql.session.timeZone", original)
    return sorted(row["id"] for row in rows if row["r"] is not None)


@pytest.mark.parametrize("limit", ["2024-01-01T12:00:00", datetime(2024, 1, 1, 12, 0, 0)])
def test_timestamp_limit_does_not_depend_on_the_client_time_zone(spark, set_utc_timezone, limit):
    """A timestamp limit without an offset is read in the Spark session time zone, not the Python client's.

    The client is in New York (as on a laptop over Databricks Connect) and the session in UTC, so the limit is still
    12:00 UTC and only the 11:59:59 row is flagged.
    """
    apply_tz("America/New_York")

    assert _ids_below_limit(spark, "ts", limit, "UTC") == [1]


@pytest.mark.parametrize("session_time_zone", ["UTC", "America/New_York", "Asia/Tokyo"])
@pytest.mark.parametrize("limit", ["2024-01-01T12:00:00", datetime(2024, 1, 1, 12, 0, 0)])
def test_timestamp_limit_compares_timestamp_ntz_column_as_wall_clock_time(
    spark, set_utc_timezone, session_time_zone, limit
):
    """A TIMESTAMP_NTZ column is compared with a limit without an offset as wall-clock time, in any session time zone."""
    assert _ids_below_limit(spark, "ts_ntz", limit, session_time_zone) == [1]


@pytest.mark.parametrize(
    "limit, session_time_zone, expected_ids",
    [
        # Without an offset, the limit is 12:00 in the session time zone, as a SQL TIMESTAMP literal is.
        ("2024-01-01T12:00:00", "America/New_York", [1, 2, 3]),
        # With an offset, it's an exact instant whatever the session time zone.
        ("2024-01-01T12:00:00+00:00", "America/New_York", [1]),
        ("2024-01-01T07:00:00-05:00", "Asia/Tokyo", [1]),
        (datetime(2024, 1, 1, 12, 0, 0, tzinfo=timezone.utc), "America/New_York", [1]),
    ],
)
def test_timestamp_limit_follows_the_session_time_zone_unless_it_has_an_offset(
    spark, set_utc_timezone, limit, session_time_zone, expected_ids
):
    """A limit without an offset follows the session time zone; one with an offset is an exact instant."""
    assert _ids_below_limit(spark, "ts", limit, session_time_zone) == expected_ids
