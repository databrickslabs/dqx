"""Spark integration tests for the sample and quarantine row payloads.

Run the public serialization entry points of ``dqx_task_runner.row_serialization`` against a real Spark
session and assert the decoded JSON that Studio stores for the sample and quarantine views.
"""

import base64
import json
import sys
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# The runner lives in ``app/tasks/src``, which is a separate uv project.
_TASKS_SRC = Path(__file__).resolve().parents[2] / "tasks" / "src"
if str(_TASKS_SRC) not in sys.path:
    sys.path.insert(0, str(_TASKS_SRC))

from dqx_task_runner.row_serialization import row_data_variant, sample_rows  # type: ignore[import-not-found]  # noqa: E402

GUID = bytes.fromhex("00163e0b2f1a1ee4a1b2c3d4e5f60708")
KEY_A = b"\xde\xad\xbe\xef"
KEY_B = b"\x00\x01\x02"


def b64(value: bytes) -> str:
    return base64.b64encode(value).decode("ascii")


@pytest.fixture
def binary_df(spark: SparkSession) -> DataFrame:
    """Row 1 holds binary values at every nesting level; row 2 holds nulls and empty bytes."""
    query = f"""
        SELECT
            1 AS id,
            X'{GUID.hex()}' AS guid,
            named_struct('inner', X'{KEY_A.hex()}', 'name', 'acme') AS nested,
            array(X'{KEY_A.hex()}', X'{KEY_B.hex()}', CAST(NULL AS BINARY)) AS items,
            map('k', X'{KEY_A.hex()}', 'n', CAST(NULL AS BINARY)) AS by_name,
            map(X'{KEY_A.hex()}', 'a', X'{KEY_B.hex()}', 'b') AS by_binary_key,
            map(X'{KEY_A.hex()}', array(X'{KEY_B.hex()}')) AS nested_map,
            X'' AS empty
        UNION ALL
        SELECT
            2 AS id,
            CAST(NULL AS BINARY) AS guid,
            CAST(NULL AS STRUCT<inner: BINARY, name: STRING>) AS nested,
            CAST(NULL AS ARRAY<BINARY>) AS items,
            CAST(NULL AS MAP<STRING, BINARY>) AS by_name,
            CAST(NULL AS MAP<BINARY, STRING>) AS by_binary_key,
            CAST(NULL AS MAP<BINARY, ARRAY<BINARY>>) AS nested_map,
            X'' AS empty
        """
    return spark.sql(query)


def _quarantine_rows(df: DataFrame) -> list[dict]:
    """Decode the ``row_data`` VARIANT the quarantine writers persist, in id order."""
    columns = df.columns
    rows = df.select(F.to_json(row_data_variant(df, columns))).collect()
    return sorted((json.loads(r[0]) for r in rows), key=lambda r: r["id"])


def _sample_payload_rows(df: DataFrame) -> list[dict]:
    return sorted(sample_rows(df), key=lambda r: r["id"])


@pytest.fixture(params=["sample", "quarantine"])
def payload_rows(request, binary_df: DataFrame) -> list[dict]:
    """The payload rows from each public serialization path, which must agree."""
    if request.param == "sample":
        return _sample_payload_rows(binary_df)
    return _quarantine_rows(binary_df)


def test_top_level_binary_is_base64(payload_rows):
    assert payload_rows[0]["guid"] == b64(GUID)
    assert base64.b64decode(payload_rows[0]["guid"]) == GUID


def test_nested_binary_is_base64_in_struct_array_and_map_values(payload_rows):
    first = payload_rows[0]

    assert first["nested"] == {"inner": b64(KEY_A), "name": "acme"}
    assert first["items"] == [b64(KEY_A), b64(KEY_B), None]
    assert first["by_name"] == {"k": b64(KEY_A), "n": None}


def test_binary_map_keys_are_base64_not_jvm_object_identity(payload_rows):
    first = payload_rows[0]

    assert first["by_binary_key"] == {b64(KEY_A): "a", b64(KEY_B): "b"}
    assert first["nested_map"] == {b64(KEY_A): [b64(KEY_B)]}


def test_empty_bytes_are_an_empty_string_not_null(payload_rows):
    assert [row["empty"] for row in payload_rows] == ["", ""]


def test_null_binary_and_null_containers_stay_null(payload_rows):
    second = payload_rows[1]

    # The sample payload keeps null fields; the quarantine VARIANT omits them. Either way no value is invented.
    for column in ("guid", "nested", "items", "by_name", "by_binary_key", "nested_map"):
        assert second.get(column) is None


def test_sample_and_quarantine_payloads_agree_apart_from_null_fields(binary_df: DataFrame):
    sample = [{k: v for k, v in row.items() if v is not None} for row in _sample_payload_rows(binary_df)]

    assert sample == _quarantine_rows(binary_df)


def test_sample_rows_respects_the_limit(binary_df: DataFrame):
    assert len(sample_rows(binary_df, limit=1)) == 1
