"""JSON-ready row payloads for the Studio sample and quarantine views.

Sample rows (``sample_invalid_json``) and quarantine rows (``row_data``) are serialised in Spark with
``to_json``. Some Spark types have no useful default JSON form: GEOMETRY / GEOGRAPHY are opaque, TIME
is not supported, and BINARY map keys are rendered from the JVM byte array's object identity
(for example ``[B@7bb155c9``) instead of its content. The helpers here convert those values first, at
any nesting depth, so every path emits the same JSON.
"""

import json
from typing import Any

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DataType, MapType, StructType

_CONVERTED_TYPE_NAMES = frozenset({"geometry", "geography", "binary", "time"})


def _needs_conversion(t: DataType) -> bool:
    """Whether a value of type *t* contains anything *jsonable* rewrites."""
    if t.typeName() in _CONVERTED_TYPE_NAMES:
        return True
    if isinstance(t, ArrayType):
        return _needs_conversion(t.elementType)
    if isinstance(t, MapType):
        return _needs_conversion(t.keyType) or _needs_conversion(t.valueType)
    if isinstance(t, StructType):
        return any(_needs_conversion(f.dataType) for f in t.fields)
    return False


def jsonable(c: Column, t: DataType) -> Column:
    """Convert *c* of type *t* into a value that *to_json* can serialise; used for sample and quarantine rows.

    GEOMETRY and GEOGRAPHY values become hex-encoded EWKB / WKB, BINARY values become base64 strings
    and TIME values become strings. Arrays, maps and structs are converted element by element, so
    nested values are covered too; map keys are converted as well as map values. Everything else is
    left to *to_json*, which already formats dates, timestamps and decimals.
    """
    if t.typeName() == "geometry":
        return F.hex(F.call_function("st_asewkb", c))
    if t.typeName() == "geography":
        return F.hex(F.call_function("st_asbinary", c))
    if t.typeName() == "binary":
        # to_json base64-encodes top-level BINARY values but renders a BINARY map key as the JVM array's
        # object identity, and Spark Connect clients surface bytes on some other paths. Converting
        # explicitly makes every path emit the same base64 string.
        return F.base64(c)
    if t.typeName() == "time":
        return c.cast("string")
    if isinstance(t, ArrayType):
        return F.transform(c, lambda x: jsonable(x, t.elementType))
    if isinstance(t, MapType):
        converted = c
        if _needs_conversion(t.keyType):
            converted = F.transform_keys(converted, lambda k, _: jsonable(k, t.keyType))
        return F.transform_values(converted, lambda _, v: jsonable(v, t.valueType))
    if isinstance(t, StructType):
        return F.when(c.isNotNull(), F.struct(*[jsonable(c[f.name], f.dataType).alias(f.name) for f in t.fields]))
    return c


def row_struct(df: DataFrame, columns: list[str]) -> Column:
    """Build a struct of the top-level *columns* of *df*, converting each value with *jsonable*.

    Column names are quoted, so names containing dots or backticks resolve as one top-level column.
    """
    from databricks.labs.dqx.utils import quote_column_name

    return F.struct(
        *[
            jsonable(F.col(quote_column_name(f.name)), f.dataType).alias(f.name)
            for f in df.schema.fields
            if f.name in columns
        ]
    )


def row_json(df: DataFrame) -> Column:
    """Serialise each row of *df* to a JSON object in Spark, keeping null fields."""
    return F.to_json(row_struct(df, df.schema.fieldNames()), {"ignoreNullFields": "false"})


def row_data_variant(df: DataFrame, columns: list[str]) -> Column:
    """Build the quarantine ``row_data`` VARIANT value from the top-level *columns* of *df*."""
    return F.parse_json(F.to_json(row_struct(df, columns)))


def sample_rows(df: DataFrame, limit: int = 10) -> list[dict[str, Any]]:
    """Collect up to *limit* rows of *df* as JSON-ready dicts.

    The JSON is built in Spark rather than by converting collected Python objects, so column types the
    Python *json* module cannot handle (GEOMETRY, GEOGRAPHY, BINARY, ...) do not fail the run.
    """
    return [json.loads(r[0]) for r in df.limit(limit).select(row_json(df)).collect()]
