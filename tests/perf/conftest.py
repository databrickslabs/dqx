import logging
from datetime import datetime, timezone
from pathlib import Path
import pytest
import yaml
import dbldatagen as dg  # type: ignore[import-untyped]
from pyspark.sql.types import _parse_datatype_string

from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.config import ExtraParams

from tests.constants import TEST_CATALOG


logging.getLogger("tests").setLevel("DEBUG")
logging.getLogger("databricks.labs.dqx").setLevel("DEBUG")

logger = logging.getLogger(__name__)

DEFAULT_ROWS = 100_000_000  # 100 million rows
DEFAULT_PARTITIONS = 10
DEFAULT_COLUMNS = 4
DEFAULT_BEGIN_DATE = "1900-01-01"
DEFAULT_END_DATE = "2025-12-31"
DEFAULT_BEGIN_TIMESTAMP = "1900-01-01 00:00:00"
DEFAULT_END_TIMESTAMP = "2025-12-31 23:59:59"
DEFAULT_INTERVAL = "1 second"
DEFAULT_EMAIL_TEMPLATE = r'\\w.\\w@\\w.com'

REF_SCHEMA_STR = "ref_col1: int, ref_col2: int, ref_col3: int"
SCHEMA_STR = (
    "col1: int, col2: int, col3: int, col4: array<int>, "
    "col5: date, col6: timestamp, col7: map<string, int>, "
    "col8: struct<field1: int>, col10: int, col11: string, col_ipv4: string, col_ipv6: string, "
    "col_json_str: string, col_geo_point: string"
)

RUN_TIME = datetime(2025, 1, 1, 0, 0, 0, 0, tzinfo=timezone.utc)


def make_data_gen(
    spark,
    n_rows: int = DEFAULT_ROWS,
    n_columns: int = DEFAULT_COLUMNS,
    partitions: int = DEFAULT_PARTITIONS,
):
    col_names = [f"col{i+1}" for i in range(n_columns)]
    gen = dg.DataGenerator(spark, rows=n_rows, partitions=partitions)
    return col_names, gen


@pytest.fixture
def extra_params():
    return ExtraParams(run_time_overwrite=RUN_TIME.isoformat())


@pytest.fixture
def dq_engine(ws, extra_params):
    return DQEngine(workspace_client=ws, extra_params=extra_params)


@pytest.fixture
def table_schema():
    return _parse_datatype_string(SCHEMA_STR)


@pytest.fixture
def all_row_checks():
    file_path = Path(__file__).parent.parent / "resources" / "all_row_checks.yaml"
    with open(file_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


@pytest.fixture
def all_dataset_checks():
    file_path = Path(__file__).parent.parent / "resources" / "all_dataset_checks.yaml"
    with open(file_path, "r", encoding="utf-8") as f:
        checks = yaml.safe_load(f)
    return [check for check in checks if "fuzzy_matching_options" not in check["check"].get("arguments", {})]


@pytest.fixture
def all_dataset_geo_checks():
    file_path = Path(__file__).parent.parent / "resources" / "all_dateset_geo_checks.yaml"
    with open(file_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


@pytest.fixture
def table_name(make_schema, make_random):
    catalog = TEST_CATALOG
    schema = make_schema(catalog_name=catalog).name
    return f"{catalog}.{schema}.t{make_random(10).lower()}"


@pytest.fixture
def generated_df(spark, rows=DEFAULT_ROWS):
    schema = _parse_datatype_string(SCHEMA_STR)
    spec = (
        dg.DataGenerator(spark, rows=rows, partitions=DEFAULT_PARTITIONS)
        .withSchema(schema)
        .withColumnSpec("col1", percentNulls=0.20)
        .withColumnSpec("col2")
        .withColumnSpec("col3")
        .withColumnSpec("col4", expr="array(col1, col2)")
        .withColumnSpec("col5", begin=DEFAULT_BEGIN_DATE, end=DEFAULT_END_DATE, interval=DEFAULT_INTERVAL)
        .withColumnSpec("col6", begin=DEFAULT_BEGIN_TIMESTAMP, end=DEFAULT_END_TIMESTAMP, interval=DEFAULT_INTERVAL)
        .withColumnSpec("col7", expr="map('key', col2)")
        .withColumnSpec("col8", expr="named_struct('col8', col1)")
        .withColumnSpec("col10")
        .withColumnSpec("col11", expr="cast(col2 as string)")
        .withColumnSpec("col_ipv4", template=r"\n.\n.\n.\n")
        .withColumnSpec("col_ipv6", template="XXXX:XXXX:XXXX:XXXX:XXXX:XXXX:XXXX:XXXX")
        .withColumnSpec("col_json_str", template=r"{'key1': '\w', 'key2': 'd\w'}")
        .withColumnSpec(
            "col_geo_point",
            values=[
                "POINT(4.90 52.37)",
                "POINT(4.73 52.28)",
                "POINT(4.48 51.92)",
                "POINT(5.20 52.35)",
            ],
        )
    )
    return spec.build()


@pytest.fixture
def generated_ipv4_df(spark):
    ipv4_schema_str = (
        "col1_ipv4_standard: string, "
        "col2_ipv4_with_leading_zeros: string, "
        "col3_ipv4_partial: string, "
        "col4_ipv4_mixed: string"
    )
    schema = _parse_datatype_string(ipv4_schema_str)

    ipv4_templates = {
        "col1_ipv4_standard": r"\n.\n.\n.\n",
        "col2_ipv4_with_leading_zeros": r"000.\n.\n.\n",
        "col3_ipv4_partial": r"\n.\n.",
        "col4_ipv4_mixed": r"192.168.\n.\n",
    }

    _, gen = make_data_gen(spark, n_rows=DEFAULT_ROWS, n_columns=len(ipv4_templates), partitions=DEFAULT_PARTITIONS)
    gen = gen.withSchema(schema)
    for col, template in ipv4_templates.items():
        gen = gen.withColumnSpec(col, template=template)

    return gen.build()


@pytest.fixture
def generated_ipv6_df(spark):
    ipv6_schema_str = (
        "col1_ipv6_u_upper: string, "
        "col2_ipv6_u_lower: string, "
        "col3_ipv6_c_min1: string, "
        "col4_ipv6_c_r3: string, "
        "col5_ipv6_c_l3: string, "
        "col6_ipv6_c_mid1: string, "
        "col7_ipv6_c_mid4: string, "
        "col8_ipv6_u_prefix: string"
    )
    schema = _parse_datatype_string(ipv6_schema_str)

    ipv6_templates = {
        "col1_ipv6_u_upper": r"XXXX:XXXX:XXXX:XXXX:XXXX:XXXX:XXXX:XXXX",
        "col2_ipv6_u_lower": r"xxxx:xxxx:xxxx:xxxx:xxxx:xxxx:xxxx:xxxx",
        "col3_ipv6_c_min1": "::",
        "col4_ipv6_c_r3": "::XXXX:XXXX:XXXX",
        "col5_ipv6_c_l3": "XXXX:XXXX:XXXX::",
        "col6_ipv6_c_mid1": "XXXX::XXXX",
        "col7_ipv6_c_mid4": "XXXX:XXXX::XXXX",
        "col8_ipv6_u_prefix": "2001:0DB8:XXXX:XXXX:XXXX:XXXX:XXXX:XXXX",
    }

    _, gen = make_data_gen(spark, n_rows=DEFAULT_ROWS, n_columns=len(ipv6_templates), partitions=DEFAULT_PARTITIONS)
    gen = gen.withSchema(schema)
    for col, template in ipv6_templates.items():
        gen = gen.withColumnSpec(col, template=template)

    return gen.build()


@pytest.fixture
def generated_geo_df(spark):
    geo_schema_str = (
        "num_col: int, point_geom: string, linestring_geom: string, polygon_geom: string, multipoint_geom: string, "
        "multilinestring_geom: string, multipolygon_geom: string, geometrycollection_geom: string"
    )
    schema = _parse_datatype_string(geo_schema_str)

    geo_templates = {
        "num_col": "int",
        "point_geom": "POINT(x x)",
        "linestring_geom": "LINESTRING(x x, x x)",
        "polygon_geom": "POLYGON((x x, x x, x x, x x))",
        "multipoint_geom": "MULTIPOINT(x x, x x)",
        "multilinestring_geom": "MULTILINESSTRING((x x, x x))",
        "multipolygon_geom": "MULTIPOLYGON(((x x, x x, x x, x x))",
        "geometrycollection_geom": "GEOMETRYCOLLECTION(POINT(x x), LINESTRING(x x, x x), POLYGON((x x, x x, x x, x x)))",
    }

    _, gen = make_data_gen(spark, n_rows=DEFAULT_ROWS, n_columns=len(geo_schema_str), partitions=DEFAULT_PARTITIONS)
    gen = gen.withSchema(schema)
    for col, template in geo_templates.items():
        gen = gen.withColumnSpec(col, template=template)
    return gen.build()


@pytest.fixture
def make_ref_df(spark, n_rows=DEFAULT_ROWS):
    schema = _parse_datatype_string(REF_SCHEMA_STR)
    spec = (
        dg.DataGenerator(spark, rows=n_rows, partitions=DEFAULT_PARTITIONS)
        .withSchema(schema)
        .withColumnSpec("ref_col1")
        .withColumnSpec("ref_col2")
        .withColumnSpec("ref_col3")
    )
    return spec.build()


@pytest.fixture
def generated_string_df(request, spark):
    params = getattr(request, "param", {}) or {}
    n_rows = params.get("n_rows", DEFAULT_ROWS)
    n_columns = params.get("n_columns", DEFAULT_COLUMNS)
    template = params.get("template", None)
    opts = params.get("opts", {})

    col_names, data_gen = make_data_gen(spark, n_rows=n_rows, n_columns=n_columns)
    for col in col_names:
        if template is None:
            data_gen = data_gen.withColumn(col, "string", **opts)
        else:
            data_gen = data_gen.withColumn(col, template=template, **opts)
    return col_names, data_gen.build(), n_rows


@pytest.fixture
def generated_integer_df(request, spark):
    params = getattr(request, "param", {}) or {}
    n_rows = params.get("n_rows", DEFAULT_ROWS)
    n_columns = params.get("n_columns", DEFAULT_COLUMNS)
    opts = params.get("opts", {})

    col_names, data_gen = make_data_gen(spark, n_rows=n_rows, n_columns=n_columns)
    for col in col_names:
        data_gen = data_gen.withColumn(col, "int", **opts)
    return col_names, data_gen.build(), n_rows


@pytest.fixture
def generated_array_string_df(request, spark):
    params = getattr(request, "param", {}) or {}
    n_rows = params.get("n_rows", DEFAULT_ROWS)
    n_columns = params.get("n_columns", DEFAULT_COLUMNS)
    array_length = params.get("array_length", 2)
    opts = params.get("opts", {})
    col_names, data_gen = make_data_gen(spark, n_rows=n_rows, n_columns=n_columns)
    for col in col_names:
        data_gen = data_gen.withColumn(
            col, "string", template=DEFAULT_EMAIL_TEMPLATE, numFeatures=(1, array_length), structType="array", **opts
        )
    return col_names, data_gen.build(), n_rows


@pytest.fixture
def generated_date_df(request, spark):
    params = getattr(request, "param", {}) or {}
    n_rows = params.get("n_rows", DEFAULT_ROWS)
    n_columns = params.get("n_columns", DEFAULT_COLUMNS)
    begin = params.get("begin", DEFAULT_BEGIN_DATE)
    end = params.get("end", DEFAULT_END_DATE)
    interval = params.get("interval", DEFAULT_INTERVAL)
    opts = params.get("opts", {})
    col_names, data_gen = make_data_gen(spark, n_rows=n_rows, n_columns=n_columns)
    for col in col_names:
        data_gen = data_gen.withColumn(col, "date", begin=begin, end=end, interval=interval, **opts)
    return col_names, data_gen.build(), n_rows


@pytest.fixture
def generated_timestamp_df(request, spark):
    params = getattr(request, "param", {}) or {}
    n_rows = params.get("n_rows", DEFAULT_ROWS)
    n_columns = params.get("n_columns", DEFAULT_COLUMNS)
    begin = params.get("begin", DEFAULT_BEGIN_TIMESTAMP)
    end = params.get("end", DEFAULT_END_TIMESTAMP)
    interval = params.get("interval", DEFAULT_INTERVAL)
    opts = params.get("opts", {})

    col_names, data_gen = make_data_gen(spark, n_rows=n_rows, n_columns=n_columns)
    for col in col_names:
        data_gen = data_gen.withColumn(col, "timestamp", begin=begin, end=end, interval=interval, **opts)
    return col_names, data_gen.build(), n_rows


@pytest.fixture
def generated_email_df(spark):
    email_schema_str = (
        "col1_email_standard: string, "
        "col2_email_with_quoted_local_part: string, "
        "col3_email_with_ip_domain: string, "
        "col4_email_with_multi_part_domain: string"
    )
    schema = _parse_datatype_string(email_schema_str)

    email_templates = {
        "col1_email_standard": r"kkkkkkkkkkkk@kkkkkkkk.org",
        "col2_email_with_quoted_local_part": r"\"kkkkkkkkkkkk\"@kkkkkkkk.org",
        "col3_email_with_ip_domain": r"kkkkkkkkkkkk@\[\\n.\\n.\\n.\\n\]",
        "col4_email_with_multi_part_domain": r"kkkkkkkkkkkk@kkkk.kkkk.com",
    }

    _, gen = make_data_gen(spark, n_rows=DEFAULT_ROWS, n_columns=len(email_templates), partitions=DEFAULT_PARTITIONS)
    gen = gen.withSchema(schema)
    for col, template in email_templates.items():
        gen = gen.withColumnSpec(col, template=template)

    return gen.build()


@pytest.fixture
def generated_url_df(spark):
    url_schema_str = (
        "col1_url_standard: string, "
        "col2_url_with_path_and_query: string, "
        "col3_url_with_userinfo_and_port: string, "
        "col4_url_with_pct_encoding: string"
    )
    schema = _parse_datatype_string(url_schema_str)

    url_templates = {
        "col1_url_standard": r"https://kkkkkkkk.org",
        "col2_url_with_path_and_query": r"https://kkkkkkkk.org/kkkk/kkkk\?kkkk=kkkk",
        "col3_url_with_userinfo_and_port": r"https://kkkk:kkkk@kkkkkkkk.org:\n\n\n\n/kkkk",
        "col4_url_with_pct_encoding": r"https://kkkkkkkk.org/kkkk%20kkkk%2Fkkkk",
    }

    _, gen = make_data_gen(spark, n_rows=DEFAULT_ROWS, n_columns=len(url_templates), partitions=DEFAULT_PARTITIONS)
    gen = gen.withSchema(schema)
    for col, template in url_templates.items():
        gen = gen.withColumnSpec(col, template=template)

    return gen.build()


@pytest.fixture
def generated_national_id_df(spark):
    ssn_schema_str = (
        "col1_ssn_dashed: string, " "col2_ssn_plain: string, " "col3_ssn_valid_area: string, " "col4_ssn_spaced: string"
    )
    schema = _parse_datatype_string(ssn_schema_str)

    ssn_templates = {
        "col1_ssn_dashed": r"\n\n\n-\n\n-\n\n\n\n",
        "col2_ssn_plain": r"\n\n\n\n\n\n\n\n\n",
        "col3_ssn_valid_area": r"1\n\n-\n\n-\n\n\n\n",
        "col4_ssn_spaced": r"\n\n\n \n\n \n\n\n\n",
    }

    _, gen = make_data_gen(spark, n_rows=DEFAULT_ROWS, n_columns=len(ssn_templates), partitions=DEFAULT_PARTITIONS)
    gen = gen.withSchema(schema)
    for col, template in ssn_templates.items():
        gen = gen.withColumnSpec(col, template=template)

    return gen.build()


@pytest.fixture
def generated_uuid_df(spark):
    uuid_schema_str = (
        "col1_uuid_v4_lowercase: string, "
        "col2_uuid_v4_uppercase: string, "
        "col3_uuid_v1_lowercase: string, "
        "col4_uuid_mixed_case: string"
    )
    schema = _parse_datatype_string(uuid_schema_str)

    uuid_templates = {
        "col1_uuid_v4_lowercase": r"xxxxxxxx-xxxx-4xxx-9xxx-xxxxxxxxxxxx",
        "col2_uuid_v4_uppercase": r"XXXXXXXX-XXXX-4XXX-9XXX-XXXXXXXXXXXX",
        "col3_uuid_v1_lowercase": r"xxxxxxxx-xxxx-1xxx-8xxx-xxxxxxxxxxxx",
        "col4_uuid_mixed_case": r"xxxxXXXX-xxXX-4xXx-9xXx-xxxxXXXXxxxx",
    }

    _, gen = make_data_gen(spark, n_rows=DEFAULT_ROWS, n_columns=len(uuid_templates), partitions=DEFAULT_PARTITIONS)
    gen = gen.withSchema(schema)
    for col, template in uuid_templates.items():
        gen = gen.withColumnSpec(col, template=template)

    return gen.build()


@pytest.fixture
def generated_country_code_df(spark):
    # Mostly-valid vs mostly-invalid mixes (rather than a single fixed value) so the benchmark
    # exercises isin() with a realistic hit ratio in both directions, since isin performance can
    # differ between an all-miss workload and one with a mix of hits and misses.
    country_schema_str = "col1_country_code: string, col2_country_code: string"
    schema = _parse_datatype_string(country_schema_str)

    country_value_lists = {
        "col1_country_code": ["US", "GB", "DE", "FR", "JP", "AA"],
        "col2_country_code": ["AA", "KK", "ZZ", "US"],
    }

    _, gen = make_data_gen(
        spark, n_rows=DEFAULT_ROWS, n_columns=len(country_value_lists), partitions=DEFAULT_PARTITIONS
    )
    gen = gen.withSchema(schema)
    for col, values in country_value_lists.items():
        gen = gen.withColumnSpec(col, values=values)

    return gen.build()


@pytest.fixture
def generated_currency_code_df(spark):
    # Mostly-valid vs mostly-invalid mixes (rather than a single fixed value) so the benchmark
    # exercises isin() with a realistic hit ratio in both directions, since isin performance can
    # differ between an all-miss workload and one with a mix of hits and misses.
    currency_schema_str = "col1_currency_code: string, col2_currency_code: string"
    schema = _parse_datatype_string(currency_schema_str)

    currency_value_lists = {
        "col1_currency_code": ["USD", "EUR", "JPY", "GBP", "AUD", "AAA"],
        "col2_currency_code": ["AAA", "KKK", "ZZZ", "USD"],
    }

    _, gen = make_data_gen(
        spark, n_rows=DEFAULT_ROWS, n_columns=len(currency_value_lists), partitions=DEFAULT_PARTITIONS
    )
    gen = gen.withSchema(schema)
    for col, values in currency_value_lists.items():
        gen = gen.withColumnSpec(col, values=values)

    return gen.build()


@pytest.fixture
def generated_subdivision_code_df(spark):
    # Mostly-valid vs mostly-invalid mixes (rather than a single fixed value) so the benchmark
    # exercises isin() with a realistic hit ratio in both directions, since isin performance can
    # differ between an all-miss workload and one with a mix of hits and misses.
    subdivision_schema_str = "col1_subdivision_code: string, col2_subdivision_code: string"
    schema = _parse_datatype_string(subdivision_schema_str)

    subdivision_value_lists = {
        "col1_subdivision_code": ["US-CA", "US-NY", "GB-ENG", "DE-BY", "FR-75C", "US-ZZ"],
        "col2_subdivision_code": ["US-ZZ", "XX-YY", "GB-ZZZ", "US-CA"],
    }

    _, gen = make_data_gen(
        spark, n_rows=DEFAULT_ROWS, n_columns=len(subdivision_value_lists), partitions=DEFAULT_PARTITIONS
    )
    gen = gen.withSchema(schema)
    for col, values in subdivision_value_lists.items():
        gen = gen.withColumnSpec(col, values=values)

    return gen.build()


@pytest.fixture
def generated_language_code_df(spark):
    # Mostly-valid vs mostly-invalid mixes (rather than a single fixed value) so the benchmark
    # exercises isin() with a realistic hit ratio in both directions, since isin performance can
    # differ between an all-miss workload and one with a mix of hits and misses.
    language_schema_str = "col1_language_code: string, col2_language_code: string"
    schema = _parse_datatype_string(language_schema_str)

    language_value_lists = {
        "col1_language_code": ["en", "fr", "de", "ja", "zh", "xx"],
        "col2_language_code": ["xx", "qq", "zz", "en"],
    }

    _, gen = make_data_gen(
        spark, n_rows=DEFAULT_ROWS, n_columns=len(language_value_lists), partitions=DEFAULT_PARTITIONS
    )
    gen = gen.withSchema(schema)
    for col, values in language_value_lists.items():
        gen = gen.withColumnSpec(col, values=values)

    return gen.build()


# Number of distinct categorical values used by generated_distribution_df.
# is_in_distribution is designed for enumerated data, so 20 values approximates a
# realistic "bounded enum" workload while keeping the driver-side aggregation bounded.
DISTRIBUTION_VALUE_COUNT = 20


@pytest.fixture
def generated_distribution_df(spark):
    """DEFAULT_ROWS rows with a single categorical column drawn from 20 distinct int values.

    dbldatagen produces a uniform-like distribution over the supplied ``values`` list, so the
    actual proportions come out close to 1/20 per key — matched by the paired benchmark's
    expected distribution.
    """
    schema = _parse_datatype_string("col_categorical: int")
    _, gen = make_data_gen(spark, n_rows=DEFAULT_ROWS, n_columns=1, partitions=DEFAULT_PARTITIONS)
    gen = gen.withSchema(schema).withColumnSpec(
        "col_categorical",
        values=list(range(1, DISTRIBUTION_VALUE_COUNT + 1)),
    )
    return gen.build()
