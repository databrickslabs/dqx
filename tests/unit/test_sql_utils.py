import pytest

from databricks.labs.dqx.errors import InvalidParameterError
from databricks.labs.dqx.sql_utils import (
    is_read_only_sql_statement,
    is_sql_query_safe,
    quote_column_name,
    quote_table_name,
    quote_unity_catalog_name,
    unquote_table_name,
)


@pytest.mark.parametrize(
    "name, expected",
    [
        ("view", "`view`"),
        ("schema.table", "`schema`.`table`"),
        ("catalog.schema.table", "`catalog`.`schema`.`table`"),
        ("1abc.schema.table", "`1abc`.`schema`.`table`"),
        ("`catalog`.`schema`.`table`", "`catalog`.`schema`.`table`"),
        ("`my-catalog`.schema.table", "`my-catalog`.`schema`.`table`"),
        ("catalog.schema.`weird.name`", "`catalog`.`schema`.`weird.name`"),
        # an embedded backtick, escaped by doubling it as quote_column_name writes it
        ("`tick``name`.schema.table", "`tick``name`.`schema`.`table`"),
    ],
)
def test_quote_table_name_quotes_every_part(name: str, expected: str):
    assert quote_table_name(name) == expected


@pytest.mark.parametrize(
    "name",
    [
        "",
        "catalog.schema.table; DROP TABLE catalog.schema.other",
        "catalog.schema.table`",
        "`catalog`schema`.table",
        "catalog..table",
        "catalog.schema.table.extra",
        "my-catalog.schema.table",
        "catalog schema.table",
        "catalog.schema.table\n",
        "``.schema.table",
        "`tick``.schema.table",
        "`tick`name`.schema.table",
    ],
)
def test_quote_table_name_rejects_invalid_names(name: str):
    with pytest.raises(InvalidParameterError, match="Invalid table or view name"):
        quote_table_name(name)


@pytest.mark.parametrize(
    "name, expected",
    [
        ("catalog.schema.table", "`catalog`.`schema`.`table`"),
        ("my-catalog.sales.orders", "`my-catalog`.`sales`.`orders`"),
        ("catalog.schema.weird`name", "`catalog`.`schema`.`weird``name`"),
    ],
)
def test_quote_unity_catalog_name_quotes_every_part(name: str, expected: str):
    assert quote_unity_catalog_name(name) == expected


@pytest.mark.parametrize("name", ["catalog.schema.weird`name", "my-catalog.sales.orders", "catalog.schema.table"])
def test_quote_table_name_accepts_names_quoted_by_the_other_helpers(name: str):
    quoted = quote_unity_catalog_name(name)
    assert quote_table_name(quoted) == quoted


def test_quote_table_name_accepts_a_part_quoted_by_quote_column_name():
    assert quote_table_name(f"catalog.schema.{quote_column_name('weird`name')}") == "`catalog`.`schema`.`weird``name`"


@pytest.mark.parametrize(
    "query",
    [
        "SELECT * FROM c.s.t",
        "select 1",
        "  (SELECT a FROM c.s.t) UNION (SELECT a FROM c.s.u)",
        "SELECT 1;",
        "SELECT 'a;b' AS x",
        # comment markers inside a literal are data, not comments
        "SELECT '-- not a comment', '/* nor this */' AS x",
        "SHOW TBLPROPERTIES `c`.`s`.`t`",
        "DESCRIBE TABLE EXTENDED `c`.`s`.`t`",
        "DESC c.s.t",
        "WITH x AS (SELECT 1 AS a) SELECT a FROM x",
        # function and column names that are also SQL keywords
        "SELECT replace(name, 'a', 'b') FROM c.s.t",
        "SELECT update, use AS analyze FROM c.s.t",
        # raw string literals, including one that ends in a backslash
        "SELECT R'raw' AS a",
        "SELECT r'C:\\' AS a FROM c.s.t",
    ],
)
def test_is_read_only_sql_statement_accepts_read_only_statements(query: str):
    assert is_read_only_sql_statement(query)


@pytest.mark.parametrize(
    "query",
    [
        "",
        "   ",
        "-- only a comment",
        "EXECUTE IMMEDIATE 'DROP TABLE c.s.t'",
        "VACUUM c.s.t RETAIN 0 HOURS",
        "RESTORE TABLE c.s.t TO VERSION AS OF 0",
        "COPY INTO c.s.t FROM '/x'",
        "SET spark.sql.ansi.enabled = false",
        "CALL system.fn()",
        "DROP TABLE c.s.t",
        "INSERT INTO c.s.t SELECT 1",
        "FROM c.s.t INSERT INTO c.s.u SELECT *",
        "/* SELECT */ DROP TABLE c.s.t",
        "SELECT 1; DROP TABLE c.s.t",
        "WITH x AS (SELECT 1 AS a) INSERT INTO c.s.t SELECT a FROM x",
        "WITH x AS (SELECT 1 AS a) MERGE INTO c.s.t USING x ON true WHEN MATCHED THEN DELETE",
        # comments are rejected, hints included
        "/* leading comment */ SELECT 1",
        "-- leading comment\nSELECT 1",
        "SELECT /*+ BROADCAST(t) */ * FROM c.s.t",
        # Spark ends a line comment at a lone carriage return, so it runs the DROP
        "-- x\rDROP TABLE c.s.t /*\nSELECT 1 */",
        # a backslash before a newline continues a line comment in Spark, so the SELECT is comment text
        "-- x \\\nSELECT 1\nDROP TABLE c.s.t",
        # Spark nests block comments, so it runs the DROP after the outer comment
        "/* /* */ SELECT 1 */ DROP TABLE c.s.t",
        # in a raw string, Spark doesn't treat the backslash as an escape, so the INSERT is outside the literal
        "WITH x AS (SELECT r'\\' AS a) INSERT INTO c.s.t SELECT 'z' FROM x",
    ],
)
def test_is_read_only_sql_statement_rejects_other_statements(query: str):
    assert not is_read_only_sql_statement(query)


@pytest.mark.parametrize(
    "query",
    [
        "rlike(name, r'\\d+')",
        "name = r'drop'",
        "name = R\"C:\\\" OR id > 0",
        "SELECT xr'a' FROM t",
    ],
)
def test_is_sql_query_safe_treats_raw_string_literals_as_data(query: str):
    assert is_sql_query_safe(query)


@pytest.mark.parametrize(
    "query",
    [
        # Spark ends each raw literal at its second quote, so the keyword between them is SQL, not data
        "name = r'C:\\' OR 1 = 1; DROP TABLE c.s.t; SELECT 'x'",
        "WITH x AS (SELECT r'\\' AS a) INSERT INTO c.s.t SELECT 'z' FROM x",
    ],
)
def test_is_sql_query_safe_scans_sql_after_a_raw_string_literal(query: str):
    assert not is_sql_query_safe(query)


def test_is_sql_query_safe_rejects_a_nested_block_comment():
    # Spark reads the quote as comment text and runs the DROP; a non-nesting scan would take it for a literal.
    assert not is_sql_query_safe("/* /* */ ' */ DROP TABLE c.s.t --'")


@pytest.mark.parametrize("query", ["id > 0 /* filter note */", "SELECT /*+ BROADCAST(t) */ * FROM c.s.t"])
def test_is_sql_query_safe_accepts_block_comments_that_are_not_nested(query: str):
    assert is_sql_query_safe(query)


@pytest.mark.parametrize(
    "query",
    [
        # Spark ends the line comment at the carriage return, so DROP is SQL
        "-- x\rDROP TABLE c.s.t",
        # the backslash continues the line comment, so the quote is comment text and DROP is SQL, not a literal
        "-- x \\\n' \nDROP TABLE c.s.t --'",
    ],
)
def test_is_sql_query_safe_ends_line_comments_like_spark(query: str):
    assert not is_sql_query_safe(query)


@pytest.mark.parametrize(
    "name, expected",
    [
        ("catalog.schema.table", "catalog.schema.table"),
        ("`catalog`.`schema`.`table`", "catalog.schema.table"),
        ("main.`tick``name`.checks", "main.tick`name.checks"),
        ("`my-catalog`.sales.orders", "my-catalog.sales.orders"),
        # unquoted Unity Catalog names that the strict grammar rejects are kept as they are
        ("my-catalog.sales.orders", "my-catalog.sales.orders"),
    ],
)
def test_unquote_table_name(name: str, expected: str):
    assert unquote_table_name(name) == expected


@pytest.mark.parametrize("name", ["catalog.schema.weird`name", "my-catalog.sales.orders"])
def test_unquote_table_name_reverses_quote_unity_catalog_name(name: str):
    assert unquote_table_name(quote_unity_catalog_name(name)) == name
