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
        "VALUES (1, 2)",
        "TABLE c.s.t",
        "FROM c.s.t SELECT a",
        "WITH x AS (SELECT 1 AS a), y AS (SELECT a FROM x) SELECT a FROM y UNION ALL SELECT a FROM x",
        "SELECT a FROM (SELECT a FROM c.s.t WHERE a IN (SELECT b FROM c.s.u)) AS s",
        # keywords inside string literals, backtick-quoted identifiers and comments are data, not statements
        "SELECT 'DROP TABLE t; CALL x()' AS a",
        "SELECT `insert`, `drop` FROM c.s.t",
        "WITH x AS (SELECT 'INSERT INTO t' AS a) SELECT a FROM x",
        "WITH x AS (SELECT 1 AS a) SELECT a FROM x -- then INSERT INTO c.s.t",
        "SELECT 1 /* ; DELETE FROM c.s.t */",
        # comments are allowed, hints included
        "/* leading comment */ SELECT 1",
        "-- leading comment\nSELECT 1",
        "SELECT /*+ BROADCAST(t) */ * FROM c.s.t",
        "SELECT 1 -- trailing comment",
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
        "CALL system.fn(); SELECT 1",
        "EXECUTE IMMEDIATE 'SELECT 1'",
        "SET spark.databricks.delta.retentionDurationCheck.enabled = false",
        "USE CATALOG other",
        "CACHE TABLE c.s.t",
        "ADD JAR /tmp/x.jar",
        "GRANT SELECT ON TABLE c.s.t TO `user`",
        "REFRESH TABLE c.s.t",
        "BEGIN SELECT 1; END",
        "SELECT 1; SELECT 2",
        "SELECT 1;;",
        # one semicolon is allowed only as the last character, which is what the sql_query check strips
        "SELECT 1; -- a comment after the semicolon",
        "SELECT 1 -- a comment\n; CALL system.fn()",
        "SELECT 1 /* a comment */; CALL system.fn()",
        "SELECT 1; -- a comment\nDROP TABLE c.s.t",
        "WITH x AS (SELECT 1 AS a) DELETE FROM c.s.t",
        "WITH x AS (SELECT 1 AS a) UPDATE c.s.t SET a = 1",
        "WITH x AS (SELECT 1 AS a) INSERT OVERWRITE c.s.t SELECT a FROM x",
        "with x as (select 1 as a) insert into c.s.t select a from x",
        "(WITH x AS (SELECT 1 AS a) INSERT INTO c.s.t SELECT a FROM x)",
        "WITH x AS (SELECT 1 AS a) /* hidden */ INSERT INTO c.s.t SELECT a FROM x",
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


WITH_C = "WITH c AS (SELECT 1 AS a) "


@pytest.mark.parametrize(
    "query",
    [
        "WITH c AS (SELECT 'x' AS s) SELECT replace(s, 'x', 'y') FROM c",
        "WITH c AS (SELECT 1.55 AS d) SELECT truncate(d, 1) FROM c",
        "FROM (SELECT 'x' AS s) SELECT replace(s, 'x', '')",
        WITH_C + "SELECT /*+ MERGE(c) */ * FROM c",
        WITH_C + "SELECT * FROM c -- delete later",
        WITH_C + "SELECT * FROM c /* insert into t */",
        WITH_C + "SELECT * FROM c WHERE 'insert into' <> ''",
        "WITH c AS (SELECT 1 AS `update`) SELECT `update` FROM c",
    ],
)
def test_is_read_only_sql_statement_accepts_data_change_keywords_that_are_not_statements(query: str):
    assert is_read_only_sql_statement(query)


@pytest.mark.parametrize(
    "query",
    [
        WITH_C + "INSERT INTO t SELECT * FROM c",
        WITH_C + "INSERT OVERWRITE t SELECT * FROM c",
        WITH_C + "MERGE INTO t USING c ON true WHEN MATCHED THEN DELETE",
        WITH_C + "UPDATE t SET a = 1",
        WITH_C + "DELETE FROM t",
        "FROM (SELECT 1 AS a) s INSERT INTO t SELECT a",
        "(" + WITH_C + "INSERT INTO t SELECT * FROM c)",
        WITH_C + "/* hidden */ INSERT INTO t SELECT * FROM c",
        # an unquoted column named after a data change keyword is rejected too; quote it in backticks
        "WITH c AS (SELECT 1 AS update) SELECT 1 FROM c",
    ],
)
def test_is_read_only_sql_statement_rejects_a_data_change_after_with_or_from(query: str):
    assert not is_read_only_sql_statement(query)


# Spark upper-cases with Java's rules, which turn the dotless i (U+0131) into I and the long s (U+017F) into S.
NON_ASCII_DATA_CHANGES = [
    WITH_C + "\u0131nsert INTO t SELECT * FROM c",
    "WITH c AS (SELECT 2 AS a) in\u017fert INTO t SELECT * FROM c",
    "FROM (SELECT 3 AS a) s \u0131n\u017fert INTO t SELECT a",
    "\u0131nsert INTO t VALUES (1)",
    "in\u017fert INTO t VALUES (1)",
]


@pytest.mark.parametrize(
    "query",
    [
        *NON_ASCII_DATA_CHANGES,
        "\u017fELECT 1",
        "SELECT \u0131d FROM t",
        "SELECT\u00a0id FROM t",
    ],
)
def test_is_read_only_sql_statement_rejects_non_ascii_characters_outside_literals(query: str):
    assert not is_read_only_sql_statement(query)


@pytest.mark.parametrize(
    "query",
    [
        *NON_ASCII_DATA_CHANGES,
        "u\u017fe default",
        "refre\u017fh table t",
        "opt\u0131mize t",
        "gr\u00f6\u00dfe > 0",
        "id\u00a0> 0",
    ],
)
def test_is_sql_query_safe_rejects_non_ascii_characters_outside_literals(query: str):
    assert not is_sql_query_safe(query)


@pytest.mark.parametrize(
    "query",
    [
        "SELECT 'gr\u00f6\u00dfe \u0131nsert' AS a",
        "SELECT `gr\u00f6\u00dfe` FROM t",
        WITH_C + "SELECT a FROM c -- gr\u00f6\u00dfe \u0131n\u017fert",
        "SELECT /* \u017f */ 1",
    ],
)
def test_is_read_only_sql_statement_accepts_non_ascii_characters_in_literals_and_comments(query: str):
    assert is_read_only_sql_statement(query)


@pytest.mark.parametrize(
    "query",
    ["`gr\u00f6\u00dfe` > 0", "name = 'gr\u00f6\u00dfe'", "id > 0 -- gr\u00f6\u00dfe", "name = r'\u0131nsert'"],
)
def test_is_sql_query_safe_accepts_non_ascii_characters_in_literals_and_comments(query: str):
    assert is_sql_query_safe(query)


# Spark ends a line comment only at a carriage return or a newline, not at these Unicode line separators.
UNICODE_LINE_SEPARATORS = ["\u2028", "\u2029", "\u0085"]


@pytest.mark.parametrize("separator", UNICODE_LINE_SEPARATORS)
def test_is_read_only_sql_statement_keeps_a_unicode_line_separator_inside_a_line_comment(separator: str):
    assert is_read_only_sql_statement(f"SELECT 1 AS a -- note{separator}, 2 AS b")
    assert is_read_only_sql_statement(f"SELECT 1 AS a -- note{separator}\n, 2 AS b")
    assert is_read_only_sql_statement(f"{WITH_C}SELECT a FROM c -- x{separator}INSERT INTO t SELECT 1")


@pytest.mark.parametrize("separator", UNICODE_LINE_SEPARATORS)
def test_sql_guards_reject_a_unicode_line_separator_after_a_line_comment(separator: str):
    query = f"SELECT 1 AS a -- note\n{separator}, 2 AS b"
    assert not is_read_only_sql_statement(query)
    assert not is_sql_query_safe(query)


@pytest.mark.parametrize(
    "query",
    [
        "SELECT 'it\\'s gr\u00f6\u00dfe \u0131nsert' AS a, 1 AS b",
        "SELECT 'it''s gr\u00f6\u00dfe \u0131nsert' AS a, 1 AS b",
        'SELECT "gr\u00f6\u00dfe \\" \u0131nsert" AS a, 1 AS b',
        'SELECT "gr\u00f6\u00dfe "" \u0131nsert" AS a, 1 AS b',
        'SELECT "gr\u00f6\u00dfe \' \u0131nsert" AS a, 1 AS b',
        "SELECT r'gr\u00f6\u00dfe\\' AS a, 1 AS b",
        "SELECT 'gr\u00f6\u00dfe\\\\' AS a, 1 AS b",
    ],
)
def test_sql_guards_accept_non_ascii_characters_in_escaped_and_double_quoted_literals(query: str):
    assert is_read_only_sql_statement(query)
    assert is_sql_query_safe(query)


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
