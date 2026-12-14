import pytest

from databricks.labs.dqx.errors import InvalidParameterError
from databricks.labs.dqx.sql_utils import quote_column_name, quote_table_name, quote_unity_catalog_name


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
