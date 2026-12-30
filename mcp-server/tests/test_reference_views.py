"""Reference tables are exposed through full views, and checks reach DQX unchanged."""

import copy
import traceback

import pytest
from server.reference_views import build_reference_views

REFERENCE_FUNCTIONS = ("foreign_key", "compare_datasets", "has_valid_schema", "aggr_matches_dataset")
REFERENCE = "cat.sch.parent"
VIEW = "cat.tmp.v_1234567890_abcdef123456"


def make_check(reference: object = REFERENCE, function: str = "foreign_key", **extra_arguments: object) -> dict:
    arguments = {"ref_table": reference, **extra_arguments}
    return {"name": "reference_check", "criticality": "error", "check": {"function": function, "arguments": arguments}}


class RecordingViews:
    """Records the sources views are created over, returning a distinct view per call."""

    def __init__(self) -> None:
        self.sources: list[str] = []

    def __call__(self, source: str) -> str:
        self.sources.append(source)
        return f"cat.tmp.v_1234567890_{len(self.sources):012d}"


@pytest.mark.parametrize("function", REFERENCE_FUNCTIONS)
def test_each_reference_table_gets_a_full_view_and_checks_are_unchanged(function: str) -> None:
    checks = [make_check(function=function)]
    original = copy.deepcopy(checks)
    views = RecordingViews()

    ref_views = build_reference_views(checks, views)

    assert views.sources == [REFERENCE]
    assert ref_views == {REFERENCE: "cat.tmp.v_1234567890_000000000001"}
    assert checks == original


def test_distinct_tables_get_one_view_each_in_first_occurrence_order() -> None:
    views = RecordingViews()
    ref_views = build_reference_views([make_check(), make_check("cat.sch.other"), make_check()], views)
    assert views.sources == [REFERENCE, "cat.sch.other"]
    assert list(ref_views) == [REFERENCE, "cat.sch.other"]


def test_names_differing_only_by_case_share_one_view_under_each_spelling() -> None:
    views = RecordingViews()
    ref_views = build_reference_views([make_check(), make_check("CAT.Sch.Parent")], views)
    shared = "cat.tmp.v_1234567890_000000000001"
    assert views.sources == [REFERENCE]
    assert ref_views == {REFERENCE: shared, "CAT.Sch.Parent": shared}


@pytest.mark.parametrize("reference", (REFERENCE, "Cat.Sch.Parent"))
def test_self_reference_reuses_the_monitored_full_view(reference: str) -> None:
    def create_view(table: str) -> str:
        raise AssertionError("The full monitored view should be reused")

    ref_views = build_reference_views(
        [make_check(reference)], create_view, monitored_table_fqn=REFERENCE, monitored_view_fqn=VIEW
    )
    assert ref_views == {reference: VIEW}


@pytest.mark.parametrize(
    "check",
    [
        {},
        {"check": "malformed"},
        {"check": {"function": "foreign_key", "arguments": None}},
        {"check": {"function": "is_not_null", "arguments": {"column": "id"}}},
        make_check(""),
        make_check("  "),
        make_check(None),
        make_check(42),
    ],
)
def test_checks_without_a_reference_table_create_no_view(check: dict) -> None:
    def create_view(table: str) -> str:
        raise AssertionError("A check without a reference table must not create a view")

    assert not build_reference_views([check], create_view)


def test_conflicting_reference_arguments_reach_dqx_unchanged() -> None:
    """DQX rejects ref_table with ref_df_name. The server exposes the table and leaves the check to DQX."""
    checks = [make_check(ref_df_name="user_reference")]
    original = copy.deepcopy(checks)
    views = RecordingViews()

    assert build_reference_views(checks, views) == {REFERENCE: "cat.tmp.v_1234567890_000000000001"}
    assert checks == original


@pytest.mark.parametrize(
    "reference", ("sch.parent", "cat.sch.`parent`", "cat.sch.parent-table", "cat.sch.bad\nname", "cat.sch.bad\x1bname")
)
def test_invalid_names_fail_without_creating_a_view_or_echoing_the_name(reference: str) -> None:
    def create_view(table: str) -> str:
        raise AssertionError("An invalid reference must fail before view creation")

    with pytest.raises(ValueError, match="Invalid reference table name in check at index 1") as error:
        build_reference_views([{"check": {}}, make_check(reference)], create_view)

    rendered = "".join(traceback.format_exception(error.value))
    assert "Only alphanumeric" not in rendered  # The underlying validator's raw error is suppressed.
    assert reference not in rendered  # The untrusted name is never echoed, so no sanitizer is relied on.


def test_creation_error_names_the_table_and_keeps_the_original_cause() -> None:
    original = RuntimeError("warehouse unavailable")

    def create_view(reference: str) -> str:
        raise original

    with pytest.raises(RuntimeError, match="cat.sch.parent") as error:
        build_reference_views([make_check()], create_view)
    assert "warehouse availability" in str(error.value)
    assert "warehouse unavailable" in "".join(traceback.format_exception(error.value))


# ── SQL-expression table reference extraction ────────────────────────────────


def sql_expression_check(expression: str) -> dict:
    """Build a sql_expression check dict with the given SQL expression."""
    return {"name": "expr_check", "criticality": "error", "check": {"function": "sql_expression", "arguments": {"expression": expression}}}


def sql_query_check(query: str) -> dict:
    """Build a sql_query check dict with the given SQL query."""
    return {"name": "query_check", "criticality": "error", "check": {"function": "sql_query", "arguments": {"query": query}}}


def test_sql_expression_table_reference_gets_an_obo_view() -> None:
    """A table referenced in a sql_expression argument gets a definer's-rights view."""
    views = RecordingViews()
    checks = [sql_expression_check("col IN (SELECT id FROM cat.sch.lookup_table)")]

    ref_views = build_reference_views(checks, views)

    assert views.sources == ["cat.sch.lookup_table"]
    assert "cat.sch.lookup_table" in ref_views


def test_sql_query_table_reference_gets_an_obo_view() -> None:
    """A table referenced in a sql_query argument gets a definer's-rights view."""
    views = RecordingViews()
    checks = [sql_query_check("SELECT * FROM cat.sch.source_table WHERE col > 0")]

    ref_views = build_reference_views(checks, views)

    assert views.sources == ["cat.sch.source_table"]
    assert "cat.sch.source_table" in ref_views


def test_sql_expression_join_reference_gets_a_view() -> None:
    """A table referenced via JOIN in a sql_expression subquery gets a view."""
    views = RecordingViews()
    checks = [sql_expression_check("col IN (SELECT a.id FROM cat.sch.a JOIN cat.sch.b ON a.id = b.id)")]

    ref_views = build_reference_views(checks, views)

    assert set(views.sources) == {"cat.sch.a", "cat.sch.b"}


def test_non_fully_qualified_sql_references_are_ignored() -> None:
    """One- and two-part table names in SQL arguments are skipped (ambiguous without active catalog)."""
    views = RecordingViews()
    checks = [sql_expression_check("col IN (SELECT id FROM bare_table)")]

    ref_views = build_reference_views(checks, views)

    assert views.sources == []
    assert ref_views == {}


def test_sql_reference_inside_literal_is_not_treated_as_a_table() -> None:
    """A table name inside a string literal must not be treated as a real reference."""
    views = RecordingViews()
    checks = [sql_expression_check("col = 'FROM cat.sch.not_a_table'")]

    ref_views = build_reference_views(checks, views)

    assert views.sources == []


def test_sql_reference_inside_comment_is_not_treated_as_a_table() -> None:
    """A table name inside a comment must not be treated as a real reference."""
    views = RecordingViews()
    checks = [sql_expression_check("-- FROM cat.sch.not_a_table\ncol = 1")]

    ref_views = build_reference_views(checks, views)

    assert views.sources == []


def test_sql_expression_tables_and_ref_table_share_one_view_per_name() -> None:
    """When a sql_expression references the same table as ref_table, only one view is created."""
    views = RecordingViews()
    checks = [
        make_check(REFERENCE),
        sql_expression_check(f"col IN (SELECT id FROM {REFERENCE})"),
    ]

    ref_views = build_reference_views(checks, views)

    assert views.sources == [REFERENCE]  # only one view created
    assert ref_views[REFERENCE] == ref_views[REFERENCE]


def test_sql_expression_access_denied_raises_runtime_error() -> None:
    """When OBO view creation fails (caller lacks SELECT), a RuntimeError is raised."""
    def create_view(source: str) -> str:
        raise PermissionError("PERMISSION_DENIED: SELECT denied")

    checks = [sql_expression_check("col IN (SELECT id FROM cat.sch.restricted)")]

    with pytest.raises(RuntimeError, match="cat.sch.restricted"):
        build_reference_views(checks, create_view)


def test_sql_expression_referencing_mcp_temp_schema_is_rejected() -> None:
    """A check that references a table in the MCP temp schema is rejected before job submission."""
    views = RecordingViews()
    checks = [sql_expression_check("col IN (SELECT id FROM mycat.dqx_mcp_tmp.some_view)")]

    with pytest.raises(ValueError, match="restricted MCP-owned schema"):
        build_reference_views(
            checks,
            views,
            restricted_catalog="mycat",
            restricted_schema_prefix="dqx_mcp_",
        )

    assert views.sources == []  # no view was created before the rejection


def test_sql_expression_referencing_mcp_user_schema_is_rejected() -> None:
    """A check that references a table in a per-user MCP schema is rejected."""
    views = RecordingViews()
    checks = [sql_expression_check("col IN (SELECT id FROM mycat.dqx_mcp_user123_abcd1234.results)")]

    with pytest.raises(ValueError, match="restricted MCP-owned schema"):
        build_reference_views(
            checks,
            views,
            restricted_catalog="mycat",
            restricted_schema_prefix="dqx_mcp_",
        )


def test_sql_reference_in_different_catalog_bypasses_mcp_schema_restriction() -> None:
    """The schema restriction only applies to the designated catalog; other catalogs are fine."""
    views = RecordingViews()
    checks = [sql_expression_check("col IN (SELECT id FROM othercat.dqx_mcp_tmp.shared)")]

    # Restriction is only for 'mycat', not 'othercat'
    ref_views = build_reference_views(
        checks,
        views,
        restricted_catalog="mycat",
        restricted_schema_prefix="dqx_mcp_",
    )

    assert views.sources == ["othercat.dqx_mcp_tmp.shared"]
    assert "othercat.dqx_mcp_tmp.shared" in ref_views


def test_sql_expression_tables_in_checks_are_unchanged_after_processing() -> None:
    """The checks list is never mutated by build_reference_views."""
    checks = [sql_expression_check("col IN (SELECT id FROM cat.sch.lookup)")]
    original = copy.deepcopy(checks)
    views = RecordingViews()

    build_reference_views(checks, views)

    assert checks == original
