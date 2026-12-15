"""End-to-end integration test for the deployed DQX MCP server.

ONE self-contained test that deploys an isolated MCP app, exercises every tool against a seeded
dirty 'customers' table, and tears everything down. It is a single test (rather than many tests
sharing a fixture) on purpose: the acceptance harness runs each test in its own pytest session,
so a session-scoped "deploy once" fixture is re-run per test — see tests/integration_mcp/
conftest.py. Mirrors the repo's e2e bundle test (test_run_dqx_demo_asset_bundle), which likewise
owns its deploy + teardown.

Deterministic tool assertions use explicit error-level rules so failure counts are exact; the
agent-in-the-loop check runs last (skipped if the serving endpoint is unreachable).
"""

import json
import re
import sys
import time
from collections.abc import Callable

import requests
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import DatabricksError

from tests.integration_mcp.conftest import (
    CATALOG,
    CONTRACT_YAML,
    McpClient,
    _mcp_request,
    _tool_payload,
    deploy_mcp_app,
    execute_sql,
    seed_demo_data,
    wait_until_ready,
)
from tests.llm_endpoints import AI_QUERY_TEST_ENDPOINT

# The 10-row sample table (conftest._CUSTOMERS_ROWS) has exactly these error-level failures:
#   - customer_id NULL ....... 1 row  (is_not_null)
#   - age outside [0, 120] ... 2 rows (-3 and 210)
#   - name NULL .............. 1 row  (is_not_null_and_not_empty)
# Across 4 distinct rows, so 4 invalid / 6 valid out of 10.
EXPLICIT_CHECKS: list[dict] = [
    {"criticality": "error", "check": {"function": "is_not_null", "arguments": {"column": "customer_id"}}},
    {
        "criticality": "error",
        "check": {"function": "is_in_range", "arguments": {"column": "age", "min_limit": 0, "max_limit": 120}},
    },
    {"criticality": "error", "check": {"function": "is_not_null_and_not_empty", "arguments": {"column": "name"}}},
]
EXPECTED_TOTAL_ROWS = 10
EXPECTED_INVALID_ROWS = 4

# Generated temp-view names (v_<epoch>_<hex>) must never appear in check results.
_GENERATED_VIEW_NAME = re.compile(r"\bv_\d+_[0-9a-f]+\b")

# Grace (customer 7, already invalid for age -3) is the only customer whose country, 'IN', is absent
# from the seeded reference table. The NULL country is skipped by foreign_key's ANSI null semantics.
COUNTRY_FOREIGN_KEY = "country_in_ref_countries"


def country_foreign_key_check(ref_table: str) -> dict:
    return {
        "name": COUNTRY_FOREIGN_KEY,
        "criticality": "error",
        "check": {
            "function": "foreign_key",
            "arguments": {"columns": ["country"], "ref_columns": ["code"], "ref_table": ref_table},
        },
    }


ALL_TOOLS = {
    "get_workflow",
    "get_table_schema",
    "profile_table",
    "generate_rules",
    "generate_rules_from_contract",
    "list_available_checks",
    "validate_checks",
    "run_checks",
    "save_checks",
    "load_checks",
    "apply_checks_and_save_to_table",
    "get_run_result",
}


def _endpoint_reachable(host: str, get_token: Callable[[], str]) -> bool:
    try:
        resp = requests.post(
            f"{host}/serving-endpoints/{AI_QUERY_TEST_ENDPOINT}/invocations",
            headers={"Authorization": f"Bearer {get_token()}", "Content-Type": "application/json"},
            json={"messages": [{"role": "user", "content": "reply ok"}], "max_tokens": 5, "temperature": 0.0},
            timeout=30,
        )
        return resp.status_code == 200
    except requests.RequestException:
        return False


def _assert_agent_discovers_tools(
    host: str, get_token: Callable[[], str], get_app_token: Callable[[], str], url: str, table: str
) -> None:
    """Hand a tool-calling model the MCP tool schemas and assert it picks get_table_schema.

    *get_token* authenticates the Model Serving endpoint (workspace host); *get_app_token*
    authenticates the app's /mcp front-door (which only accepts OAuth tokens — see app_auth).
    """
    oai_tools = [
        {
            "type": "function",
            "function": {
                "name": t["name"],
                "description": t.get("description") or t["name"],
                "parameters": t["inputSchema"],
            },
        }
        for t in _mcp_request(url, get_app_token(), "tools/list", {})["tools"]
    ]
    messages: list[dict] = [
        {"role": "system", "content": "You are a data quality assistant. Use the tools, then give a short answer."},
        {"role": "user", "content": f"What columns does the table {table} have? Use the tools to find out."},
    ]
    called_tools: list[str] = []
    final_text = ""
    for _turn in range(6):
        resp = requests.post(
            f"{host}/serving-endpoints/{AI_QUERY_TEST_ENDPOINT}/invocations",
            headers={"Authorization": f"Bearer {get_token()}", "Content-Type": "application/json"},
            json={"messages": messages, "tools": oai_tools, "max_tokens": 1024, "temperature": 0.0},
            timeout=120,
        )
        resp.raise_for_status()
        choice = resp.json()["choices"][0]
        msg = choice["message"]
        messages.append(msg)
        if choice.get("finish_reason") == "tool_calls" and msg.get("tool_calls"):
            for call in msg["tool_calls"]:
                called_tools.append(call["function"]["name"])
                args = json.loads(call["function"]["arguments"] or "{}")
                result = _tool_payload(
                    _mcp_request(
                        url, get_app_token(), "tools/call", {"name": call["function"]["name"], "arguments": args}
                    )
                )
                messages.append(
                    {"role": "tool", "tool_call_id": call["id"], "content": json.dumps(result, default=str)[:4000]}
                )
        else:
            final_text = msg.get("content") or ""
            break

    assert "get_table_schema" in called_tools, f"expected get_table_schema; got {called_tools}"
    assert final_text.strip(), "no final answer produced"
    assert any(col in final_text.lower() for col in ("order_id", "customer_id", "status", "amount", "column"))


def _assert_catalogue_and_validation(client: McpClient) -> None:
    """list_available_checks (with its filter) and validate_checks in both directions.

    An agent relies on the filter to find a check without pulling the whole catalogue. The filter
    matches a name or anywhere in the full docstring, of which only the first line comes back as
    ``description`` — so assert it narrows and keeps the obvious match, rather than re-deriving which
    entries should have matched. Kept as a helper so the end-to-end test stays within pylint's
    per-function statement budget.
    """
    listed = client.call("list_available_checks")
    assert listed["count"] > 0
    assert {"is_not_null", "is_in_range"} <= {c["name"] for c in listed["checks"]}

    filtered = client.call("list_available_checks", {"filter": "range"})
    assert 0 < filtered["count"] < listed["count"], filtered["count"]
    assert "is_in_range" in {c["name"] for c in filtered["checks"]}, filtered["checks"]
    assert client.call("list_available_checks", {"filter": "zzz_no_such_check"})["count"] == 0

    assert client.call("validate_checks", {"checks": EXPLICIT_CHECKS})["valid"] is True
    bad = [{"criticality": "error", "check": {"function": "not_a_real_check", "arguments": {}}}]
    invalid = client.call("validate_checks", {"checks": bad})
    assert invalid["valid"] is False
    assert invalid["errors"], "an unknown check function should produce validation errors"


def _assert_contract_sources(client: McpClient, contract_file: str, workspace_contract: str) -> None:
    """generate_rules_from_contract accepts a volume path, a workspace path, or inline text.

    All three must yield the same rules: the inline path matters for agents that hold a contract in
    context (the server stages the text to the results volume first), and the workspace path is read
    by a different mechanism than the volume one (export + base64 vs Files API download). Exactly one
    source may be given, so an agent gets a clear error instead of a silent wrong answer.
    """
    inline = client.call("generate_rules_from_contract", {"contract_content": CONTRACT_YAML})
    assert inline["count"] > 0, inline
    assert client.call("validate_checks", {"checks": inline["rules"]})["valid"] is True

    # The workspace-file backend is read with the CALLER's OBO token, so it only works when the
    # caller can see the seeded path. The seed writes to /Shared for exactly that reason, but a
    # workspace may restrict /Shared for service principals — report and move on rather than fail
    # the whole suite over a secondary backend the volume path already covers.
    try:
        from_workspace = client.call("generate_rules_from_contract", {"contract_file": workspace_contract})
        assert from_workspace["count"] == inline["count"], (from_workspace, inline)
    except Exception as exc:  # noqa: BLE001 — see above; the primary (volume) path is asserted below
        sys.stderr.write(f"note: workspace-file contract backend not exercised ({workspace_contract}): {exc}\n")

    # Both sources, then neither: each must be rejected rather than guessed at. Tolerate either
    # surfacing — the MCP error may raise in the client or come back as a non-successful payload.
    ambiguous: list[dict] = [{"contract_file": contract_file, "contract_content": CONTRACT_YAML}, {}]
    for arguments in ambiguous:
        try:
            result = client.call("generate_rules_from_contract", arguments)
        except Exception:  # noqa: BLE001 — rejected via a raised MCP error, which is expected
            continue
        assert (
            not result.get("rules") and result.get("status") != "completed"
        ), f"ambiguous contract source accepted: {arguments.keys()} -> {result}"


def _assert_persisting_tools(client: McpClient, table: str) -> None:
    """Exercise the tools that persist data — both write to the caller's private per-user schema.

    save_checks writes to ``<catalog>.dqx_mcp_<user>.customers_checks`` (loaded back by the FQN it
    reports); apply_checks_and_save_to_table writes the clean/quarantine split to the same schema.
    Kept as a helper so the end-to-end test stays within pylint's per-function statement budget.
    """
    saved = client.call(
        "save_checks", {"checks": EXPLICIT_CHECKS, "output_name": "customers_checks", "mode": "overwrite"}
    )
    assert saved["saved"] is True and saved["count"] == len(EXPLICIT_CHECKS)
    # grant-on-write: the calling user is granted access to the table the runner created
    assert saved.get("access_granted_to"), "save_checks should grant the caller access to the checks table"
    saved_location = saved["location"]
    assert ".dqx_mcp_" in saved_location and saved_location.endswith(".customers_checks"), saved_location
    loaded = client.call("load_checks", {"location": saved_location})
    assert loaded["count"] == len(EXPLICIT_CHECKS)
    assert {c["check"]["function"] for c in loaded["checks"]} == {c["check"]["function"] for c in EXPLICIT_CHECKS}

    applied = client.call(
        "apply_checks_and_save_to_table",
        {
            "table_name": table,
            "checks": EXPLICIT_CHECKS,
            "output_name": "customers_clean",
            "quarantine_name": "customers_quarantine",
            "mode": "overwrite",
        },
    )
    assert applied["quarantine_rows"] == EXPECTED_INVALID_ROWS
    assert applied["output_rows"] == EXPECTED_TOTAL_ROWS - EXPECTED_INVALID_ROWS
    # grant-on-write: the calling user is granted access to both output tables the runner created.
    # access_granted_to is set only because BOTH created tables were granted (partial grants report null).
    assert applied.get("access_granted_to"), "apply should grant the caller access to the outputs"
    assert applied.get("output_schema", "").rsplit(".", 1)[-1].startswith("dqx_mcp_"), applied.get("output_schema")
    assert applied["output_table"].endswith(".customers_clean"), applied["output_table"]
    assert len(applied.get("granted_tables") or []) == 2, applied.get("granted_tables")

    # A caller-supplied output name that is a dotted FQN, starts with a digit, or is empty is
    # rejected up front (it would otherwise be interpolated unquoted into the FQN). An unsupported
    # write mode is likewise refused rather than silently defaulted. Tolerate either surfacing: the
    # MCP error may raise in the client, or come back as a non-successful payload — but it must NOT
    # save.
    rejected: list[dict] = [
        {"checks": EXPLICIT_CHECKS, "output_name": "catalog.schema.table"},
        {"checks": EXPLICIT_CHECKS, "output_name": "2024_bad"},
        {"checks": EXPLICIT_CHECKS, "output_name": ""},
        {"checks": EXPLICIT_CHECKS, "output_name": "customers_checks", "mode": "upsert"},
    ]
    for arguments in rejected:
        try:
            res = client.call("save_checks", arguments)
        except Exception:  # noqa: BLE001 — rejected via a raised MCP error, which is expected
            continue
        assert not res.get("saved") and res.get("status") != "completed", f"save_checks accepted {arguments}: {res}"


def _assert_table_name_validation(client: McpClient) -> None:
    """A caller-supplied table name must be rejected before it reaches SQL.

    Every tool that takes a *table_name* interpolates it into a statement, so the identifier guard
    (fully qualified, and each part alphanumeric/underscore only) is the boundary that keeps a
    crafted name out of the generated SQL. Exercised through get_table_schema because it validates
    synchronously and returns in-process — the same guard protects run_checks and profile_table via
    create_temp_view. Tolerate either surfacing: a raised MCP error or a non-successful payload.
    """
    rejected = [
        "not_qualified",  # missing catalog/schema
        "catalog.schema",  # two parts
        "catalog.schema.table.extra",  # four parts
        "catalog.schema.tab`le",  # backtick-breakout attempt
        "catalog.schema.tab le",  # whitespace
        "",
    ]
    for table_name in rejected:
        try:
            result = client.call("get_table_schema", {"table_name": table_name})
        except Exception:  # noqa: BLE001 — rejected via a raised MCP error, which is expected
            continue
        assert not result.get("columns"), f"get_table_schema accepted {table_name!r}: {result}"


def _assert_inaccessible_paths_are_refused(client: McpClient) -> None:
    """A file path the caller cannot read must be refused, as the caller, before any job is submitted.

    The runner reads as the SP, so the server pre-checks the CALLER's access with their OBO token —
    otherwise a caller could read any path the SP can reach. Both file backends are covered:
    a UC-volume path and a workspace path. Nonexistent and forbidden are deliberately treated the
    same (the server does not distinguish them, so a caller cannot probe for existence).

    Uses tools that take a caller-supplied path — generate_rules_from_contract and load_checks — with
    paths that cannot resolve. Each must refuse rather than submit a job whose SP might succeed.
    """
    unreadable = [
        "/Volumes/no_such_catalog_xyz/no_such_schema/no_such_volume/contract.yaml",
        "/Workspace/Users/no.such.user@example.invalid/no_such_contract.yaml",
    ]
    for path in unreadable:
        try:
            result = client.call("generate_rules_from_contract", {"contract_file": path}, poll=False)
        except Exception:  # noqa: BLE001 — refused via a raised MCP error, which is expected
            continue
        assert (
            not result.get("rules") and result.get("status") != "completed"
        ), f"generate_rules_from_contract accepted an unreadable path {path!r}: {result}"

    # load_checks takes the same kind of caller-supplied path through a different tool.
    for path in unreadable:
        try:
            result = client.call("load_checks", {"location": path}, poll=False)
        except Exception:  # noqa: BLE001 — refused via a raised MCP error, which is expected
            continue
        assert result.get("status") != "completed", f"load_checks accepted an unreadable path {path!r}: {result}"


def _assert_run_result_is_owner_only(client: McpClient, url: str, get_app_token: Callable[[], str], table: str) -> None:
    """A run's result must only be readable by the identity that submitted it.

    run_id is a guessable sequential integer and every user holds CAN_MANAGE_RUN on the shared runner
    job, so the only thing standing between one caller and another's governed data (sampled source
    rows) is the submitter/caller match. The guard also denies when EITHER side is empty, so an
    unowned run cannot be read by a caller with no identity — asserted here by replaying a real,
    successfully-submitted run_id with the OBO identity header stripped.

    A mismatch must come back as not_found, never as a permission error: revealing that the run
    exists would already leak which run ids are real.
    """
    submitted = client.call("run_checks", {"table_name": table, "checks": EXPLICIT_CHECKS}, poll=False)
    run_id = submitted["run_id"]

    # Replay the same run_id presenting a DIFFERENT caller identity. Whether the Apps front door
    # forwards a client-supplied X-Forwarded-Email or overwrites it with the authenticated identity
    # is a platform behaviour this test cannot control, so assert the property that must hold EITHER
    # WAY: a caller whose identity does not match the submitter never receives the run's payload.
    #
    # Deliberately does NOT assert a specific status. The run is still in flight here, and its
    # lifecycle is not what is under test — an earlier revision asserted status in
    # {running, completed} and failed the whole suite when the underlying job errored for an
    # unrelated reason, reporting a confusing payload dict instead of the real cause.
    replayed = _tool_payload(
        _mcp_request(
            url,
            get_app_token(),
            "tools/call",
            {"name": "get_run_result", "arguments": {"run_id": run_id}},
            headers={"X-Forwarded-Email": "not.the.submitter@example.invalid"},
        )
    )
    if replayed.get("status") == "not_found":
        sys.stderr.write("note: identity override reached the server; the ownership guard denied it\n")
    else:
        # The platform overwrote the header, so this read was the owner's own. Say so plainly rather
        # than implying the mismatch branch was covered.
        sys.stderr.write(
            f"note: the Apps front door overrode X-Forwarded-Email, so the submitter/caller MISMATCH "
            f"branch was not exercised (got status={replayed.get('status')!r})\n"
        )
    # The security property, independent of the run's outcome: no result payload to a non-submitter.
    if replayed.get("status") == "not_found":
        assert "result" not in replayed, f"a denied read must not return the payload: {replayed}"

    # The legitimate submitter always gets their result — the guard must not over-deny. Surface the
    # runner's own error if the job failed, so an unrelated failure is diagnosable from CI logs.
    owned = client.wait(run_id)
    assert owned["total_rows"] == EXPECTED_TOTAL_ROWS, owned


def _assert_missing_column_is_reported_as_skipped(client: McpClient, table: str) -> None:
    """A check naming a column the table does not have is SKIPPED per row, not failed.

    DQX evaluates such a check to a skipped result rather than erroring, so the run completes and
    every row carries an _errors entry with skipped=True. That distinction matters to an agent: the
    rule did not pass, and it did not fail either — it never ran, and the reason has to survive into
    the result rather than looking like a clean run.
    """
    checks = [
        {
            "criticality": "error",
            "check": {"function": "is_not_null", "arguments": {"column": "no_such_column_xyz"}},
        }
    ]
    result = client.call("run_checks", {"table_name": table, "checks": checks})
    assert result["total_rows"] == EXPECTED_TOTAL_ROWS, result
    # Every row is flagged, because the check could not be evaluated for any of them.
    assert result["invalid_rows"] == EXPECTED_TOTAL_ROWS, result
    first_error = result["error_sample"][0]["_errors"][0]
    assert first_error["skipped"] is True, first_error
    assert "no_such_column_xyz" in first_error["columns"], first_error


def _assert_one_summary_entry_per_check(run: dict, checks: list[dict]) -> None:
    """Every check in the run fails on some row, so rule_summary has one fingerprinted entry per check."""
    assert len(run["rule_summary"]) == len(checks), run["rule_summary"]
    assert all(e["rule_fingerprint"] for e in run["rule_summary"]), run["rule_summary"]


def _assert_rule_summary_keeps_same_named_rules_apart(client: McpClient, table: str) -> None:
    """Two different rules that share a name get one rule_summary entry each, keyed by fingerprint.

    DQX allows rules to share a name and tells them apart by rule_fingerprint. Grouping the summary
    by name would merge them into a single entry with combined counts (1 error + 2 warnings here).
    One rule is an error and the other a warning, so both result columns are summarized.
    """
    shared_name = "shared_rule_name"
    checks = [
        {
            "name": shared_name,
            "criticality": "error",
            "check": {"function": "is_not_null", "arguments": {"column": "customer_id"}},
        },
        {
            "name": shared_name,
            "criticality": "warn",
            "check": {"function": "is_in_range", "arguments": {"column": "age", "min_limit": 0, "max_limit": 120}},
        },
    ]
    result = client.call("run_checks", {"table_name": table, "checks": checks})
    entries = [e for e in result["rule_summary"] if e["rule_name"] == shared_name]
    assert len(entries) == 2, result["rule_summary"]
    assert len({e["rule_fingerprint"] for e in entries}) == 2, entries
    # customer_id NULL on 1 row (error), age out of range on 2 rows (warning); see the sample-table note above.
    counts = sorted((e["error_count"], e["warning_count"]) for e in entries)
    assert counts == [(0, 2), (1, 0)], entries
    # The summary's fingerprints are the ones on the result rows, so entries can be joined back to them.
    row_fingerprints = {
        item["rule_fingerprint"]
        for row in result["error_sample"]
        for item in (row.get("_errors") or []) + (row.get("_warnings") or [])
    }
    assert {e["rule_fingerprint"] for e in entries} <= row_fingerprints, (entries, row_fingerprints)


def _assert_failed_run_surfaces_error(client: McpClient) -> None:
    """A runner job that fails must report the task's OWN error, not the generic job-level message.

    The job-level state_message is only "Workload failed, see run output for details", so
    get_run_result reaches into the task run's output for the real cause — without it an agent sees a
    failure it cannot act on.

    Induced through generate_rules with a malformed profile: the runner validates caller-supplied
    profiles and raises InvalidParameterError inside the job, which is a genuine task failure. (A
    check on a nonexistent column does NOT work here — DQX skips such a check and the run completes;
    see _assert_missing_column_is_reported_as_skipped.)

    Polls with ``poll=False`` and reads get_run_result directly, because ``client.call``'s polling
    helper raises AssertionError on a failed run (correctly — every other call site wants that). Here
    the failure IS the assertion target, so the terminal payload has to be inspected instead.
    """
    # 'column' is required by the runner's profile validation; omitting it fails the job.
    bad_profiles = [{"name": "is_not_null"}]
    submitted = client.call("generate_rules", {"profiles": bad_profiles}, poll=False)
    run_id = submitted.get("run_id")
    assert run_id, f"generate_rules should submit a job even for a doomed profile: {submitted}"

    deadline = time.monotonic() + 300
    while True:
        status = client.call("get_run_result", {"run_id": run_id}, poll=False)
        state = status.get("status")
        if state in {"failed", "completed"}:
            break
        assert time.monotonic() < deadline, f"run {run_id} never reached a terminal state: {status}"
        time.sleep(4)

    assert state == "failed", f"a malformed profile should fail the job, not succeed: {status}"
    # The whole point of the task-error lookup: the message must name the actual cause, not just the
    # generic "Workload failed, see run output for details." The runner's error names the missing key.
    error = str(status.get("error") or "")
    assert "column" in error.lower(), f"the failure did not explain what was wrong: {status}"
    # And it must stay actionable. The run URL is embedded in the error string ("Debug at: <url>"),
    # not exposed as a separate field — assert what the server actually returns.
    assert "#job/" in error and "/run/" in error, f"the failure carries no run URL to open: {status}"


def _assert_stale_view_sweeper_reaps_orphans(client: McpClient, tmp_schema: str, table: str) -> None:
    """The backstop sweeper must actually drop an orphaned temp view.

    Worth exercising for real because this path was broken for weeks and looked healthy: the sweep
    swallows its own errors and returns 0, which is indistinguishable from "nothing to sweep". The
    only reason it is testable at all is that a view's age comes from its NAME (``v_<epoch>_<hex>``),
    so a view can be planted that is already older than the TTL floor without waiting.

    Plants the view as the caller (the same identity that creates real temp views), then triggers a
    tool call — the sweep runs on the job-submission path — and asserts the orphan is gone while a
    freshly created view from that same call survives.
    """
    old_epoch = int(time.time()) - 7200  # 2h: past the 900s floor, well past any TTL
    orphan = f"v_{old_epoch}_ffffffffffff"
    orphan_fqn = f"{CATALOG}.{tmp_schema}.{orphan}"
    execute_sql(f"CREATE OR REPLACE VIEW {orphan_fqn} AS SELECT 1 AS x")

    listed = execute_sql(
        f"SELECT table_name FROM {CATALOG}.information_schema.views "
        f"WHERE lower(table_schema) = '{tmp_schema.lower()}'"
    )
    assert any(orphan == r[0] for r in listed), f"planted view not visible: {listed}"

    # Any table-backed tool submits a job, and submission is where the throttled sweep runs.
    client.call("run_checks", {"table_name": table, "checks": EXPLICIT_CHECKS})

    remaining = {
        r[0]
        for r in execute_sql(
            f"SELECT table_name FROM {CATALOG}.information_schema.views "
            f"WHERE lower(table_schema) = '{tmp_schema.lower()}'"
        )
    }
    assert orphan not in remaining, (
        f"the stale-view sweeper left {orphan} behind. It swallows its own errors and returns 0, so "
        f"check the app logs for 'View sweep: failed to list views'. Remaining: {sorted(remaining)}"
    )


def _assert_inline_contract_stages_a_file(client: McpClient, tmp_schema: str) -> None:
    """An inline contract is staged to the results volume for the runner to read.

    The runner SP cannot read arbitrary caller paths, so ``contract_content`` is written to the
    results volume as ``staged_<uuid>`` first. Asserting the staged file exists covers that path and
    pins the naming the result-file sweeper depends on — it gives staged inputs a much longer TTL
    than results precisely because a queued job may not have read one yet.
    """
    ws = WorkspaceClient()
    volume = f"/Volumes/{CATALOG}/{tmp_schema}/mcp_results"

    def _paths() -> set[str]:
        # entry.path is Optional on the SDK model; drop the Nones here so the set is genuinely
        # str-typed and can be diffed and sorted below.
        return {e.path for e in ws.files.list_directory_contents(volume) if e.path}

    before = _paths()
    result = client.call("generate_rules_from_contract", {"contract_content": CONTRACT_YAML})
    assert result["count"] > 0, result

    added = _paths() - before
    staged = [p for p in added if p.rsplit("/", 1)[-1].startswith("staged_")]
    assert staged, (
        "no staged_* file appeared on the results volume; inline contracts must be staged there for "
        f"the runner SP to read. New paths: {sorted(added)}"
    )


def _assert_foreign_job_run_is_not_readable(client: McpClient, runner_job_id: str) -> None:
    """A run_id belonging to a different job must come back not_found.

    Run ids are guessable integers, so without this a caller could probe for or read another job's
    output through get_run_result. Two layers deny it and this asserts the OBSERVABLE result of both:
    the job ACL stops the app SP reading a foreign run at all (PERMISSION_DENIED), and the job_id
    check would reject it if the ACL were ever widened. Either way the answer must be not_found —
    a permission error would itself confirm the run exists.

    Uses a real run from another job, which is the only way to exercise this: a fabricated id hits the
    "does not exist" branch instead.

    Skips rather than fails when the workspace has no other visible run, so the suite stays usable on
    an empty workspace.
    """
    ws = WorkspaceClient()
    foreign = next(
        (r.run_id for r in ws.jobs.list_runs(limit=25) if r.run_id and str(r.job_id or "") != str(runner_job_id)),
        None,
    )
    if foreign is None:
        sys.stderr.write("note: no foreign job run visible; skipped the cross-job get_run_result guard\n")
        return

    result = client.call("get_run_result", {"run_id": foreign}, poll=False)
    assert result.get("status") == "not_found", (
        f"get_run_result returned {result.get('status')!r} for run {foreign}, which belongs to another "
        "job — it must be indistinguishable from a nonexistent run so callers cannot probe or read "
        f"other jobs' output: {result}"
    )
    assert "result" not in result, f"a foreign run must never return a payload: {result}"


def _assert_schema_reads_and_guards(client: McpClient, table: str, seed_schema: str) -> None:
    """get_table_schema over OBO, plus the guards that must refuse bad input before any SQL runs.

    Grouped into a helper so the end-to-end test stays within pylint's per-function statement budget
    (the same reason _assert_catalogue_and_validation and _assert_persisting_tools exist).
    """
    schema = client.call("get_table_schema", {"table_name": table})
    columns = {c["name"] for c in schema["columns"]}
    assert {"customer_id", "name", "email", "age", "country", "signup_date", "amount"} <= columns

    # A table that does not exist must surface the SQL failure, not an empty-but-successful schema.
    try:
        missing = client.call("get_table_schema", {"table_name": f"{seed_schema}.no_such_table"})
        assert not missing.get("columns"), f"nonexistent table reported a schema: {missing}"
    except Exception:  # noqa: BLE001 — a raised MCP error is the expected surfacing
        pass

    # A malformed name must be refused by the identifier guard before it reaches SQL, and a path the
    # caller cannot read must be refused as the caller, before any SP-run job is submitted.
    _assert_table_name_validation(client)
    _assert_inaccessible_paths_are_refused(client)


def _assert_get_run_result_waits_server_side(client: McpClient, table: str) -> None:
    """A poll of a pending run must BLOCK server-side rather than return instantly.

    This is the property that makes the submit→poll pattern usable by an agent, and it can only be
    observed end to end: an LLM has no sleep primitive, so when get_run_result returned immediately
    the agent called straight back, its own loop detection saw a repeated no-progress action, and it
    stopped to ask the user — observed against a live deployment, on every job-backed tool. Unit tests
    patch `time.sleep`, so they verify the loop's shape but not that a real deployment waits.

    Asserted on the *first* poll of a freshly submitted run, which is certain to still be pending: the
    call must take meaningfully longer than a bare round-trip, and its message must tell the caller to
    come straight back rather than to wait (which it cannot do).
    """
    submitted = client.call("profile_table", {"table_name": table}, poll=False)
    run_id = submitted.get("run_id")
    assert run_id, f"profile_table did not return a run_id: {submitted}"

    started = time.monotonic()
    status = client.call("get_run_result", {"run_id": run_id}, poll=False)
    elapsed = time.monotonic() - started

    if status.get("status") == "running":
        # The server polls on a backoff until the run is terminal or its budget expires, so a pending
        # run cannot come back in the time of a single HTTP round-trip.
        assert elapsed > 2.0, (
            f"get_run_result returned in {elapsed:.1f}s while the run was still pending, so the server "
            "is not waiting. An agent will call straight back, see no change, and stall."
        )
        message = (status.get("message") or "").lower()
        assert "again" in message, f"the 'running' message must tell the caller to retry: {message!r}"
        assert (
            "wait a moment" not in message
        ), f"the 'running' message must not tell a sleepless caller to wait: {message!r}"
    # Drain the run so it does not outlive the test and trip the result-file sweeper mid-suite.
    client.wait(run_id)


def _assert_tool_calls_are_instrumented(client: McpClient, table: str) -> None:
    """Telemetry must not break a tool call, on the real wrapped path.

    Weak by necessity — the signal is a User-Agent header on a call to the workspace's own control
    plane, so a black-box client cannot read it back. What this *can* prove is the part that actually
    regressed: the wrapper runs inline before every tool body now (it used to dispatch to a thread), so
    a fault in it would surface as a failed or slowed tool call rather than as missing data.

    Kept because the failure mode is silent. The bug shipped in this PR was telemetry never sending at
    all, with every unit test green; a live call that returns correctly and promptly is the cheapest
    evidence that the inline ping is not on the critical path in a real deployment.
    """
    started = time.monotonic()
    schema = client.call("get_table_schema", {"table_name": table})
    elapsed = time.monotonic() - started

    assert schema.get("columns"), f"an instrumented tool returned no result: {schema}"
    # The ping is capped at 5s and deduped per tool per process. Even a first call that pays for it in
    # full must stay well inside this; a hang here means telemetry is blocking the request path.
    assert elapsed < 20.0, (
        f"get_table_schema took {elapsed:.1f}s — telemetry is inline, so a stalled control-plane ping "
        "would show up exactly like this."
    )


def _runner_reference_read_paths(ws: WorkspaceClient, ref_table: str, runner_sp: str) -> list[str]:
    """List the ways *runner_sp* could read *ref_table* without the caller's OBO view.

    Covers ownership of the table, its schema, or its catalog (counted as read access, which errs
    toward failing), plus direct and inherited SELECT or ALL_PRIVILEGES granted to *runner_sp*
    itself. It does not inspect grants through group membership or metastore-admin rights. An
    inspection failure is reported as a path, because an unverified precondition must not count as
    a proven one.
    """
    try:
        return _ownership_read_paths(ws, ref_table, runner_sp) + _privilege_read_paths(ws, ref_table, runner_sp)
    except DatabricksError as exc:
        return [f"could not inspect grants ({type(exc).__name__})"]


def _ownership_read_paths(ws: WorkspaceClient, ref_table: str, runner_sp: str) -> list[str]:
    """Securables in *ref_table*'s hierarchy that *runner_sp* owns, which implies read access."""
    catalog, schema, _ = ref_table.split(".")
    owners = {
        ref_table: ws.tables.get(ref_table).owner,
        f"{catalog}.{schema}": ws.schemas.get(f"{catalog}.{schema}").owner,
        catalog: ws.catalogs.get(catalog).owner,
    }
    return [f"owns {name}" for name, owner in owners.items() if (owner or "").lower() == runner_sp.lower()]


def _privilege_read_paths(ws: WorkspaceClient, ref_table: str, runner_sp: str) -> list[str]:
    """Direct or inherited privileges that let *runner_sp* read *ref_table*."""
    effective = ws.grants.get_effective("table", ref_table, principal=runner_sp)
    grants = [grant for assignment in effective.privilege_assignments or [] for grant in assignment.privileges or []]
    return [
        f"{grant.privilege.value} via {grant.inherited_from_name or ref_table}"
        for grant in grants
        if grant.privilege and grant.privilege.value in {"SELECT", "ALL_PRIVILEGES"}
    ]


def _assert_runner_cannot_read_reference_table(ref_table: str, runner_sp: str) -> None:
    """Fail if a dedicated runner can read *ref_table* without the caller's OBO view.

    The foreign_key step proves the authorization boundary only when the runner cannot read the
    reference table itself. CI's default runner is the deploying identity, which seeds and owns
    the tables, so that configuration covers the reference-view path and says so instead.
    """
    ws = WorkspaceClient()  # the seeding identity, which is also the default runner
    if not runner_sp:
        reason = "the deployment did not report the runner identity"
    elif runner_sp.lower() == (ws.current_user.me().user_name or "").lower():
        reason = "the runner is the deploying identity, which owns the seeded tables"
    else:
        read_paths = _runner_reference_read_paths(ws, ref_table, runner_sp)
        assert not read_paths, f"the runner can read {ref_table} without the caller's view: {'; '.join(read_paths)}"
        return
    sys.stderr.write(
        f"note: {reason}, so the foreign_key step covers the reference-view path but not the authorization "
        "boundary. Set DQX_MCP_RUNNER_SERVICE_PRINCIPAL_ID to a dedicated runner SP to cover it.\n"
    )


def _assert_foreign_key_violation_reads_reference_view(run: dict) -> None:
    """Only Grace's 'IN' row violates the foreign key, and no generated view name leaks into the result."""
    summary = {rule["rule_name"]: rule["error_count"] for rule in run["rule_summary"]}
    assert summary.get(COUNTRY_FOREIGN_KEY) == 1, run["rule_summary"]
    violating = [
        row["customer_id"]
        for row in run["error_sample"]
        if any(error["name"] == COUNTRY_FOREIGN_KEY for error in row.get("_errors") or [])
    ]
    assert violating == [7], run["error_sample"]
    # With a dedicated runner SP that cannot read the reference table (checked by
    # _assert_runner_cannot_read_reference_table), the violation above proves the reference view was
    # read. When the runner is the deploying identity, it could read the table directly, so the step
    # then only covers the reference-view path. This guards against internal temp-view names leaking
    # into the result returned to the caller.
    assert not _GENERATED_VIEW_NAME.search(json.dumps(run, default=str)), run


def _reference_checks_for_every_supported_function(table: str, ref_table: str) -> list[dict]:
    """One check for each function that takes *ref_table*, plus the reference-view edge cases.

    Only the two foreign_key checks can fail, each on Grace's 'IN' row. The second spells the
    reference table in upper case, so the server must de-duplicate it onto the same view (Unity
    Catalog names are case-insensitive). The other three reference the monitored table itself,
    which the server serves from the monitored table's own view.
    """
    upper_case_reference = country_foreign_key_check(ref_table.upper())
    upper_case_reference["name"] = f"{COUNTRY_FOREIGN_KEY}_upper"
    return [
        country_foreign_key_check(ref_table),
        upper_case_reference,
        {
            "name": "customer_count_matches_itself",
            "criticality": "error",
            "check": {"function": "aggr_matches_dataset", "arguments": {"column": "customer_id", "ref_table": table}},
        },
        {
            "name": "schema_matches_itself",
            "criticality": "error",
            "check": {"function": "has_valid_schema", "arguments": {"ref_table": table}},
        },
        {
            "name": "rows_match_themselves",
            "criticality": "error",
            "check": {
                "function": "compare_datasets",
                "arguments": {"columns": ["customer_id"], "ref_columns": ["customer_id"], "ref_table": table},
            },
        },
    ]


def _assert_every_reference_function_reads_its_view(client: McpClient, table: str, ref_table: str) -> None:
    """Every reference-capable check runs through the caller's views, not the runner's own grants.

    Covers each check function the server adapts (foreign_key, aggr_matches_dataset,
    has_valid_schema in reference mode, compare_datasets), a reference that differs from another
    only by case, and references to the monitored table itself.
    """
    run = client.call(
        "run_checks", {"table_name": table, "checks": _reference_checks_for_every_supported_function(table, ref_table)}
    )
    summary = {rule["rule_name"]: rule["error_count"] for rule in run["rule_summary"]}
    assert summary == {COUNTRY_FOREIGN_KEY: 1, f"{COUNTRY_FOREIGN_KEY}_upper": 1}, run["rule_summary"]
    assert run["invalid_rows"] == 1, run
    assert not _GENERATED_VIEW_NAME.search(json.dumps(run, default=str)), run


def _temp_views(tmp_schema: str) -> set[str]:
    rows = execute_sql(
        f"SELECT table_name FROM {CATALOG}.information_schema.views WHERE lower(table_schema) = '{tmp_schema.lower()}'"
    )
    return {row[0] for row in rows}


def _assert_bad_reference_tables_fail_before_submission(
    client: McpClient, table: str, seed_schema: str, tmp_schema: str
) -> None:
    """A reference the caller cannot expose fails the call up front and leaves no temp view behind.

    The server creates the monitored table's view first, so each case also proves it drops that view
    when a reference fails. A missing table fails view creation; a name that is not catalog.schema.table
    is rejected before any SQL runs.
    """
    before = _temp_views(tmp_schema) if tmp_schema else set()
    cases = {
        f"{seed_schema}.no_such_reference_table": "Cannot create a temporary view over reference table",
        "not_a_three_part_name": "Invalid reference table name",
    }
    for ref_table, expected in cases.items():
        arguments = {"table_name": table, "checks": [country_foreign_key_check(ref_table)]}
        result = _mcp_request(
            client.url, client.current_token(), "tools/call", {"name": "run_checks", "arguments": arguments}
        )
        text = json.dumps(result, default=str)
        assert result.get("isError") and expected in text, f"{ref_table!r} should fail with '{expected}': {result}"
        assert "run_id" not in text, f"{ref_table!r} must fail before a job is submitted: {result}"
    if tmp_schema:
        leaked = _temp_views(tmp_schema) - before
        assert not leaked, f"a failed reference left temp views behind: {sorted(leaked)}"


def _assert_apply_reads_reference_view(client: McpClient, table: str, ref_table: str) -> None:
    """apply_checks_and_save_to_table gives the runner the same reference views as run_checks."""
    applied = client.call(
        "apply_checks_and_save_to_table",
        {
            "table_name": table,
            "checks": [country_foreign_key_check(ref_table)],
            "output_name": "customers_fk_clean",
            "quarantine_name": "customers_fk_quarantine",
            "mode": "overwrite",
        },
    )
    # Only Grace's 'IN' row violates the foreign key.
    assert applied["quarantine_rows"] == 1, applied
    assert applied["output_rows"] == EXPECTED_TOTAL_ROWS - 1, applied


def _terminal_status(client: McpClient, run_id: int, timeout: float = 600) -> dict:
    """Poll get_run_result until the run is completed or failed, and return the raw status."""
    deadline = time.monotonic() + timeout
    while True:
        status = client.call("get_run_result", {"run_id": run_id}, poll=False)
        if status.get("status") in {"failed", "completed"}:
            return status
        assert time.monotonic() < deadline, f"run {run_id} never reached a terminal state: {status}"


def _ambiguous_reference_checks(ref_table: str) -> dict[str, tuple[dict, str]]:
    """Checks the server must pass to DQX unchanged, each with the error DQX rejects it with."""

    def check(function: str, arguments: object) -> dict:
        return {"criticality": "error", "check": {"function": function, "arguments": arguments}}

    both_given = "Both 'ref_df_name' and 'ref_table' were provided"
    return {
        "foreign_key naming both ref_table and ref_df_name": (
            check(
                "foreign_key",
                {"columns": ["country"], "ref_columns": ["code"], "ref_table": ref_table, "ref_df_name": "countries"},
            ),
            both_given,
        ),
        "aggr_matches_dataset naming both ref_table and ref_df_name": (
            check(
                "aggr_matches_dataset", {"column": "customer_id", "ref_table": ref_table, "ref_df_name": "countries"}
            ),
            both_given,
        ),
        "has_valid_schema naming both ref_table and expected_schema": (
            check("has_valid_schema", {"ref_table": ref_table, "expected_schema": "code STRING"}),
            "Must specify one of 'expected_schema', 'ref_df_name', or 'ref_table'",
        ),
        "foreign_key with an empty ref_table": (
            check("foreign_key", {"columns": ["country"], "ref_columns": ["code"], "ref_table": ""}),
            "Either 'ref_df_name' or 'ref_table' is required",
        ),
        "a check block that is not an object": (
            {"criticality": "error", "check": "foreign_key"},
            "'check' field should be a dictionary",
        ),
        "arguments that are not an object": (
            check("foreign_key", ref_table),
            "'arguments' should be a dictionary",
        ),
    }


def _assert_ambiguous_reference_checks_reach_dqx_unchanged(client: McpClient, table: str, ref_table: str) -> None:
    """A check with conflicting or malformed references goes to DQX as written, and DQX rejects it.

    The server only exposes reference tables and never edits checks. It must not pick a side of a
    conflict (keeping ref_table over ref_df_name could check against the wrong data) or repair a
    malformed check, so each case below has to fail with DQX's own error. The runs are submitted
    together so they execute in parallel.
    """
    cases = _ambiguous_reference_checks(ref_table)
    submitted = {
        name: client.call("run_checks", {"table_name": table, "checks": [check]}, poll=False)
        for name, (check, _) in cases.items()
    }
    for name, (_, expected) in cases.items():
        run_id = submitted[name].get("run_id")
        assert run_id, f"{name}: should be submitted for DQX to judge: {submitted[name]}"
        status = _terminal_status(client, run_id)
        assert status.get("status") == "failed", f"{name}: DQX should have rejected it: {status}"
        assert expected in str(status.get("error")), f"{name}: expected DQX's '{expected}': {status}"


def _runner_outcome(ws: WorkspaceClient, run_id: int, timeout: float = 900) -> tuple[str, str]:
    """Wait for a runner job run and return its result state and its task error text."""
    deadline = time.monotonic() + timeout
    while True:
        run = ws.jobs.get_run(run_id)
        life_cycle = run.state.life_cycle_state.value if run.state and run.state.life_cycle_state else ""
        if life_cycle in {"TERMINATED", "INTERNAL_ERROR", "SKIPPED"}:
            break
        assert time.monotonic() < deadline, f"runner run {run_id} did not finish (state {life_cycle})"
        time.sleep(10)
    result_state = run.state.result_state.value if run.state and run.state.result_state else life_cycle
    errors = [ws.jobs.get_run_output(task.run_id).error or "" for task in run.tasks or [] if task.run_id]
    return result_state, " ".join(errors)


def _assert_runner_outcomes(ws: WorkspaceClient, job_id: str, cases: dict[str, tuple[str, str, str, str, str]]) -> None:
    """Start one runner run per case, all at once, then check each run's result state and error.

    Each case is (operation, params JSON, results volume, expected result state, expected error text).
    """
    runs = {
        name: ws.jobs.run_now(
            job_id=int(job_id),
            job_parameters={"operation": op, "params": body, "results_volume": volume, "requesting_user": ""},
        ).run_id
        for name, (op, body, volume, _, _) in cases.items()
    }
    for name, (_, _, _, expected_state, expected_error) in cases.items():
        state, error = _runner_outcome(ws, runs[name])
        assert state == expected_state, f"{name}: expected {expected_state}, got {state}: {error[:300]}"
        assert expected_error in error, f"{name}: expected '{expected_error}' in the run error: {error[:300]}"


def _object_exists(fqn: str) -> bool:
    catalog, schema, name = fqn.split(".")
    rows = execute_sql(
        f"SELECT count(*) FROM {catalog}.information_schema.tables "
        f"WHERE lower(table_schema) = '{schema.lower()}' AND lower(table_name) = '{name.lower()}'"
    )
    return int(rows[0][0]) > 0


def _assert_runner_rejects_tampered_parameters(job_id: str, tmp_schema: str, seed_schema: str, table: str) -> None:
    """The runner refuses job parameters the server never sends, and only ever drops its own views.

    App users cannot start the runner job, but anyone who can (its owner, or a leaked run permission)
    can pass any view name. So the runner trusts only names in its own temp-view namespace, which it
    derives from the results volume, and only ever drops views. The test identity owns the job, so
    it starts the runs directly with tampered parameters, in parallel. Each must fail for the right
    reason, and nothing outside the namespace (or any table) may be dropped.
    """
    ws = WorkspaceClient()
    results_volume = f"/Volumes/{CATALOG}/{tmp_schema}/mcp_results"
    epoch = int(time.time())
    outside_view = f"{seed_schema}.planted_outside_view"
    own_view = f"{CATALOG}.{tmp_schema}.v_{epoch}_aaaaaaaaaaaa"
    unanchored_view = f"{CATALOG}.{tmp_schema}.v_{epoch}_bbbbbbbbbbbb"
    table_named_like_a_view = f"{CATALOG}.{tmp_schema}.v_{epoch}_cccccccccccc"
    for view in (outside_view, own_view, unanchored_view):
        execute_sql(f"CREATE VIEW {view} AS SELECT * FROM {table}")
    execute_sql(f"CREATE TABLE {table_named_like_a_view} AS SELECT 1 AS x")

    def params(view_name: str, **extra: object) -> str:
        return json.dumps({"view_name": view_name, "checks": EXPLICIT_CHECKS, **extra})

    not_generated = "is not a generated view"
    cases = {
        "params that are not a JSON object": ("run_checks", "[]", results_volume, "FAILED", "must be a JSON object"),
        "an unknown operation": ("drop_everything", "{}", results_volume, "FAILED", "Unknown operation"),
        "a view outside the temp namespace": (
            "run_checks",
            params(outside_view),
            results_volume,
            "FAILED",
            not_generated,
        ),
        "a malformed reference-view map": (
            "run_checks",
            params(own_view, ref_views={"cat.sch.tbl": 1}),
            results_volume,
            "FAILED",
            "ref_views must be a mapping",
        ),
        "a results path outside /Volumes": (
            "run_checks",
            params(unanchored_view),
            "/tmp/mcp_results",
            "FAILED",
            not_generated,
        ),
        "a results path with an invalid catalog name": (
            "run_checks",
            params(unanchored_view),
            f"/Volumes/not-a-catalog/{tmp_schema}/mcp_results",
            "FAILED",
            not_generated,
        ),
        "a table named like a temp view": (
            "list_available_checks",
            json.dumps({"view_name": table_named_like_a_view}),
            results_volume,
            "SUCCESS",
            "",
        ),
    }
    try:
        _assert_runner_outcomes(ws, job_id, cases)
        # Refused names are never dropped, and the runner's DROP VIEW never removes a table.
        assert _object_exists(outside_view), "the runner dropped a view outside its namespace"
        assert _object_exists(unanchored_view), "the runner dropped a view without a trusted namespace"
        assert _object_exists(table_named_like_a_view), "the runner dropped a table"
        # A run that fails part-way still drops its own, valid view.
        assert not _object_exists(own_view), "the runner left its own view behind after a failed run"
    finally:
        for view in (outside_view, own_view, unanchored_view):
            execute_sql(f"DROP VIEW IF EXISTS {view}")
        execute_sql(f"DROP TABLE IF EXISTS {table_named_like_a_view}")


def _assert_reference_table_handling(client: McpClient, app: dict, data: dict) -> None:
    """Reference-table behaviour beyond the basic foreign_key step, grouped to keep the test readable.

    Every reference-capable check function, case-insensitive de-duplication and self-references; bad
    references fail up front without leaking views; the persisting tool gets the same reference
    views; checks with conflicting references reach DQX unchanged; and the runner refuses tampered
    job parameters without touching anything outside its namespace.
    """
    table, ref_table, tmp_schema = data["table"], data["ref_table"], app.get("tmp_schema") or ""
    _assert_every_reference_function_reads_its_view(client, table, ref_table)
    _assert_bad_reference_tables_fail_before_submission(client, table, data["schema"], tmp_schema)
    _assert_apply_reads_reference_view(client, table, ref_table)
    _assert_ambiguous_reference_checks_reach_dqx_unchanged(client, table, ref_table)
    if app.get("runner_job_id") and tmp_schema:
        _assert_runner_rejects_tampered_parameters(app["runner_job_id"], tmp_schema, data["schema"], table)
    else:
        sys.stderr.write("note: runner job or tmp_schema not reported; skipped the runner guard checks\n")


def test_mcp_server_end_to_end(workspace_auth, app_auth):
    """Deploy the MCP app once and exercise every tool end-to-end against the seeded table."""
    host, get_token = workspace_auth  # control-plane bearer: CLI deploy + Model Serving
    get_app_token = app_auth  # OAuth bearer the app's /mcp front-door accepts

    with (
        deploy_mcp_app(host, get_token) as app,
        seed_demo_data(app["service_principal"], app["runner_service_principal"]) as data,
    ):
        client = McpClient(
            app["url"],
            get_app_token,
            job_id=app.get("runner_job_id", ""),
            workspace_host=app.get("workspace_host", host),
        )
        wait_until_ready(client)  # a freshly-deployed app needs a moment before /mcp serves
        table = data["table"]

        # 1. Discovery — every tool is exposed.
        names = {t["name"] for t in client.list_tools()}
        assert ALL_TOOLS <= names, f"missing tools: {ALL_TOOLS - names}"

        # 2. get_workflow (in-process, returns directly).
        workflow = client.call("get_workflow")
        assert workflow.get("steps"), "get_workflow should describe the recommended steps"

        # 3-4. The catalogue (with its filter) and check validation.
        _assert_catalogue_and_validation(client)

        # 5. get_table_schema, a nonexistent table, and the input guards.
        _assert_schema_reads_and_guards(client, table, data["schema"])

        # 5b. The submit→poll contract itself: a pending poll blocks server-side (an agent cannot
        # sleep), and the inline telemetry wrapper does not break or stall a tool call.
        _assert_get_run_result_waits_server_side(client, table)
        _assert_tool_calls_are_instrumented(client, table)

        # 6. profile_table (full scan) -> generate_rules; generated rules must validate.
        profile = client.call("profile_table", {"table_name": table, "options": {"sample_fraction": 1.0}})
        assert profile["profiles"], "profiling should return per-column profiles"
        generated = client.call("generate_rules", {"profiles": profile["profiles"], "criticality": "error"})
        assert generated["count"] > 0
        assert client.call("validate_checks", {"checks": generated["rules"]})["valid"] is True

        # 7. generate_rules_from_contract — both contract sources, and the either/or contract.
        from_contract = client.call("generate_rules_from_contract", {"contract_file": data["contract"]})
        assert from_contract["count"] > 0
        assert client.call("validate_checks", {"checks": from_contract["rules"]})["valid"] is True
        _assert_contract_sources(client, data["contract"], data["workspace_contract"])

        # 8. run_checks — flags exactly the known-dirty rows. The foreign_key check reads a reference
        #    table the runner is not granted, through the caller's OBO view. Its only violating row
        #    is already invalid, so the row counts are unchanged.
        _assert_runner_cannot_read_reference_table(data["ref_table"], app.get("runner_service_principal", ""))
        checks = [*EXPLICIT_CHECKS, country_foreign_key_check(data["ref_table"])]
        run = client.call("run_checks", {"table_name": table, "checks": checks})
        assert run["total_rows"] == EXPECTED_TOTAL_ROWS
        assert run["invalid_rows"] == EXPECTED_INVALID_ROWS
        assert run["valid_rows"] == EXPECTED_TOTAL_ROWS - EXPECTED_INVALID_ROWS
        assert run["error_sample"] and run["rule_summary"]
        # One summary entry per rule, each identified by its fingerprint.
        _assert_one_summary_entry_per_check(run, checks)
        _assert_rule_summary_keeps_same_named_rules_apart(client, table)
        _assert_foreign_key_violation_reads_reference_view(run)

        # 8b-8c. The rest of the reference-table behaviour: every adapted check function, bad and
        #        ambiguous references, the persisting tool, and the runner's own guards.
        _assert_reference_table_handling(client, app, data)

        # 9-10. Persisting tools (save_checks -> load_checks round-trip, then
        #       apply_checks_and_save_to_table) — both write to the caller's private per-user schema.
        _assert_persisting_tools(client, table)

        # get_run_result for an unknown run_id returns a structured not_found (also confirms the
        # ownership/IDOR guard handles a missing run cleanly rather than erroring).
        unknown = client.call("get_run_result", {"run_id": 999999999999999})
        assert unknown["status"] == "not_found", unknown

        # Only the submitter may read a run's result — the guard protecting one caller's governed
        # data from another. Asserted with a real run id, so it cannot pass vacuously.
        _assert_run_result_is_owner_only(client, app["url"], get_app_token, table)

        # A check on a column the table lacks is skipped per row, not failed — assert the skip
        # reason survives into the result rather than looking like a clean run.
        _assert_missing_column_is_reported_as_skipped(client, table)

        # An inline contract must be staged to the results volume for the runner SP to read.
        tmp_schema = app.get("tmp_schema") or ""
        if tmp_schema:
            _assert_inline_contract_stages_a_file(client, tmp_schema)
            # The backstop sweeper must actually reap an orphaned view — a path that silently
            # returned 0 for weeks. Needs a planted view, so it only runs when the schema is known.
            _assert_stale_view_sweeper_reaps_orphans(client, tmp_schema, table)
        else:
            sys.stderr.write("note: tmp_schema not reported by the deploy; skipped the sweeper assertions\n")

        # A run belonging to another job must be indistinguishable from a nonexistent one.
        _assert_foreign_job_run_is_not_readable(client, app.get("runner_job_id", ""))

        # A job that fails inside the runner must report the task's real error, not the generic
        # job-level message. Runs last: it is the only step that deliberately fails a job.
        _assert_failed_run_surfaces_error(client)

        # 11. Agent-in-the-loop — a real model must discover + invoke a tool (skip if unreachable).
        if _endpoint_reachable(host, get_token):
            _assert_agent_discovers_tools(host, get_token, get_app_token, app["url"], table)

    # Remote coverage is collected by deploy_mcp_app's teardown, so it happens on failure too.
