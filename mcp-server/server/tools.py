import logging
import os
from collections.abc import Callable

from databricks.sdk import WorkspaceClient

from server import utils
from server.reference_views import build_reference_views
from server.telemetry import with_telemetry

logger = logging.getLogger(__name__)


class _TelemetryRegistrar:
    """Stands in for the FastMCP server during registration, wrapping each tool with telemetry.

    Only ``.tool`` is intercepted — the decorator is used bare (``@mcp_server.tool``), so this
    receives the function, instruments it, and hands the result to the real registrar. Everything
    else is delegated untouched, so this cannot change how the server behaves.
    """

    def __init__(self, server) -> None:
        self._server = server

    def tool(self, fn):
        return self._server.tool(with_telemetry(fn))

    def __getattr__(self, name):
        return getattr(self._server, name)


def _get_tmp_view_config() -> tuple[str, str]:
    """Get catalog and schema for temporary views from environment."""
    catalog = os.environ.get("DQX_CATALOG", "")
    schema = os.environ.get("DQX_TMP_SCHEMA", "dqx_mcp_tmp")
    if not catalog:
        raise RuntimeError("DQX_CATALOG not set. Deploy the bundle first.")
    return catalog, schema


def submit_view_job(
    operation: str,
    table_name: str,
    params: dict[str, object],
    *,
    create_view: Callable[[str], str],
    drop_view: Callable[[str], None],
    submit_job: Callable[[str, dict[str, object]], int],
    checks: list[dict[str, object]] | None = None,
    source_key: str | None = None,
    restricted_catalog: str | None = None,
    restricted_schema_prefix: str | None = None,
) -> int:
    """Create the OBO temp views a runner job reads, submit the job, and clean up on failure.

    The runner drops the views once it starts. If anything fails before then, every view
    created here is dropped before re-raising, so none leaks into the shared temp schema.

    Args:
        operation: Runner operation name (e.g. ``run_checks``).
        table_name: Fully qualified source table, exposed through a full view.
        params: Operation-specific job params. *view_name* is added.
        create_view: Creates a full view using the caller's OBO credentials.
        drop_view: Drops one view using the caller's OBO credentials.
        submit_job: Submits the prepared payload and returns its job run ID.
        checks: DQX check definitions for check runs. Eligible reference checks read
            full reference views, keyed by original table name in *ref_views*.
        source_key: Additional param that also receives the source view's name.
        restricted_catalog: Catalog in which *restricted_schema_prefix* applies.
            Tables in this catalog whose schema starts with *restricted_schema_prefix*
            are rejected from check SQL expressions (MCP-owned schemas).
        restricted_schema_prefix: Schema-name prefix to block within
            *restricted_catalog* (e.g. ``"dqx_mcp_"``).

    Returns:
        The job run ID.
    """
    created_views: list[str] = []

    def create_owned_view(source: str) -> str:
        view = create_view(source)
        created_views.append(view)
        return view

    try:
        view_fqn = create_owned_view(table_name)
        params = {**params, "view_name": view_fqn}
        if source_key:
            params[source_key] = view_fqn
        if checks is not None:
            params["checks"] = checks
            ref_views = build_reference_views(
                checks,
                create_owned_view,
                monitored_table_fqn=table_name,
                monitored_view_fqn=view_fqn,
                restricted_catalog=restricted_catalog,
                restricted_schema_prefix=restricted_schema_prefix,
            )
            if ref_views:
                params["ref_views"] = ref_views
        return submit_job(operation, params)
    except Exception:
        for view in created_views:
            try:
                drop_view(view)
            except Exception:
                logger.warning(f"Could not clean up temporary view '{utils.sanitize_for_log(view)}'.")
        raise


def _submit_obo_view_job(
    obo_ws: WorkspaceClient,
    warehouse_id: str,
    operation: str,
    table_name: str,
    params: dict[str, object],
    *,
    checks: list[dict[str, object]] | None = None,
    source_key: str | None = None,
) -> int:
    """Run *submit_view_job* with views created and dropped by the caller's OBO client.

    Passes the MCP app's catalog and schema prefix so that check SQL expressions
    cannot reference tables in the MCP-owned temporary or per-user output schemas.
    """
    catalog, schema = _get_tmp_view_config()
    return submit_view_job(
        operation,
        table_name,
        params,
        create_view=lambda source: utils.create_temp_view(obo_ws, source, catalog, schema, warehouse_id),
        drop_view=lambda view: utils.drop_view(obo_ws, view, warehouse_id),
        submit_job=utils.submit_job_async,
        checks=checks,
        source_key=source_key,
        restricted_catalog=catalog,
        restricted_schema_prefix="dqx_mcp_",
    )


def load_tools(mcp_server):
    """Register all DQX MCP tools with the server.

    All DQX operations run in a wheel-task job (as a dedicated runner SP) — the app has no
    pyspark dependency.
    Tools that access tables create a temporary view via the user's OBO token
    (enforcing UC governance), then the SP job reads through the view.

    Long-running tools (profile_table, run_checks, generate_rules, etc.) return
    a run_id immediately. Use get_run_result to poll for results.
    """
    # Instrument every tool by construction: wrapping the registrar (rather than annotating each
    # tool) means a tool added later is covered without anyone remembering to. `with_telemetry`
    # preserves the wrapped function's name, signature and docstring via functools.wraps, which
    # FastMCP relies on to derive the tool's name and input schema.
    mcp_server = _TelemetryRegistrar(mcp_server)

    @mcp_server.tool
    def get_table_schema(table_name: str):
        """Retrieve the schema and basic metadata for a Databricks table.

        Args:
            table_name: Fully qualified table name (e.g. 'catalog.schema.table').

        Returns a dict with:
            - 'table_name': the input table name
            - 'columns': list of {name, type, comment} for each column

        Raises:
            RuntimeError: If DESCRIBE TABLE succeeds but returns no columns.
        """
        logger.info(f"Getting schema for table: {utils.sanitize_for_log(table_name)}")
        obo_ws = utils.get_obo_client()
        warehouse_id = utils.get_warehouse_id(obo_ws)

        safe_table = utils.validate_and_quote_table_name(table_name)
        rows = utils.execute_sql(
            obo_ws,
            f"DESCRIBE TABLE {safe_table}",
            warehouse_id=warehouse_id,
        )

        # DESCRIBE TABLE lists the real columns first. For a partitioned table it then
        # emits a section such as "# Partition Information" (possibly after a blank row) that
        # re-lists each partition column WITHOUT a "#" prefix. Stop at the first blank row or
        # section header so partition columns aren't duplicated. A section header has no data
        # type, while every column has one, so a column whose name starts with "#" (e.g. `#id`)
        # is still read as a column.
        columns = []
        for row in rows:
            col_name = row.get("col_name")
            if not col_name or (col_name.startswith("#") and not row.get("data_type")):
                break
            columns.append({"name": col_name, "type": row["data_type"], "comment": row.get("comment", "")})

        # Some SQL warehouses answer DESCRIBE TABLE successfully but with no rows. Returning
        # an empty column list would let the caller carry on with a wrong schema, so fail loudly.
        if not columns:
            raise RuntimeError(
                f"Could not read the schema of table {utils.sanitize_for_log(table_name)}: "
                "DESCRIBE TABLE returned no columns."
            )

        return {"table_name": table_name, "columns": columns}

    @mcp_server.tool
    def profile_table(
        table_name: str,
        columns: list[str] | None = None,
        options: dict | None = None,
    ):
        """Profile a Databricks table to get summary statistics and auto-generated data quality profiles.

        This tool submits a profiling job and returns a run_id immediately.
        Call get_run_result with the run_id to check status and retrieve results. That call waits
        for the job internally, so if it reports 'running', call it again immediately — repeating it
        is how you make progress, and no wait of your own is needed.

        Args:
            table_name: Fully qualified table name (e.g. 'catalog.schema.table').
            columns: Optional list of column names to profile. Profiles all columns if omitted.
            options: Optional profiling options.

        Returns a dict with:
            - 'status': 'submitted'
            - 'run_id': job run ID to pass to get_run_result
        """
        logger.info(f"Profiling table: {utils.sanitize_for_log(table_name)}")
        obo_ws = utils.get_obo_client()
        warehouse_id = utils.get_warehouse_id(obo_ws)

        run_id = _submit_obo_view_job(
            obo_ws,
            warehouse_id,
            "profile_table",
            table_name,
            {"table_name": table_name, "columns": columns, "options": options},
        )

        return {
            "status": "submitted",
            "run_id": run_id,
            "message": "Profiling job submitted. Call get_run_result with this run_id to get results.",
        }

    @mcp_server.tool
    def generate_rules(profiles: list[dict], criticality: str = "error"):
        """Generate DQX data quality check definitions from profiling output.

        This tool submits a job and returns a run_id immediately.
        Call get_run_result with the run_id to check status and retrieve results. That call waits
        for the job internally, so if it reports 'running', call it again immediately — repeating it
        is how you make progress, and no wait of your own is needed.

        Args:
            profiles: List of profile dicts from profile_table result.
            criticality: Default criticality: 'error' or 'warn' (default 'error').

        Returns a dict with:
            - 'status': 'submitted'
            - 'run_id': job run ID to pass to get_run_result
        """
        logger.info(f"Generating rules from {len(profiles)} profiles, criticality={criticality}")

        run_id = utils.submit_job_async(
            "generate_rules",
            {"profiles": profiles, "criticality": criticality},
        )

        return {
            "status": "submitted",
            "run_id": run_id,
            "message": "Rule generation job submitted. Call get_run_result with this run_id to get results.",
        }

    @mcp_server.tool
    def generate_rules_from_contract(
        contract_file: str | None = None,
        contract_content: str | None = None,
        contract_format: str = "odcs",
        default_criticality: str = "error",
    ):
        """Generate DQX check definitions from a data contract (ODCS).

        Derives checks deterministically from the contract's schema and quality expectations —
        a deterministic alternative to profiling when a data contract already exists.

        Provide the contract in ONE of two ways:
          - contract_content: the inline contract text (recommended — no file access needed), or
          - contract_file: a path to the contract (UC volume '/Volumes/...' or workspace '/...').

        Either way, the app reads the contract as YOU (for a file, your UC/workspace permissions are
        enforced) and stages a copy to a UC volume the runner can read — so a contract in your
        Workspace files works even though the runner service principal has no access to them.

        Note: free-text expectations in the contract (DQX's LLM "text rules" path) are NOT
        processed by this MCP server — that path needs the DQX [llm] extra (dspy) plus an LLM
        endpoint, neither of which this deployment wires up. Only deterministic schema/quality
        rules are generated.

        This tool submits a job and returns a run_id immediately.
        Call get_run_result with the run_id to check status and retrieve results. That call waits
        for the job internally, so if it reports 'running', call it again immediately — repeating it
        is how you make progress, and no wait of your own is needed.

        Args:
            contract_file: Path to the contract file (UC volume or workspace). Mutually exclusive
                with contract_content.
            contract_content: Inline contract text. Mutually exclusive with contract_file.
            contract_format: Contract format (default 'odcs').
            default_criticality: Default criticality for generated rules: 'error' or 'warn'.

        Returns a dict with:
            - 'status': 'submitted'
            - 'run_id': job run ID to pass to get_run_result
        """
        if contract_file and contract_content:
            raise ValueError("Provide only one of contract_file or contract_content, not both.")

        if contract_content is not None:
            logger.info(f"Generating rules from inline contract ({len(contract_content)} chars)")
            # Inline text — no file access needed. Stage it where the runner SP can read it.
            staged_path = utils.stage_bytes_to_results_volume(contract_content.encode("utf-8"), suffix=".yaml")
        elif contract_file is not None:
            logger.info(f"Generating rules from contract: {utils.sanitize_for_log(contract_file)}")
            # Governance: enforce the *caller's* read permission, then read the file AS the caller and
            # stage a copy the runner SP can read. This closes the gap where the runner SP (which does
            # the actual read) has no access to the caller's Workspace/Volume files.
            obo_ws = utils.get_obo_client()
            utils.verify_obo_read_access(obo_ws, contract_file)
            content = utils.read_file_via_obo(obo_ws, contract_file)
            _, ext = os.path.splitext(contract_file)
            staged_path = utils.stage_bytes_to_results_volume(content, suffix=(ext or ".yaml"))
        else:
            raise ValueError("Provide either contract_file (a path) or contract_content (the inline contract text).")

        run_id = utils.submit_job_async(
            "generate_rules_from_contract",
            {
                "contract_file": staged_path,
                "contract_format": contract_format,
                "default_criticality": default_criticality,
                # process_text_rules is intentionally not exposed/sent: deterministic-only. The
                # runner defaults it to False and guards against direct submissions that set it.
            },
        )

        return {
            "status": "submitted",
            "run_id": run_id,
            "message": "Contract rule generation job submitted. Call get_run_result with this run_id to get results.",
        }

    @mcp_server.tool
    def load_checks(location: str, run_config_name: str = "default"):
        """Load saved DQX checks from a storage backend.

        Use this to retrieve previously saved checks. The backend is inferred from
        the location: a 'catalog.schema.table' name is a Delta table, a '/Volumes/...'
        path is a UC volume file, any other '/...' path is a workspace file.

        This tool submits a job and returns a run_id immediately.
        Call get_run_result with the run_id to check status and retrieve results. That call waits
        for the job internally, so if it reports 'running', call it again immediately — repeating it
        is how you make progress, and no wait of your own is needed.

        Args:
            location: Table name or file path where the checks are stored.
            run_config_name: Run configuration name to filter by (table backends only).

        Returns a dict with:
            - 'status': 'submitted'
            - 'run_id': job run ID to pass to get_run_result
        """
        logger.info(f"Loading checks from: {utils.sanitize_for_log(location)}")
        obo_ws = utils.get_obo_client()

        # Governance: the runner loads as the SP, so enforce the caller's read permission first.
        # For a table backend, route the read through a definer's-rights OBO view (same pattern as
        # source-table reads) so the SP reads the checks table *as the caller*. For file backends,
        # verify the caller's access to the path directly.
        job_params: dict = {"run_config_name": run_config_name}
        if utils.classify_location(location) == "table":
            # Read through the view; let the runner drop it in its finally (stateless cleanup).
            run_id = _submit_obo_view_job(
                obo_ws, utils.get_warehouse_id(obo_ws), "load_checks", location, job_params, source_key="location"
            )
        else:
            utils.verify_obo_read_access(obo_ws, location)
            job_params["location"] = location
            run_id = utils.submit_job_async("load_checks", job_params)

        return {
            "status": "submitted",
            "run_id": run_id,
            "message": "Load checks job submitted. Call get_run_result with this run_id to get results.",
        }

    @mcp_server.tool
    def save_checks(
        checks: list[dict],
        output_name: str,
        run_config_name: str = "default",
        mode: str = "append",
    ):
        """Save DQX checks to your private MCP output schema (a Delta table you can reuse).

        The checks are written to a Delta table named ``output_name`` inside your own private,
        per-user MCP schema (``dqx_mcp_<you>``) — you supply only the table name, not a
        catalog/schema. The runner service principal creates the schema/table and grants YOU
        access, so you can reuse the saved rule set from your own pipelines. Other users cannot
        see your schema, and names can't collide across users.

        This tool submits a job and returns a run_id immediately.
        Call get_run_result with the run_id to check status and retrieve results. That call waits
        for the job internally, so if it reports 'running', call it again immediately — repeating it
        is how you make progress, and no wait of your own is needed.

        Args:
            checks: List of DQX check definitions (metadata format) to save.
            output_name: Bare table name for the saved rule set (letters, digits, underscores).
            run_config_name: Run configuration name to tag the checks with.
            mode: Write mode, 'append' or 'overwrite' (default 'append').

        Returns a dict with:
            - 'status': 'submitted'
            - 'run_id': job run ID to pass to get_run_result
        """
        logger.info(f"Saving {len(checks)} checks as: {utils.sanitize_for_log(output_name)}")
        catalog, _schema = _get_tmp_view_config()
        output_name = utils.validate_output_name(output_name)
        mode = utils.validate_write_mode(mode)

        run_id = utils.submit_job_async(
            "save_checks",
            {
                "checks": checks,
                "output_name": output_name,
                "run_config_name": run_config_name,
                "mode": mode,
                # The runner writes to (and grants the caller on) the caller's own per-user schema
                # in this catalog — no caller-supplied destination, so no write pre-check needed.
                "catalog": catalog,
                "grant_to": utils.get_user_email(),
            },
        )

        return {
            "status": "submitted",
            "run_id": run_id,
            "message": "Save checks job submitted. Call get_run_result with this run_id to get results.",
        }

    @mcp_server.tool
    def validate_checks(checks: list[dict]):
        """Validate a list of DQX data quality check definitions for correctness.

        This tool submits a job and returns a run_id immediately.
        Call get_run_result with the run_id to check status and retrieve results. That call waits
        for the job internally, so if it reports 'running', call it again immediately — repeating it
        is how you make progress, and no wait of your own is needed.

        Returns a dict with:
            - 'status': 'submitted'
            - 'run_id': job run ID to pass to get_run_result
        """
        logger.info(f"Validating {len(checks)} check(s)")

        run_id = utils.submit_job_async(
            "validate_checks",
            {"checks": checks},
        )

        return {
            "status": "submitted",
            "run_id": run_id,
            "message": "Validation job submitted. Call get_run_result with this run_id to get results.",
        }

    @mcp_server.tool
    def run_checks(table_name: str, checks: list[dict], sample_size: int = 50):
        """Execute DQX data quality checks against a Databricks table.

        This tool submits a check job and returns a run_id immediately.
        Call get_run_result with the run_id to check status and retrieve results. That call waits
        for the job internally, so if it reports 'running', call it again immediately — repeating it
        is how you make progress, and no wait of your own is needed.
        When the run completes, get_run_result returns the per-rule summary in result.rule_summary:
        one entry per rule, keyed by rule_fingerprint, with rule_name, rule_fingerprint, error_count
        and warning_count. rule_name can repeat, because different rules may share a name.

        Args:
            table_name: Fully qualified table name (e.g. 'catalog.schema.table').
            checks: List of DQX check definitions (metadata format).
            sample_size: Max number of invalid rows to include in the sample (default 50).

        Returns a dict with:
            - 'status': 'submitted'
            - 'run_id': job run ID to pass to get_run_result
        """
        logger.info(f"Running {len(checks)} checks on table: {utils.sanitize_for_log(table_name)}")
        obo_ws = utils.get_obo_client()
        warehouse_id = utils.get_warehouse_id(obo_ws)

        run_id = _submit_obo_view_job(
            obo_ws,
            warehouse_id,
            "run_checks",
            table_name,
            {"table_name": table_name, "sample_size": sample_size},
            checks=checks,
        )

        return {
            "status": "submitted",
            "run_id": run_id,
            "message": "Check job submitted. Call get_run_result with this run_id to get results.",
        }

    @mcp_server.tool
    def apply_checks_and_save_to_table(
        table_name: str,
        checks: list[dict],
        output_name: str,
        quarantine_name: str | None = None,
        mode: str = "append",
    ):
        """Apply DQX checks to a table and persist the results to your private MCP output schema.

        Unlike run_checks (which returns a sample), this operationalizes the checks: results are
        written to Delta tables in your own private, per-user MCP schema (``dqx_mcp_<you>``). You
        supply only the output table name(s), not a catalog/schema. If ``quarantine_name`` is given,
        valid rows go to the output table and invalid rows to the quarantine table; otherwise all
        rows (with _errors/_warnings columns) go to the output table. The runner service principal
        creates the tables and grants YOU access, so you can use them from your own pipelines; other
        users cannot see your schema.

        This tool submits a job and returns a run_id immediately.
        Call get_run_result with the run_id to check status and retrieve results. That call waits
        for the job internally, so if it reports 'running', call it again immediately — repeating it
        is how you make progress, and no wait of your own is needed.

        Args:
            table_name: Fully qualified source table name (e.g. 'catalog.schema.table').
            checks: List of DQX check definitions (metadata format).
            output_name: Bare table name for the results (letters, digits, underscores).
            quarantine_name: Optional bare table name for invalid rows.
            mode: Write mode, 'append' or 'overwrite' (default 'append').

        Returns a dict with:
            - 'status': 'submitted'
            - 'run_id': job run ID to pass to get_run_result
        """
        logger.info(
            f"Applying {len(checks)} checks on {utils.sanitize_for_log(table_name)} "
            f"-> {utils.sanitize_for_log(output_name)}"
        )
        obo_ws = utils.get_obo_client()
        warehouse_id = utils.get_warehouse_id(obo_ws)
        catalog, _schema = _get_tmp_view_config()
        output_name = utils.validate_output_name(output_name)
        quarantine_name = utils.validate_output_name(quarantine_name) if quarantine_name else None
        mode = utils.validate_write_mode(mode)

        # The source read is governed by the caller's OBO definer's-rights view. The outputs go to
        # the caller's own SP-owned per-user schema (created + granted by the runner), so there is
        # no caller-supplied write destination and no write pre-check to get wrong.
        run_id = _submit_obo_view_job(
            obo_ws,
            warehouse_id,
            "apply_checks_and_save_to_table",
            table_name,
            {
                "table_name": table_name,
                "output_name": output_name,
                "quarantine_name": quarantine_name,
                "mode": mode,
                "catalog": catalog,
                "grant_to": utils.get_user_email(),
            },
            checks=checks,
        )

        return {
            "status": "submitted",
            "run_id": run_id,
            "message": "Apply-and-save job submitted. Call get_run_result with this run_id to get results.",
        }

    @mcp_server.tool
    def get_run_result(run_id: int):
        """Check the status of a submitted job and retrieve results when complete.

        Call this after profile_table, generate_rules, validate_checks, or run_checks.

        **This call waits for the job.** It blocks for up to ~30s for the run to finish, so it
        already absorbs the wait for you. If it returns 'running', the job simply needs longer:
        call this tool again straight away with the same run_id. Each call waits again, so calling
        repeatedly IS forward progress, not a stuck retry loop — do not stop to ask the user, and
        do not try to wait or sleep yourself. A typical job finishes within one or two calls.

        Args:
            run_id: The run_id returned by a prior tool call.

        Returns a dict with:
            - 'status': 'running', 'completed', 'failed', or 'not_found'
            - 'run_id': the run ID
            - 'result': the operation result (only when status is 'completed')
            - 'error': error message (when status is 'failed' or 'not_found')

        A 'not_found' status means the run_id is invalid, expired, or not from this server —
        re-check the run_id returned by the original submit call rather than retrying blindly.
        """
        logger.info(f"Checking run result: run_id={run_id}")
        return utils.get_run_status(run_id)

    @mcp_server.tool
    def list_available_checks(filter: str | None = None):
        """List built-in DQX check functions available for use in rules.

        This tool submits a job and returns a run_id immediately.
        Call get_run_result with the run_id to check status and retrieve results. That call waits
        for the job internally, so if it reports 'running', call it again immediately — repeating it
        is how you make progress, and no wait of your own is needed.

        Args:
            filter: Optional case-insensitive substring to narrow the list by function name or
                description (e.g. 'regex', 'null', 'range') — search instead of scanning them all.

        Returns a dict with:
            - 'status': 'submitted'
            - 'run_id': job run ID to pass to get_run_result
        """
        logger.info(f"Listing available check functions (filter={utils.sanitize_for_log(filter) if filter else '-'})")

        run_id = utils.submit_job_async(
            "list_available_checks",
            {"filter": filter} if filter else {},
        )

        return {
            "status": "submitted",
            "run_id": run_id,
            "message": "Job submitted. Call get_run_result with this run_id to get results.",
        }

    @mcp_server.tool
    def get_workflow():
        """Get the recommended workflow for running DQX data quality checks on a table.

        Call this tool FIRST to understand the correct sequence of tool calls.

        IMPORTANT: Most tools return a run_id immediately instead of blocking.
        After calling a tool, use get_run_result(run_id) to retrieve the result.

        get_run_result WAITS for the job (up to ~30s per call), so you do not need to wait or sleep
        yourself — you have no way to. If it returns 'running', call it again immediately with the
        same run_id. Repeated calls are forward progress, not a stuck loop: each one waits again.
        Never stop to ask the user to confirm while a run is still in progress.
        """
        return {
            "description": "DQX data quality workflow for profiling a table, generating rules, and running checks.",
            "async_pattern": (
                "Most tools submit a job and return a run_id immediately. Call get_run_result(run_id) to "
                "retrieve the result. That call blocks for up to ~30s waiting for the job, so do NOT wait or "
                "sleep yourself. If status is 'running', call get_run_result again right away with the same "
                "run_id — each call waits again, so repeating it is progress, not a retry loop. Typical jobs "
                "need one or two calls. Do not ask the user to confirm mid-run."
            ),
            "steps": [
                {
                    "step": 1,
                    "tool": "get_table_schema",
                    "purpose": "Understand the table structure before profiling.",
                    "required_input": {"table_name": "Fully qualified table name (e.g. 'catalog.schema.table')"},
                    "output": "Column names, types, and comments.",
                    "async": False,
                },
                {
                    "step": 2,
                    "tool": "profile_table",
                    "purpose": "Profile the table data to discover patterns.",
                    "required_input": {"table_name": "Same table name from step 1"},
                    "output": "Returns run_id. Call get_run_result(run_id) to get summary statistics and profiles.",
                    "async": True,
                },
                {
                    "step": 3,
                    "tool": "generate_rules",
                    "purpose": "Convert profiling output into DQX check rule definitions.",
                    "required_input": {"profiles": "The 'profiles' list from step 2 result"},
                    "output": "Returns run_id. Call get_run_result(run_id) to get the rules.",
                    "async": True,
                },
                {
                    "step": 4,
                    "tool": "validate_checks",
                    "purpose": "Validate that the rule definitions are correct before running them.",
                    "required_input": {"checks": "The 'rules' list from step 3 result"},
                    "output": "Returns run_id. Call get_run_result(run_id) to get validation status.",
                    "async": True,
                    "optional": True,
                },
                {
                    "step": 5,
                    "tool": "run_checks",
                    "purpose": "Execute the rules against the table and get data quality results.",
                    "required_input": {
                        "table_name": "Same table name from step 1",
                        "checks": "The validated 'rules' from step 3",
                    },
                    "output": "Returns run_id. Call get_run_result(run_id) to get row counts, per-rule summary, and failing rows.",
                    "async": True,
                },
            ],
            "helper_tools": [
                {"tool": "get_run_result", "purpose": "Poll for results of any async tool call. Pass the run_id."},
                {"tool": "list_available_checks", "purpose": "Discover all 68+ built-in check functions (async)."},
                {
                    "tool": "generate_rules_from_contract",
                    "purpose": (
                        "Alternative to steps 2-3: if a data contract (ODCS) exists, generate checks "
                        "directly from it. Output 'rules' feeds into validate_checks and run_checks."
                    ),
                    "async": True,
                },
                {
                    "tool": "save_checks",
                    "purpose": (
                        "Persist a validated rule set to a table in your private per-user MCP schema "
                        "(dqx_mcp_<you>) so DQX pipelines (or a later session) can reuse it."
                    ),
                    "async": True,
                },
                {
                    "tool": "load_checks",
                    "purpose": "Retrieve a previously saved rule set by location; output feeds run_checks.",
                    "async": True,
                },
                {
                    "tool": "apply_checks_and_save_to_table",
                    "purpose": (
                        "Operationalized alternative to run_checks (step 5): write valid/quarantine rows "
                        "to Delta tables in your private per-user MCP schema instead of returning a sample."
                    ),
                    "async": True,
                },
            ],
            "notes": [
                "All data tools require a real Unity Catalog table name.",
                "You can modify the generated rules between steps 3 and 5.",
                "Re-run validate_checks after any manual edits to rules.",
                "Rules can come from profiling (steps 2-3) or a data contract "
                "(generate_rules_from_contract); both produce the same format.",
                "To operationalize: save_checks to persist the rule set, and "
                "apply_checks_and_save_to_table to write results to Delta tables.",
            ],
        }
