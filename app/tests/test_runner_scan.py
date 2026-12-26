"""Scan-mode dispatch, fallback and idempotent, claim-guarded persistence in the task runner."""

import functools
import json
import re
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

_TASKS_SRC = Path(__file__).resolve().parent.parent / "tasks" / "src"
if str(_TASKS_SRC) not in sys.path:
    sys.path.insert(0, str(_TASKS_SRC))

RUN_ID = "run-1"
QUARANTINE = "main.dqx_studio.dq_quarantine_records"
METRICS = "main.dqx_studio.dq_metrics"
RUNS = "main.dqx_studio.dq_validation_runs"
DATASET_STATE = "dq_dataset_check_state"


@pytest.fixture
def runner_module():
    import dqx_task_runner.runner as r  # type: ignore[import-not-found]

    return r


def _config(mode: str, **scan: object) -> dict:
    config = {
        "checks": [{"criticality": "error", "check": {"function": "is_not_null", "arguments": {"column": "id"}}}],
        "source_table_fqn": "main.sales.orders",
        "sample_size": 0,
        "run_type": "scheduled",
        "scan": {
            "mode": mode,
            "end_version": 15,
            "start_version": 12,
            "base_run_id": "base-1",
            "base_state": '{"row_key":["id"],"tracked_dataset_checks":[]}',
            "row_key": ["id"],
            "reference_time": "2026-12-01T00:00:00+00:00",
            "schema_hash": "sh",
            "fallback_reason": None if mode == "incremental" else "no_base_run",
            "changes_view_fqn": "main.dqx_studio_tmp.tmp_view_changes",
        },
    }
    config["scan"].update(scan)
    return config


class FakeStore:
    """In-memory stand-in for the tables a scan writes; per-row state and its marker change independently."""

    def __init__(self) -> None:
        self.tables: dict[str, list[tuple[str, str]]] = {QUARANTINE: [], METRICS: [], RUNS: [(RUN_ID, "RUNNING")]}
        self.marker: tuple[str, int | None] | None = ("base-1", 11)
        self.dataset_marker: tuple[str, int | None] | None = ("base-1", 11)
        self.dataset_writes: list[tuple[str, str]] = []
        self.before_dataset_commit = None
        self.row_writes: list[tuple[str, str]] = []
        self.latest_success = "base-1"
        self.claimed_first_by: tuple[str, int | None] | None = None
        self.claim_conflict = False
        self.apply_conflict = False
        self.replace_conflict = False
        self.before_apply = None
        self.before_replace = None
        self.fail_once: set[str] = set()
        self.log: list[str] = []
        self.modes: list[str] = []
        self.current_run = RUN_ID
        self.real_guard = None
        self.real_pass = None

    def step(self, name: str) -> None:
        self.log.append(name)
        if name in self.fail_once:
            self.fail_once.discard(name)
            raise RuntimeError(f"{name} write failed")

    def other_run_rebuilds(self, run_id: str, version: int) -> None:
        self.marker = (run_id, version)
        self.row_writes.append(("replace", run_id))

    def sql(self, statement: str, args: dict | None = None) -> MagicMock:
        args = args or {}
        result = MagicMock()
        if statement.startswith("DELETE FROM"):
            table = statement.split()[2].replace("`", "")
            keep_running = "status <> 'RUNNING'" in statement
            self.tables[table] = [
                (run, status)
                for run, status in self.tables[table]
                if run != args["run_id"] or (keep_running and status == "RUNNING")
            ]
        elif statement.startswith("UPDATE") and DATASET_STATE in statement:
            expected = (
                (args["base_run_id"], args["base_version"])
                if "base_run_id" in args
                else (args.get("current_run_id"), args.get("current_version"))
            )
            if "source_version = NULL" in statement:
                self.step("claim_dataset")
                if self.dataset_marker == expected:
                    self.dataset_marker = (args["run_id"], None)
            else:
                self.step("commit_dataset")
                if self.before_dataset_commit is not None:
                    self.before_dataset_commit()
                if self.dataset_marker == (args["run_id"], None):
                    self.dataset_marker = (args["run_id"], args["end_version"])
        elif statement.startswith("MERGE INTO") and DATASET_STATE in statement:
            self.step("apply_dataset")
            assert "m.check_name = :marker" in statement and "m.source_version IS NULL" in statement
            if self.dataset_marker == (args["run_id"], None):
                self.dataset_writes.append(("merge", args["run_id"]))
        elif "check_name = :marker" in statement:
            marker = self.dataset_marker
            result.collect.return_value = [{"run_id": marker[0], "source_version": marker[1]}] if marker else []
        elif statement.startswith("UPDATE") and "source_version = NULL" in statement:
            self.step("claim")
            if self.claimed_first_by is not None:
                self.marker, self.claimed_first_by = self.claimed_first_by, None
            if self.claim_conflict:
                self.claim_conflict = False
                raise RuntimeError("[DELTA_CONCURRENT_APPEND] ConcurrentAppendException: files were added")
            expected = (
                (args["base_run_id"], args["base_version"])
                if "base_run_id" in args
                else (args["current_run_id"], args["current_version"])
            )
            if self.marker == expected:
                self.marker = (args["run_id"], None)
        elif statement.startswith("UPDATE"):
            self.step("commit")
            if self.marker == (args["run_id"], None):
                self.marker = (args["run_id"], args["end_version"])
        elif statement.startswith("MERGE INTO"):
            self.step("apply")
            if self.before_apply is not None:
                self.before_apply()
            if self.apply_conflict:
                raise RuntimeError("[DELTA_CONCURRENT_DELETE_READ] ConcurrentDeleteReadException: file was deleted")
            assert "EXISTS (SELECT 1 FROM" in statement and "m.source_version IS NULL" in statement
            if self.marker == (args["run_id"], None):
                self.row_writes.append(("merge", args["run_id"]))
            self.step("applied")
        elif "row_key = :marker" in statement:
            marker = [{"run_id": self.marker[0], "source_version": self.marker[1]}] if self.marker else []
            result.collect.return_value = marker
        elif "status = 'SUCCESS'" in statement:
            result.collect.return_value = [{"run_id": self.latest_success}]
        return result

    def replace(self, ctx, state) -> None:
        self.step("rebuild")
        if self.before_replace is not None:
            self.before_replace()
        if self.replace_conflict:
            raise RuntimeError("[DELTA_CONCURRENT_DELETE_DELETE] ConcurrentDeleteDeleteException")
        self.other_run_rebuilds(ctx.run_id, ctx.end_version)

    def replace_dataset(self, ctx, state) -> None:
        self.step("rebuild_dataset")
        self.dataset_marker = (ctx.run_id, ctx.end_version)
        self.dataset_writes.append(("replace", ctx.run_id))

    def append(self, table: str, status: str) -> None:
        self.step(table)
        self.tables[table].append((self.current_run, status))


def _outcome(runner_module, mode: str, write_state, reason: str | None = None):
    return runner_module._ScanOutcome(
        mode=mode,
        observed={"input_row_count": "3", "valid_row_count": "2", "error_row_count": "1", "warning_row_count": "0"},
        extra_metrics={"source_version": "15"},
        invalid_df=MagicMock(),
        state_totals=runner_module.incremental.CheckTotals(input_row_count=3),
        write_state=write_state,
        changed_rows=2 if mode == "incremental" else None,
        fallback_reason=reason,
    )


@pytest.fixture
def store(runner_module, monkeypatch: pytest.MonkeyPatch) -> FakeStore:
    fake = FakeStore()
    fake.real_guard = runner_module._incremental_guard
    fake.real_pass = runner_module._incremental_scan_pass
    monkeypatch.setattr(runner_module, "_read_view_with_retry", MagicMock())
    monkeypatch.setattr(runner_module, "prepare_evaluated_rows", lambda *_: MagicMock(separate_filters=[]))
    monkeypatch.setattr(runner_module.incremental, "with_reference_time", lambda rules, *_: rules)
    monkeypatch.setattr(runner_module, "_sample_rows", lambda *_: [])
    monkeypatch.setattr(runner_module, "_stamp_run_provenance", lambda row, **_: row)
    monkeypatch.setattr(runner_module, "_incremental_guard", lambda ctx, at_pin=False: None)
    monkeypatch.setattr(runner_module, "_write_quarantine_records", lambda *a, **k: fake.append(QUARANTINE, "row"))
    monkeypatch.setattr(runner_module, "_persist_observed_metrics", lambda *a, **k: fake.append(METRICS, "row"))
    monkeypatch.setattr(runner_module, "_replace_state", fake.replace)
    monkeypatch.setattr(runner_module, "_replace_dataset_state", fake.replace_dataset)

    def full_pass(ctx, full_df, evaluated, reason):
        fake.modes.append(f"full:{reason}")
        write = functools.partial(
            runner_module._write_rebuild_state, ctx, MagicMock(), MagicMock() if ctx.tracked else None
        )
        return _outcome(runner_module, "full", write, reason)

    def incremental_pass(ctx, full_df):
        if fake.marker and fake.marker[0] == ctx.run_id:
            raise runner_module.incremental.ScanFallback("retry_after_partial_write")
        fake.modes.append("incremental")
        write = functools.partial(
            runner_module._write_incremental_state, ctx, MagicMock(), MagicMock() if ctx.tracked else None
        )
        return _outcome(runner_module, "incremental", write)

    monkeypatch.setattr(runner_module, "_full_scan_pass", full_pass)
    monkeypatch.setattr(runner_module, "_incremental_scan_pass", incremental_pass)
    return fake


def _run(runner_module, store: FakeStore, config: dict, run_id: str = RUN_ID) -> MagicMock:
    store.current_run = run_id
    spark = MagicMock()
    spark.sql.side_effect = store.sql
    spark.createDataFrame.return_value.writeTo.side_effect = lambda table: MagicMock(
        append=lambda: store.append(table, "SUCCESS")
    )
    runner_module._run_dryrun(
        spark, MagicMock(), "main.dqx_studio_tmp.tmp_view_a", config, "main", "dqx_studio", run_id, "u"
    )
    return spark


def _result_values(spark: MagicMock) -> dict:
    call = spark.createDataFrame.call_args
    names = [col.split()[0] for col in call.kwargs["schema"].split(", ")]
    return dict(zip(names, call.args[0][0]))


def _ctx(runner_module, store: FakeStore):
    spark = MagicMock()
    spark.sql.side_effect = store.sql
    return runner_module._ScanContext(
        spark, MagicMock(), _config("incremental"), "main", "dqx_studio", RUN_ID, "dqx_app_scheduled", []
    )


def test_incremental_write_claims_applies_and_commits_before_quarantine_metrics_and_success(runner_module, store):
    spark = _run(runner_module, store, _config("incremental"))
    assert store.log == ["claim", "apply", "applied", "commit", QUARANTINE, METRICS, RUNS]
    assert store.marker == (RUN_ID, 15)
    assert store.row_writes == [("merge", RUN_ID)]
    values = _result_values(spark)
    assert values["scan_mode"] == "incremental"
    assert (values["start_version"], values["end_version"], values["base_run_id"]) == (12, 15, "base-1")
    assert values["changed_rows"] == 2
    assert values["scan_state_json"] is not None


@pytest.mark.parametrize("failing_step", ["claim", "apply", "applied", "commit", QUARANTINE, METRICS, RUNS])
def test_retry_of_the_same_run_after_a_failed_write_leaves_one_copy_of_everything(runner_module, store, failing_step):
    store.fail_once.add(failing_step)
    with pytest.raises(RuntimeError, match="write failed"):
        _run(runner_module, store, _config("incremental"))
    store.tables[RUNS].append((RUN_ID, "FAILED"))

    spark = _run(runner_module, store, _config("incremental"))

    assert store.tables[QUARANTINE] == [(RUN_ID, "row")]
    assert store.tables[METRICS] == [(RUN_ID, "row")]
    assert store.tables[RUNS] == [(RUN_ID, "RUNNING"), (RUN_ID, "SUCCESS")]
    assert store.marker == (RUN_ID, 15)
    claimed_before_failure = failing_step != "claim"
    assert _result_values(spark)["scan_mode"] == ("full" if claimed_before_failure else "incremental")
    if claimed_before_failure:
        assert store.modes[-1] == "full:retry_after_partial_write"


@pytest.mark.parametrize("lose", ["claimed_first", "conflict"])
def test_losing_the_claim_leaves_rows_untouched_and_rebuilds_in_full(runner_module, store, lose):
    if lose == "claimed_first":
        store.claimed_first_by = ("other-run", None)
    else:
        store.claim_conflict = True
    spark = _run(runner_module, store, _config("incremental"))
    assert "apply" not in store.log
    assert store.row_writes == [("replace", RUN_ID)]
    assert store.modes == ["incremental", "full:concurrent_state_write"]
    values = _result_values(spark)
    assert (values["scan_mode"], values["fallback_reason"]) == ("full", "concurrent_state_write")
    assert values["scan_state_json"] is not None
    assert store.marker == (RUN_ID, 15)


@pytest.mark.parametrize("crash_at", ["apply", "commit"])
def test_crash_between_claim_and_commit_makes_the_next_run_rebuild(runner_module, monkeypatch, store, crash_at):
    store.fail_once.add(crash_at)
    with pytest.raises(RuntimeError, match="write failed"):
        _run(runner_module, store, _config("incremental"))
    assert store.marker == (RUN_ID, None)
    assert store.row_writes == ([("merge", RUN_ID)] if crash_at == "commit" else [])
    store.latest_success = "base-1"

    monkeypatch.setattr(runner_module, "_incremental_guard", store.real_guard)
    spark = _run(runner_module, store, _config("incremental"), run_id="run-2")

    assert store.modes[-1] == "full:state_mismatch"
    assert store.row_writes[-1] == ("replace", "run-2")
    assert store.marker == ("run-2", 15)
    assert _result_values(spark)["fallback_reason"] == "state_mismatch"


@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (RuntimeError("[DELTA_MISSING_CHANGE_DATA] range not recorded"), "cdf_unavailable"),
        (RuntimeError("[DELTA_MISSING_ROW_TRACKING_FOR_CDC] no row tracking"), "cdf_unavailable"),
        ("row_count_mismatch", "row_count_mismatch"),
        ("base_run_superseded", "base_run_superseded"),
    ],
)
def test_incremental_pass_falls_back_to_a_full_scan(runner_module, monkeypatch, store, error, reason):
    def failing(ctx, df):
        if isinstance(error, str):
            raise runner_module.incremental.ScanFallback(error)
        raise error

    monkeypatch.setattr(runner_module, "_incremental_scan_pass", failing)
    spark = _run(runner_module, store, _config("incremental"))
    assert store.modes == [f"full:{reason}"]
    values = _result_values(spark)
    assert (values["scan_mode"], values["fallback_reason"], values["start_version"]) == ("full", reason, None)


def test_stale_state_before_writing_falls_back_to_a_full_scan(runner_module, monkeypatch, store):
    monkeypatch.setattr(runner_module, "_incremental_guard", lambda ctx: "state_mismatch")
    spark = _run(runner_module, store, _config("incremental"))
    assert store.modes == ["incremental", "full:state_mismatch"]
    assert "apply" not in store.log
    assert store.row_writes == [("replace", RUN_ID)]
    assert _result_values(spark)["fallback_reason"] == "state_mismatch"


def test_runs_finishing_out_of_order_make_the_next_run_rebuild(runner_module, monkeypatch, store):
    store.latest_success = "run-v16"
    store.marker = ("run-v15", 15)
    monkeypatch.setattr(runner_module, "_incremental_guard", store.real_guard)

    spark = _run(runner_module, store, _config("incremental", base_run_id="run-v16", start_version=17))

    assert store.modes == ["incremental", "full:state_mismatch"]
    values = _result_values(spark)
    assert (values["scan_mode"], values["fallback_reason"]) == ("full", "state_mismatch")
    assert values["scan_state_json"] is not None
    assert store.marker == (RUN_ID, 15)


def test_the_guard_accepts_exactly_the_base_runs_committed_state(runner_module, store):
    store.marker = ("base-1", 11)
    assert store.real_guard(_ctx(runner_module, store)) is None
    for marker in [("base-1", 10), ("base-1", 12), ("base-1", None), ("other", 11), ("other", None), None]:
        store.marker = marker
        assert store.real_guard(_ctx(runner_module, store)) == "state_mismatch"
    store.latest_success = "newer"
    store.marker = ("base-1", 11)
    assert store.real_guard(_ctx(runner_module, store)) == "base_run_superseded"


def test_the_guard_ignores_runs_without_a_fingerprint_when_finding_the_latest_state(runner_module, store):
    spark = MagicMock()
    spark.sql.side_effect = store.sql
    ctx = runner_module._ScanContext(
        spark, MagicMock(), _config("incremental"), "main", "dqx_studio", RUN_ID, "dqx_app_scheduled", []
    )
    store.real_guard(ctx)
    latest_query = next(c.args[0] for c in spark.sql.call_args_list if "status = 'SUCCESS'" in c.args[0])
    assert "rule_set_fingerprint IS NOT NULL" in latest_query


@pytest.mark.parametrize(
    ("base_state", "reason"),
    [
        ('{"row_key":["other"],"tracked_dataset_checks":[]}', "row_key_changed"),
        ('{"input_row_count":3}', "row_key_changed"),
        ('{"row_key":["id"],"tracked_dataset_checks":["k_is_not_unique"]}', "tracked_checks_changed"),
    ],
)
def test_the_guard_rebuilds_a_state_keyed_or_tracked_differently(runner_module, store, base_state, reason):
    spark = MagicMock()
    spark.sql.side_effect = store.sql
    ctx = runner_module._ScanContext(
        spark,
        MagicMock(),
        _config("incremental", base_state=base_state),
        "main",
        "dqx_studio",
        RUN_ID,
        "dqx_app_scheduled",
        [],
    )
    assert store.real_guard(ctx) == reason


def test_merge_after_a_concurrent_rebuild_changes_no_rows_and_the_next_run_folds_the_rebuild(
    runner_module, monkeypatch, store
):
    store.before_apply = lambda: store.other_run_rebuilds("other-run", 16)
    store.fail_once.add("applied")
    with pytest.raises(RuntimeError, match="write failed"):
        _run(runner_module, store, _config("incremental"))
    assert ("merge", RUN_ID) not in store.row_writes
    assert store.marker == ("other-run", 16)

    store.before_apply = None
    store.latest_success = "other-run"
    monkeypatch.setattr(runner_module, "_incremental_guard", store.real_guard)
    spark = _run(runner_module, store, _config("incremental", base_run_id="other-run", start_version=17), "run-2")

    assert store.row_writes == [("replace", "other-run"), ("merge", "run-2")]
    assert store.marker == ("run-2", 15)
    assert _result_values(spark)["scan_mode"] == "incremental"


def test_merge_that_conflicts_with_a_concurrent_write_is_rebuilt_in_full(runner_module, store):
    store.apply_conflict = True
    spark = _run(runner_module, store, _config("incremental"))
    assert ("merge", RUN_ID) not in store.row_writes
    assert store.modes == ["incremental", "full:concurrent_state_write"]
    assert store.marker == (RUN_ID, 15)
    assert _result_values(spark)["scan_state_json"] is not None


def test_two_concurrent_rebuilders_never_both_become_the_base(runner_module, store):
    def other_rebuilder_claims_and_replaces() -> None:
        assert store.marker == (RUN_ID, None)
        store.marker = ("other-run", None)
        store.other_run_rebuilds("other-run", 15)
        store.replace_conflict = True

    store.before_replace = other_rebuilder_claims_and_replaces
    spark = _run(runner_module, store, _config("full"))
    values = _result_values(spark)
    assert values["scan_state_json"] is None
    assert values["fallback_reason"] == "no_base_run"
    assert store.marker == ("other-run", 15)
    assert ("replace", RUN_ID) not in store.row_writes


def test_rebuild_that_loses_its_claim_writes_nothing_and_is_no_base(runner_module, store):
    store.claimed_first_by = ("other-run", None)
    store.marker = ("base-1", 11)
    spark = _run(runner_module, store, _config("full"))
    values = _result_values(spark)
    assert values["scan_state_json"] is None
    assert store.row_writes == []
    assert store.marker == ("other-run", None)


def _connect_exception(class_name: str, bases: tuple[type, ...] = (Exception,)) -> type[Exception]:
    def no_error_class(self) -> None:
        return None

    return type(
        class_name,
        bases,
        {"getCondition": no_error_class, "getErrorClass": no_error_class, "getSqlState": no_error_class},
    )


def test_concurrency_conflicts_are_recognised_in_the_spark_connect_shape():
    from dqx_task_runner.incremental import is_concurrency_conflict  # type: ignore[import-not-found]

    spark_connect_exception = _connect_exception("SparkConnectException")
    delta_base = _connect_exception("ConcurrentAppendException")
    connect_conflict = _connect_exception("ConcurrentAppendException", (spark_connect_exception, delta_base))

    assert is_concurrency_conflict(connect_conflict("[DELTA_CONCURRENT_APPEND.ROW_LEVEL_CHANGES] Files were added"))
    assert is_concurrency_conflict(spark_connect_exception("[DELTA_CONCURRENT_APPEND.WITHOUT_HINT] Files were added"))
    assert is_concurrency_conflict(RuntimeError("io.delta.exceptions.ConcurrentTransactionException: y"))
    assert not is_concurrency_conflict(spark_connect_exception("[PERMISSION_DENIED] User does not have MODIFY"))
    assert not is_concurrency_conflict(spark_connect_exception("[CONCURRENT_QUERY] Another instance is active"))


def test_other_incremental_errors_fail_the_run(runner_module, monkeypatch, store):
    monkeypatch.setattr(
        runner_module, "_incremental_scan_pass", MagicMock(side_effect=RuntimeError("PERMISSION_DENIED"))
    )
    with pytest.raises(RuntimeError, match="PERMISSION_DENIED"):
        _run(runner_module, store, _config("incremental"))
    assert store.modes == []
    assert store.tables[QUARANTINE] == []


def test_planned_full_scan_keeps_the_planner_reason(runner_module, store):
    spark = _run(runner_module, store, _config("full"))
    assert store.modes == ["full:no_base_run"]
    assert _result_values(spark)["end_version"] == 15


def test_change_feed_errors_are_not_retried(runner_module, monkeypatch):
    monkeypatch.setattr(runner_module.time, "sleep", MagicMock())
    spark = MagicMock()
    spark.table.side_effect = RuntimeError("[DELTA_MISSING_CHANGE_DATA] x")
    with pytest.raises(RuntimeError):
        runner_module._read_view_with_retry(spark, "main.dqx_studio_tmp.tmp_view_changes")
    assert spark.table.call_count == 1


def test_incremental_quarantine_adds_the_full_table_dataset_results(runner_module, monkeypatch):
    import databricks.labs.dqx.engine as dqx_engine
    import databricks.labs.dqx.metrics_observer as dqx_observer

    inc = runner_module.incremental
    batch_checked, dataset_checked = MagicMock(name="batch_checked"), MagicMock(name="dataset_checked")
    batch_engine, dataset_engine = MagicMock(), MagicMock()
    batch_engine.apply_checks.return_value = (batch_checked, MagicMock(get={"check_metrics": "[]"}))
    dataset_engine.apply_checks.return_value = (dataset_checked, MagicMock(get={"check_metrics": "[]"}))
    monkeypatch.setattr(dqx_engine, "DQEngine", MagicMock(side_effect=[batch_engine, dataset_engine]))
    monkeypatch.setattr(dqx_observer, "DQMetricsObserver", MagicMock())
    monkeypatch.setattr(runner_module, "_incremental_guard", lambda ctx, at_pin=False: None)
    monkeypatch.setattr(runner_module, "_read_view_with_retry", MagicMock())
    monkeypatch.setattr(inc, "latest_changes", MagicMock())
    monkeypatch.setattr(inc, "totals_from_state", lambda *a: (inc.CheckTotals(input_row_count=2), True))
    monkeypatch.setattr(inc, "dataset_issues", lambda *a: inc.DatasetIssues())
    merged = MagicMock(name="merged")
    add = MagicMock(return_value=merged)
    monkeypatch.setattr(runner_module, "_with_full_table_dataset_results", add)

    ctx = MagicMock()
    ctx.scan = {
        "base_state": inc.totals_to_json(inc.CheckTotals(input_row_count=3), ["id"], []),
        "changes_view_fqn": "v",
        "start_version": 12,
    }
    ctx.rules = [MagicMock(spec=["name", "filter"])]
    ctx.tracked = {}
    ctx.tracked_rules = []
    ctx.untracked_dataset_rules = ctx.rules
    ctx.key_columns = ["id"]
    ctx.custom_metrics = []
    full_df = MagicMock()
    full_df.count.return_value = 3

    outcome = runner_module._incremental_scan_pass(ctx, full_df)

    flagged = dataset_engine.get_invalid.return_value.withColumn.return_value
    assert add.call_args.args[:4] == (ctx, full_df, batch_checked, flagged)
    batch_engine.get_invalid.assert_called_with(merged)
    assert outcome.invalid_df is batch_engine.get_invalid.return_value


class _Key:
    """Stand-in for the row key expression: the row key of a row, optionally under an alias."""

    def __init__(self, columns: list[str], name: str | None = None) -> None:
        self.columns = columns
        self.name = name

    def alias(self, name: str) -> "_Key":
        return _Key(self.columns, name)

    def of(self, row: dict) -> str:
        return "|".join(str(row[c]) for c in self.columns)


class _Frame:
    """In-memory stand-in for the DataFrame operations the full-table merge uses."""

    def __init__(self, rows: list[dict]) -> None:
        self.rows = [dict(row) for row in rows]

    def select(self, *columns: object) -> "_Frame":
        return _Frame(
            [
                {c.name if isinstance(c, _Key) else c: c.of(r) if isinstance(c, _Key) else r[c] for c in columns}
                for r in self.rows
            ]
        )

    def withColumn(self, name: str, key: _Key) -> "_Frame":
        return _Frame([{**r, name: key.of(r)} for r in self.rows])

    def join(self, other: "_Frame", on: str, how: str) -> "_Frame":
        keys = {r[on] for r in other.rows}
        assert how in ("left_semi", "left_anti")
        return _Frame([r for r in self.rows if (r[on] in keys) == (how == "left_semi")])

    def drop(self, *columns: str) -> "_Frame":
        return _Frame([{k: v for k, v in r.items() if k not in columns} for r in self.rows])

    def unionByName(self, other: "_Frame") -> "_Frame":
        return _Frame(self.rows + other.rows)


class _Rule:
    """A check over a frame's rows: *failing* returns the ids of the rows it flags among them."""

    def __init__(self, name: str, criticality: str, failing) -> None:
        self.name = name
        self.criticality = criticality
        self.failing = failing


class _Engine:
    """Applies *_Rule*s to a *_Frame* the way DQEngine.apply_checks reports results."""

    def __init__(self, **_: object) -> None:
        pass

    def apply_checks(self, frame: _Frame, rules: list[_Rule]) -> _Frame:
        failing = {rule.name: rule.failing(frame.rows) for rule in rules}

        def results(row: dict, criticality: str) -> list[dict] | None:
            names = [r.name for r in rules if r.criticality == criticality and row["id"] in failing[r.name]]
            return [{"name": n} for n in names] or None

        return _Frame([{**r, "_errors": results(r, "error"), "_warnings": results(r, "warn")} for r in frame.rows])


def _merge_dataset_results(checked: _Frame, flagged: _Frame, key: _Key) -> _Frame:
    dataset: dict[str, dict] = {}
    for row in flagged.rows:
        dataset.setdefault(row["row_key"], row)

    def concat(a: list | None, b: list | None) -> list | None:
        return None if a is None and b is None else (a or []) + (b or [])

    return _Frame(
        [
            {
                **r,
                "_errors": concat(r["_errors"], dataset.get(key.of(r), {}).get("_errors")),
                "_warnings": concat(r["_warnings"], dataset.get(key.of(r), {}).get("_warnings")),
            }
            for r in checked.rows
        ]
    )


def test_quarantine_rows_carry_every_row_tracked_and_untracked_failure_exactly_once(runner_module, monkeypatch):
    import databricks.labs.dqx.engine as dqx_engine

    inc = runner_module.incremental
    monkeypatch.setattr(dqx_engine, "DQEngine", _Engine)
    monkeypatch.setattr(inc, "with_dataset_results", _merge_dataset_results)
    monkeypatch.setattr(inc, "row_rules_of", lambda rules: [r for r in rules if r.name == "v_present"])

    def duplicated_k(rows: list[dict]) -> set[int]:
        return {r["id"] for r in rows if sum(other["k"] == r["k"] for other in rows) > 1}

    row_rule = _Rule("v_present", "warn", lambda rows: {r["id"] for r in rows if r["v"] is None})
    tracked = _Rule("k_is_unique", "error", duplicated_k)
    untracked = _Rule("amount_under_limit", "warn", lambda rows: {r["id"] for r in rows if r["big"]})
    full_df = _Frame(
        [
            {"id": 1, "k": "a", "v": None, "big": True},
            {"id": 2, "k": "a", "v": "x", "big": False},
            {"id": 3, "k": "c", "v": "x", "big": True},
            {"id": 4, "k": "b", "v": "x", "big": True},
            {"id": 5, "k": "b", "v": "x", "big": True},
            {"id": 6, "k": "d", "v": "x", "big": False},
        ]
    )
    key = _Key(["id"])
    ctx = MagicMock()
    ctx.rules = [row_rule, tracked, untracked]
    ctx.tracked_rules = [tracked]
    whole_table = _Engine().apply_checks(full_df, [row_rule, tracked])
    changed_and_newly_failing = _Frame([r for r in whole_table.rows if r["id"] in (1, 2)])
    flagged = _Frame([r for r in _Engine().apply_checks(full_df, [untracked]).rows if r["_warnings"]]).withColumn(
        "row_key", key
    )

    out = runner_module._with_full_table_dataset_results(ctx, full_df, changed_and_newly_failing, flagged, key)

    quarantined = [r for r in out.rows if r["_errors"] or r["_warnings"]]
    assert sorted(r["id"] for r in quarantined) == [1, 2, 3, 4, 5]
    full_scan = {r["id"]: r for r in _Engine().apply_checks(full_df, [row_rule, tracked, untracked]).rows}

    def failures(row: dict) -> set[str]:
        return {e["name"] for e in (row["_errors"] or []) + (row["_warnings"] or [])}

    for row in quarantined:
        assert failures(row) == failures(full_scan[row["id"]])
    for name in ("v_present", "k_is_unique", "amount_under_limit"):
        assert sum(name in failures(r) for r in quarantined) == sum(name in failures(r) for r in full_scan.values())


def test_incremental_pass_validates_the_row_count_before_writing(runner_module, monkeypatch):
    import databricks.labs.dqx.engine as dqx_engine
    import databricks.labs.dqx.metrics_observer as dqx_observer

    inc = runner_module.incremental
    engine = MagicMock()
    engine.apply_checks.return_value = (MagicMock(), MagicMock(get={}))
    monkeypatch.setattr(dqx_engine, "DQEngine", MagicMock(return_value=engine))
    monkeypatch.setattr(dqx_observer, "DQMetricsObserver", MagicMock())
    monkeypatch.setattr(runner_module, "_incremental_guard", lambda ctx, at_pin=False: None)
    monkeypatch.setattr(runner_module, "_read_view_with_retry", MagicMock())
    monkeypatch.setattr(inc, "latest_changes", MagicMock())
    monkeypatch.setattr(inc, "totals_from_state", lambda *a: (inc.CheckTotals(input_row_count=3), True))
    merge = MagicMock()
    monkeypatch.setattr(runner_module, "_write_incremental_state", merge)
    ctx = MagicMock()
    ctx.scan = {
        "base_state": inc.totals_to_json(inc.CheckTotals(), ["id"], []),
        "changes_view_fqn": "v",
        "start_version": 12,
    }
    ctx.rules = []
    ctx.tracked = {}
    full_df = MagicMock()
    full_df.count.return_value = 99

    with pytest.raises(inc.ScanFallback, match="row_count_mismatch"):
        runner_module._incremental_scan_pass(ctx, full_df)
    merge.assert_not_called()


def _tracked_config(mode: str, **scan: object) -> dict:
    scan = {"base_state": '{"row_key":["id"],"tracked_dataset_checks":["k_is_not_unique"]}', **scan}
    config = _config(mode, **scan)
    config["checks"] = [
        *config["checks"],
        {"criticality": "error", "check": {"function": "is_unique", "arguments": {"columns": ["k"]}}},
    ]
    return config


@pytest.fixture
def tracked_store(runner_module, store: FakeStore) -> FakeStore:
    from pyspark.sql.types import LongType, StringType, StructField, StructType

    schema = StructType([StructField("id", LongType()), StructField("k", StringType())])
    runner_module._read_view_with_retry.return_value.schema = schema
    return store


def test_rules_with_a_supported_dataset_check_track_it(runner_module, tracked_store):
    spark = MagicMock()
    ctx = runner_module._ScanContext(
        spark,
        MagicMock(),
        _tracked_config("incremental"),
        "main",
        "dqx_studio",
        RUN_ID,
        "dqx_app_scheduled",
        [],
        schema=runner_module._read_view_with_retry.return_value.schema,
    )
    assert list(ctx.tracked) == ["k_is_not_unique"]
    assert ctx.state_names == ["id_is_null", "k_is_not_unique"]
    assert ctx.untracked_dataset_rules == []
    assert ctx.markers() == [ctx.row_marker, ctx.dataset_marker]


def test_incremental_write_claims_and_commits_both_states(runner_module, tracked_store):
    spark = _run(runner_module, tracked_store, _tracked_config("incremental"))
    assert tracked_store.log == [
        "claim",
        "claim_dataset",
        "apply",
        "applied",
        "apply_dataset",
        "commit_dataset",
        "commit",
        QUARANTINE,
        METRICS,
        RUNS,
    ]
    assert (tracked_store.marker, tracked_store.dataset_marker) == ((RUN_ID, 15), (RUN_ID, 15))
    assert tracked_store.dataset_writes == [("merge", RUN_ID)]
    state = json.loads(_result_values(spark)["scan_state_json"])
    assert (state["row_key"], state["tracked_dataset_checks"]) == (["id"], ["k_is_not_unique"])


def test_full_rebuild_replaces_the_dataset_state_before_the_row_state(runner_module, tracked_store):
    spark = _run(runner_module, tracked_store, _tracked_config("full"))
    assert tracked_store.log.index("rebuild_dataset") < tracked_store.log.index("rebuild")
    assert (tracked_store.marker, tracked_store.dataset_marker) == ((RUN_ID, 15), (RUN_ID, 15))
    assert _result_values(spark)["scan_state_json"] is not None


def test_the_guard_requires_the_base_runs_dataset_state(runner_module, tracked_store):
    spark = MagicMock()
    spark.sql.side_effect = tracked_store.sql
    ctx = runner_module._ScanContext(
        spark,
        MagicMock(),
        _tracked_config("incremental"),
        "main",
        "dqx_studio",
        RUN_ID,
        "dqx_app_scheduled",
        [],
        schema=runner_module._read_view_with_retry.return_value.schema,
    )
    assert tracked_store.real_guard(ctx) is None
    tracked_store.dataset_marker = None
    assert tracked_store.real_guard(ctx) == "dataset_state_missing"
    tracked_store.dataset_marker = ("other", 11)
    assert tracked_store.real_guard(ctx) == "state_mismatch"
    tracked_store.dataset_marker = (RUN_ID, None)
    assert tracked_store.real_guard(ctx) == "retry_after_partial_write"


def test_losing_the_dataset_claim_leaves_rows_untouched_and_rebuilds_in_full(runner_module, tracked_store):
    tracked_store.dataset_marker = ("other-run", 11)
    spark = _run(runner_module, tracked_store, _tracked_config("incremental"))
    assert "apply" not in tracked_store.log and "apply_dataset" not in tracked_store.log
    assert tracked_store.modes == ["incremental", "full:concurrent_state_write"]
    assert (tracked_store.marker, tracked_store.dataset_marker) == ((RUN_ID, 15), (RUN_ID, 15))
    assert _result_values(spark)["fallback_reason"] == "concurrent_state_write"


def test_crash_between_the_two_commits_makes_the_next_run_rebuild(runner_module, monkeypatch, tracked_store):
    tracked_store.fail_once.add("commit")
    with pytest.raises(RuntimeError, match="write failed"):
        _run(runner_module, tracked_store, _tracked_config("incremental"))
    assert (tracked_store.marker, tracked_store.dataset_marker) == ((RUN_ID, None), (RUN_ID, 15))

    monkeypatch.setattr(runner_module, "_incremental_guard", tracked_store.real_guard)
    spark = _run(runner_module, tracked_store, _tracked_config("incremental"), run_id="run-2")

    assert tracked_store.modes[-1] == "full:state_mismatch"
    assert (tracked_store.marker, tracked_store.dataset_marker) == (("run-2", 15), ("run-2", 15))
    assert _result_values(spark)["fallback_reason"] == "state_mismatch"


def test_a_rebuild_stealing_the_claim_before_the_commit_sends_the_run_to_its_own_rebuild(runner_module, tracked_store):
    def other_run_rebuilds_both() -> None:
        tracked_store.before_dataset_commit = None
        tracked_store.dataset_marker = ("other-run", 16)
        tracked_store.other_run_rebuilds("other-run", 16)

    tracked_store.before_dataset_commit = other_run_rebuilds_both
    spark = _run(runner_module, tracked_store, _tracked_config("incremental"))
    assert tracked_store.modes == ["incremental", "full:concurrent_state_write"]
    values = _result_values(spark)
    assert (values["scan_mode"], values["fallback_reason"]) == ("full", "concurrent_state_write")
    assert (tracked_store.marker, tracked_store.dataset_marker) == ((RUN_ID, 15), (RUN_ID, 15))


def test_interleaved_rebuilds_leaving_mixed_markers_make_neither_run_a_base(runner_module, tracked_store):
    original = tracked_store.other_run_rebuilds
    tracked_store.other_run_rebuilds = lambda run_id, version: original("other-run", version)
    spark = _run(runner_module, tracked_store, _tracked_config("full"))
    assert (tracked_store.marker, tracked_store.dataset_marker) == (("other-run", 15), (RUN_ID, 15))
    assert _result_values(spark)["scan_state_json"] is None


class PinnedStore:
    """State tables with a history: markers are read at a pinned version or at the latest one."""

    def __init__(self) -> None:
        self.history: dict[str, list[tuple[str, int | None]]] = {
            "dq_row_results": [("base-1", 11)],
            DATASET_STATE: [("base-1", 11)],
        }

    def write(self, table: str, marker: tuple[str, int | None]) -> None:
        self.history[table].append(marker)

    def sql(self, statement: str, args: dict | None = None) -> MagicMock:
        result = MagicMock()
        table = DATASET_STATE if DATASET_STATE in statement else "dq_row_results"
        if statement.startswith("DESCRIBE HISTORY"):
            result.collect.return_value = [{"version": len(self.history[table]) - 1}]
        elif "status = 'SUCCESS'" in statement:
            result.collect.return_value = [{"run_id": "base-1"}]
        else:
            match = re.search(r"VERSION AS OF (\d+)", statement)
            run_id, version = self.history[table][int(match.group(1)) if match else -1]
            result.collect.return_value = [{"run_id": run_id, "source_version": version}]
        return result


def _pinned_ctx(runner_module, store: PinnedStore):
    spark = MagicMock()
    spark.sql.side_effect = store.sql
    return runner_module._ScanContext(
        spark,
        MagicMock(),
        _tracked_config("incremental"),
        "main",
        "dqx_studio",
        RUN_ID,
        "dqx_app_scheduled",
        [],
        schema=runner_module._read_view_with_retry.return_value.schema,
    )


def test_a_state_write_before_the_pin_is_seen_by_the_guard_and_falls_back(runner_module, monkeypatch, tracked_store):
    monkeypatch.setattr(runner_module, "_incremental_guard", tracked_store.real_guard)
    store = PinnedStore()
    ctx = _pinned_ctx(runner_module, store)
    store.write(DATASET_STATE, ("other-run", None))
    with pytest.raises(runner_module.incremental.ScanFallback, match="state_mismatch"):
        tracked_store.real_pass(ctx, MagicMock())
    assert ctx.pinned == {"main.dqx_studio.dq_row_results": 0, f"main.dqx_studio.{DATASET_STATE}": 1}


def test_a_state_write_after_the_pin_never_mixes_into_the_fold(runner_module, monkeypatch, tracked_store):
    monkeypatch.setattr(runner_module, "_incremental_guard", tracked_store.real_guard)
    store = PinnedStore()
    ctx = _pinned_ctx(runner_module, store)
    ctx.pin_stored_state()
    store.write("dq_row_results", ("other-run", 16))
    store.write(DATASET_STATE, ("other-run", 16))

    assert runner_module._incremental_guard(ctx, at_pin=True) is None
    ctx.stored_state()
    ctx.stored_dataset_state()
    versions = [c.args for c in ctx.spark.read.option.call_args_list]
    assert versions == [("versionAsOf", 0), ("versionAsOf", 0)]
    assert runner_module._incremental_guard(ctx) == "state_mismatch"


def test_a_state_write_during_the_pass_sends_the_run_to_a_full_rebuild(runner_module, monkeypatch, tracked_store):
    monkeypatch.setattr(runner_module, "_incremental_guard", tracked_store.real_guard)

    def pass_while_another_run_rebuilds(ctx, full_df):
        tracked_store.modes.append("incremental")
        tracked_store.dataset_marker = ("other-run", 16)
        write = functools.partial(runner_module._write_incremental_state, ctx, MagicMock(), MagicMock())
        return _outcome(runner_module, "incremental", write)

    monkeypatch.setattr(runner_module, "_incremental_scan_pass", pass_while_another_run_rebuilds)
    spark = _run(runner_module, tracked_store, _tracked_config("incremental"))
    assert tracked_store.modes == ["incremental", "full:state_mismatch"]
    assert "apply" not in tracked_store.log and "apply_dataset" not in tracked_store.log
    assert _result_values(spark)["fallback_reason"] == "state_mismatch"
    assert (tracked_store.marker, tracked_store.dataset_marker) == ((RUN_ID, 15), (RUN_ID, 15))


def _score(entries: list[dict]) -> float:
    rates = [1 - (e["error_count"] + e["warning_count"]) / e["checked_count"] for e in entries if e["checked_count"]]
    return sum(rates) / len(rates)


@pytest.mark.parametrize(
    "batch_entries",
    [None, [{"check_name": "id_present", "error_count": 0, "warning_count": 0, "checked_count": 1}]],
    ids=["deletes_only", "batch_reports_only_its_own_rows"],
)
def test_row_checks_keep_their_folded_entries_whatever_the_batch_observed(runner_module, monkeypatch, batch_entries):
    import databricks.labs.dqx.engine as dqx_engine
    import databricks.labs.dqx.metrics_observer as dqx_observer
    from databricks.labs.dqx import check_funcs
    from databricks.labs.dqx.rule import DQRowRule

    inc = runner_module.incremental
    rules = [
        DQRowRule(name="id_present", criticality="error", check_func=check_funcs.is_not_null, column="id"),
        DQRowRule(
            name="name_present", criticality="warn", check_func=check_funcs.is_not_null, column="name", filter="id > 1"
        ),
    ]
    fail_id = inc.RowResult(errors=frozenset({"id_present"}))
    fail_name = inc.RowResult(warnings=frozenset({"name_present"}), evaluated=frozenset({"name_present"}))
    passing = inc.RowResult(evaluated=frozenset({"name_present"}))
    base_rows = {"a": fail_id, "b": fail_name, "c": passing, "d": passing, "e": fail_name}
    deleted = ["c", "e"]
    remaining = [row for key, row in base_rows.items() if key not in deleted]

    observation = {} if batch_entries is None else {"check_metrics": json.dumps(batch_entries)}
    engine = MagicMock()
    engine.apply_checks.return_value = (MagicMock(), MagicMock(get=observation))
    monkeypatch.setattr(dqx_engine, "DQEngine", MagicMock(return_value=engine))
    monkeypatch.setattr(dqx_observer, "DQMetricsObserver", MagicMock())
    monkeypatch.setattr(runner_module, "_incremental_guard", lambda ctx, at_pin=False: None)
    monkeypatch.setattr(runner_module, "_read_view_with_retry", MagicMock())
    monkeypatch.setattr(inc, "latest_changes", MagicMock())
    totals = iter([(inc.totals_of(base_rows[key] for key in deleted), True), (inc.CheckTotals(), True)])
    monkeypatch.setattr(inc, "totals_from_state", lambda *a: next(totals))

    ctx = MagicMock()
    ctx.scan = {
        "base_state": inc.totals_to_json(inc.totals_of(base_rows.values()), ["id"], []),
        "changes_view_fqn": "v",
        "start_version": 12,
    }
    ctx.rules = rules
    ctx.tracked = {}
    ctx.tracked_rules = []
    ctx.untracked_dataset_rules = []
    ctx.filtered = ["name_present"]
    ctx.custom_metrics = []
    full_df = MagicMock()
    full_df.count.return_value = len(remaining)

    outcome = runner_module._incremental_scan_pass(ctx, full_df)

    full = inc.totals_of(remaining)
    expected = [
        {
            "check_name": rule.name,
            "rule_fingerprint": rule.rule_fingerprint,
            "error_count": full.error_counts.get(rule.name, 0),
            "warning_count": full.warning_counts.get(rule.name, 0),
            "checked_count": full.evaluated_counts.get(rule.name, 0) if rule.filter else full.input_row_count,
        }
        for rule in rules
    ]
    entries = json.loads(outcome.observed["check_metrics"])
    assert entries == expected
    assert _score(entries) == pytest.approx(_score(expected))
    assert outcome.observed["input_row_count"] == str(len(remaining))


SKETCH_CHECK = {
    "name": "v_median",
    "criticality": "error",
    "check": {
        "function": "is_aggr_not_greater_than",
        "arguments": {"column": "v", "aggr_type": "median", "limit": 50},
    },
}


def _sketch_schema():
    from pyspark.sql.types import LongType, StructField, StructType

    return StructType([StructField("id", LongType()), StructField("v", LongType())])


def _sketch_config(threshold: float = 1.0) -> dict:
    config = _config("incremental", uncertainty_threshold=threshold)
    config["checks"] = [*config["checks"], SKETCH_CHECK]
    return config


def _fake_sketch_check(p_wrong: float) -> MagicMock:
    check = MagicMock(is_approximate=True, is_global=True)
    check.evaluate.return_value.agg.return_value.collect.return_value = [(p_wrong,)]
    return check


@pytest.fixture
def sketch_pass(runner_module, monkeypatch: pytest.MonkeyPatch):
    """Run the tracked pass of one fake sketch check; record the state changes and the re-check."""
    import databricks.labs.dqx.engine as engine_module

    written: list[tuple] = []
    engine = MagicMock()
    monkeypatch.setattr(engine_module, "DQEngine", engine)
    monkeypatch.setattr(
        runner_module.incremental,
        "dataset_state_changes",
        lambda name, before, after: written.append((name, before, after)) or MagicMock(),
    )

    def run(p_wrong: float, threshold: float):
        from databricks.labs.dqx.incremental.sketches import QuantileSketchState

        ctx = runner_module._ScanContext(
            MagicMock(),
            MagicMock(),
            _sketch_config(threshold),
            "main",
            "dqx_studio",
            RUN_ID,
            "dqx_app_scheduled",
            [],
            schema=_sketch_schema(),
        )
        assert isinstance(ctx.tracked["v_median"], QuantileSketchState)
        check = _fake_sketch_check(p_wrong)
        ctx.tracked = {"v_median": check}
        full_df = MagicMock(columns=["id", "v"])
        result = runner_module._tracked_pass(ctx, full_df, MagicMock(), MagicMock())
        return ctx, check, full_df, result, written, engine.return_value.apply_checks

    return run


def test_an_uncertain_sketch_check_reruns_on_the_full_table_and_rebuilds_its_state(sketch_pass):
    ctx, check, full_df, result, written, apply_checks = sketch_pass(p_wrong=0.02, threshold=1.0)

    assert (result.uncertain, result.full_table) == (["v_median"], ["v_median"])
    check.initialize.assert_called_once_with(full_df)
    assert [(name, after) for name, _, after in written] == [("v_median", check.initialize.return_value)]
    rows, rules = apply_checks.call_args.args
    assert rows is full_df.where.return_value.select.return_value
    assert "v_median" in [rule.name for rule in rules]
    modes = json.loads(ctx.dataset_modes(result.full_table, result.uncertain) or "")
    assert (modes["uncertain"], modes["approximate"], modes["incremental"]) == (["v_median"], [], [])


def test_a_sketch_check_below_the_threshold_stays_approximate(sketch_pass):
    ctx, check, _, result, written, apply_checks = sketch_pass(p_wrong=0.001, threshold=1.0)

    assert (result.uncertain, result.full_table) == ([], [])
    check.initialize.assert_not_called()
    assert [(name, after) for name, _, after in written] == [("v_median", check.merge.return_value)]
    apply_checks.assert_not_called()
    modes = json.loads(ctx.dataset_modes(result.full_table, result.uncertain) or "")
    assert (modes["uncertain"], modes["approximate"], modes["incremental"]) == ([], ["v_median"], ["v_median"])


def test_the_threshold_is_a_percent_of_the_worst_verdict(sketch_pass):
    assert sketch_pass(p_wrong=0.02, threshold=5.0)[3].uncertain == []
    assert sketch_pass(p_wrong=0.0, threshold=0.0)[3].uncertain == []
    assert sketch_pass(p_wrong=1e-9, threshold=0.0)[3].uncertain == ["v_median"]


def test_an_uncertain_rebuild_is_written_under_the_dataset_marker(runner_module, store, monkeypatch):
    runner_module._read_view_with_retry.return_value.schema = _sketch_schema()

    def incremental_pass(ctx, full_df):
        write = functools.partial(runner_module._write_incremental_state, ctx, MagicMock(), MagicMock())
        outcome = _outcome(runner_module, "incremental", write)
        outcome.dataset_modes = ctx.dataset_modes(["v_median"], ["v_median"])
        return outcome

    monkeypatch.setattr(runner_module, "_incremental_scan_pass", incremental_pass)
    spark = _run(runner_module, store, _sketch_config())

    assert store.log[:7] == ["claim", "claim_dataset", "apply", "applied", "apply_dataset", "commit_dataset", "commit"]
    assert (store.marker, store.dataset_marker) == ((RUN_ID, 15), (RUN_ID, 15))
    assert store.dataset_writes == [("merge", RUN_ID)]
    modes = json.loads(_result_values(spark)["dataset_check_modes"])
    assert (modes["uncertain"], modes["approximate"]) == (["v_median"], [])
