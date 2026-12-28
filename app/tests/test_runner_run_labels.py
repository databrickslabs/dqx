"""The runner must carry run provenance labels to the engine and the run-level metrics.

``config["run_labels"]`` (run_mode / binding_version) is handed to the engine as
``ExtraParams.user_metadata`` — merged into every result entry but not hashed into
rule fingerprints — and merged into the run-level ``dq_metrics.user_metadata`` map the
score views read. Dropping either wire-up would silently lose the labels, so these tests
pin the call sites in every run path.
"""

import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from databricks.labs.dqx.config import ExtraParams

_TASKS_SRC = Path(__file__).resolve().parent.parent / "tasks" / "src"
if str(_TASKS_SRC) not in sys.path:
    sys.path.insert(0, str(_TASKS_SRC))

_RUN_LABELS = {"run_mode": "published", "binding_version": "2"}
_RUN_ARGS = (
    "main.dqx_studio_tmp.tmp_view_a0dff78afd11",
    "main",
    "dqx_studio",
    "run-1",
    "user@example.com",
)


@pytest.fixture
def runner_module():
    import dqx_task_runner.runner as r  # type: ignore[import-not-found]

    return r


def _config(**overrides) -> dict:
    return {"checks": [], "source_table_fqn": "main.sales.orders", "sample_size": 0, **overrides}


def _run(runner_module, entrypoint: str, config: dict) -> None:
    getattr(runner_module, entrypoint)(MagicMock(), MagicMock(), _RUN_ARGS[0], config, *_RUN_ARGS[1:])


@pytest.fixture
def engine_calls(runner_module, monkeypatch: pytest.MonkeyPatch) -> dict:
    """Stub out Spark-bound collaborators; capture the DQEngine construction and the persisted metrics."""
    import databricks.labs.dqx.engine as dqx_engine
    import databricks.labs.dqx.metrics_observer as dqx_observer

    captured: dict = {"persist": {}}
    invalid_df = MagicMock()
    invalid_df.count.return_value = 0
    observation = MagicMock()
    observation.get = {"input_row_count": "5", "valid_row_count": "5"}
    engine = MagicMock()
    engine.apply_checks_by_metadata_and_split.return_value = (MagicMock(), invalid_df, observation)
    captured["engine_cls"] = MagicMock(return_value=engine)
    monkeypatch.setattr(dqx_engine, "DQEngine", captured["engine_cls"])
    monkeypatch.setattr(dqx_observer, "DQMetricsObserver", MagicMock())
    monkeypatch.setattr(runner_module, "_read_view_with_retry", MagicMock())
    monkeypatch.setattr(runner_module, "_stamp_run_provenance", lambda row, **_: row)
    monkeypatch.setattr(runner_module, "_write_quarantine_records", lambda *a, **k: None)
    monkeypatch.setattr(runner_module, "_persist_observed_metrics", lambda *a, **k: captured["persist"].update(k))
    return captured


@pytest.mark.parametrize("entrypoint", ["_run_dryrun", "_run_scheduled"])
def test_run_labels_reach_the_engine_as_extra_params_user_metadata(runner_module, engine_calls, entrypoint):
    _run(runner_module, entrypoint, _config(run_labels=_RUN_LABELS))

    assert engine_calls["engine_cls"].call_args.kwargs["extra_params"] == ExtraParams(user_metadata=_RUN_LABELS)


@pytest.mark.parametrize("entrypoint", ["_run_dryrun", "_run_scheduled"])
def test_run_labels_are_merged_into_the_run_level_metrics_map(runner_module, engine_calls, entrypoint):
    _run(runner_module, entrypoint, _config(run_labels=_RUN_LABELS))

    assert engine_calls["persist"]["user_metadata"] == _RUN_LABELS


@pytest.mark.parametrize("entrypoint", ["_run_dryrun", "_run_scheduled"])
def test_runs_without_run_labels_pass_no_engine_metadata(runner_module, engine_calls, entrypoint):
    """Other submitters (batch runs, preview) send no run_labels: behaviour is unchanged."""
    _run(runner_module, entrypoint, _config())

    assert engine_calls["engine_cls"].call_args.kwargs["extra_params"] == ExtraParams(user_metadata={})
    assert engine_calls["persist"]["user_metadata"] is None


@pytest.mark.parametrize("entrypoint", ["_run_dryrun", "_run_scheduled"])
def test_sql_check_runs_receive_the_run_labels(runner_module, monkeypatch: pytest.MonkeyPatch, entrypoint):
    sql_check = MagicMock()
    monkeypatch.setattr(runner_module, "_run_dryrun_sql_check", sql_check)

    _run(runner_module, entrypoint, _config(is_sql_check=True, run_labels=_RUN_LABELS))

    assert sql_check.call_args.kwargs["run_labels"] == _RUN_LABELS
