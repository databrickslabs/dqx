"""The session ledger turns a cut-off or crashed CI session into a visible failure."""

import os
import subprocess
import sys
from pathlib import Path

import pytest

from tests.session_ledger import check_ledger

REPOSITORY = Path(__file__).resolve().parents[2]

CONFTEST = """
from tests.session_ledger import register_ledger


def pytest_configure(config):
    register_ledger(config)
"""

# One node id contains spaces, as some parametrised ids do: the ledger keeps one node id per line.
PASSING = """
import pytest


@pytest.mark.parametrize("value", ["id int, value string", *range(5)])
def test_passes(value):
    pass
"""

CRASHING = """
import os


def test_before():
    pass


def test_crashes():
    os._exit(1)


def test_after():
    pass
"""

# Each child session is a fresh pytest process: it loads only the plugins a test asks for, and does not inherit
# the parent's coverage, because autoloading every installed plugin (and pytest-cov's subprocess hook) is most
# of what such a run costs.
WORKERS = ("-p", "xdist", "-n", "2")


def run_suite(directory: Path, tests: str, *args: str, **environment: str) -> Path:
    """Run *tests* under the ledger plugin in *directory* and return the ledger directory."""
    project = directory / "project"
    (project / "suite").mkdir(parents=True)
    (project / "suite" / "conftest.py").write_text(CONFTEST)
    (project / "suite" / "test_cases.py").write_text(tests)
    ledger = directory / "ledger"
    env = {
        key: value for key, value in os.environ.items() if not key.startswith(("DQX_", "PYTEST_", "TEST_", "COV_CORE_"))
    }
    env.update(environment)
    env.update(PYTEST_DISABLE_PLUGIN_AUTOLOAD="1", PYTHONPATH=str(REPOSITORY), DQX_TEST_LEDGER_DIR=str(ledger))
    subprocess.run(
        [sys.executable, "-m", "pytest", "suite", "-p", "no:cacheprovider", "-q", *args],
        cwd=project,
        env=env,
        capture_output=True,
        check=False,
    )
    return ledger


@pytest.fixture(scope="module")
def complete_ledger(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return run_suite(tmp_path_factory.mktemp("complete"), PASSING, *WORKERS)


@pytest.fixture(scope="module")
def crashed_ledger(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return run_suite(tmp_path_factory.mktemp("crashed"), CRASHING, *WORKERS)


def test_a_complete_session_passes_the_check(complete_ledger: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert check_ledger(complete_ledger) == 0
    assert "6 of 6 collected tests finished" in capsys.readouterr().out


def test_a_crashed_worker_fails_the_check_and_names_the_test(
    crashed_ledger: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert check_ledger(crashed_ledger) == 1
    assert "suite/test_cases.py::test_crashes" in capsys.readouterr().out


def test_a_killed_session_fails_the_check(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    ledger = run_suite(tmp_path, CRASHING)
    assert check_ledger(ledger) == 1
    assert "did not finish" in capsys.readouterr().out


def test_a_single_test_rerun_does_not_record(tmp_path: Path) -> None:
    ledger = run_suite(tmp_path, PASSING, TEST_FILTER="test_passes[0]")
    assert not ledger.exists() or not any(ledger.iterdir())


def test_warn_only_reports_without_failing(crashed_ledger: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert check_ledger(crashed_ledger, warn_only=True) == 0
    assert "::warning::" in capsys.readouterr().out


def test_a_missing_ledger_fails_the_check(tmp_path: Path) -> None:
    assert check_ledger(tmp_path / "absent") == 1


def test_the_report_is_appended_to_the_step_summary(complete_ledger: Path, tmp_path: Path) -> None:
    summary = tmp_path / "summary.md"
    check_ledger(complete_ledger, summary=summary)
    assert "Test session ledger: 6 of 6" in summary.read_text()
