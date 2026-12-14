"""Selection of the AnomalyDetection-Core and -Extended suites and their shards."""

import os
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path

import pytest

from tests.anomaly_suites import SuiteSelection, select_items

REPOSITORY = Path(__file__).resolve().parents[2]
ROOT = Path("/repo/tests/integration_anomaly")


@dataclass
class FakeItem:
    nodeid: str
    path: Path
    markers: set[str] = field(default_factory=set)

    def get_closest_marker(self, name: str) -> object | None:
        return name if name in self.markers else None


def anomaly_items(count: int, core_every: int = 3) -> list[FakeItem]:
    return [
        FakeItem(
            f"tests/integration_anomaly/test_{index % 7}.py::test_case[{index}]",
            ROOT / f"test_{index % 7}.py",
            {"anomaly_core"} if index % core_every == 0 else set(),
        )
        for index in range(count)
    ]


def selected(items: list[FakeItem], **environment: str) -> list[str]:
    kept, _ = select_items(items, SuiteSelection.from_environment(environment), ROOT)
    return [item.nodeid for item in kept]


def test_core_and_extended_partition_the_directory() -> None:
    items = anomaly_items(60)
    core = selected(items, DQX_ANOMALY_SUITE="core")
    extended = selected(items, DQX_ANOMALY_SUITE="extended")
    assert core == [item.nodeid for item in items if "anomaly_core" in item.markers]
    assert not set(core) & set(extended)
    assert sorted(core + extended) == sorted(item.nodeid for item in items)


def test_unset_selects_everything() -> None:
    items = anomaly_items(10)
    assert selected(items) == [item.nodeid for item in items]


@pytest.mark.parametrize("shards", [2, 3])
def test_shards_partition_the_suite_and_are_stable(shards: int) -> None:
    items = anomaly_items(200)
    extended = selected(items, DQX_ANOMALY_SUITE="extended")
    parts = [
        selected(items, DQX_ANOMALY_SUITE="extended", DQX_ANOMALY_SHARD=f"{k}/{shards}") for k in range(1, shards + 1)
    ]
    assert sorted(nodeid for part in parts for nodeid in part) == sorted(extended)
    assert all(parts), "every shard should receive tests"
    # Membership depends on the node id alone, not on collection order.
    reordered = selected(list(reversed(items)), DQX_ANOMALY_SUITE="extended", DQX_ANOMALY_SHARD=f"1/{shards}")
    assert sorted(reordered) == sorted(parts[0])


def test_tests_outside_the_anomaly_directory_are_never_deselected() -> None:
    elsewhere = FakeItem("tests/unit/test_x.py::test_y", Path("/repo/tests/unit/test_x.py"))
    assert selected([elsewhere], DQX_ANOMALY_SUITE="core", DQX_ANOMALY_SHARD="2/2") == [elsewhere.nodeid]


def test_the_suite_value_ignores_case_and_surrounding_space() -> None:
    assert SuiteSelection.from_environment({"DQX_ANOMALY_SUITE": " Core "}).suite == "core"


@pytest.mark.parametrize(
    "environment",
    [
        {"DQX_ANOMALY_SUITE": "nightly"},
        {"DQX_ANOMALY_SHARD": "3/2"},
        {"DQX_ANOMALY_SHARD": "0/2"},
        {"DQX_ANOMALY_SHARD": "half"},
    ],
)
def test_an_invalid_selection_is_rejected(environment: dict[str, str]) -> None:
    with pytest.raises(ValueError):
        SuiteSelection.from_environment(environment)


CONFTEST = """
from pathlib import Path

from tests.anomaly_suites import apply_suite_selection


def pytest_collection_modifyitems(config, items):
    apply_suite_selection(config, items, Path(__file__).parent)
"""

# Mirrors how the CI action re-runs one failed test: it deselects every item whose name differs.
RERUN_FILTER = """
import os


def pytest_collection_modifyitems(config, items):
    wanted = os.environ.get("TEST_FILTER")
    if wanted:
        config.hook.pytest_deselected(items=[item for item in items if item.name != wanted])
        items[:] = [item for item in items if item.name == wanted]
"""

TESTS = """
import pytest


@pytest.mark.anomaly_core
def test_core_a():
    pass


@pytest.mark.anomaly_core
@pytest.mark.parametrize("value", [1, 2, 3])
def test_core_b(value):
    pass


@pytest.mark.parametrize("value", range(12))
def test_edge(value):
    pass
"""


@pytest.fixture
def project(tmp_path: Path) -> Path:
    (tmp_path / "pyproject.toml").write_text(
        '[tool.pytest.ini_options]\naddopts = "--strict-markers"\nmarkers = ["anomaly_core: core"]\n'
    )
    suite = tmp_path / "suite"
    suite.mkdir()
    (suite / "conftest.py").write_text(CONFTEST)
    (suite / "test_cases.py").write_text(TESTS)
    (tmp_path / "rerun_filter.py").write_text(RERUN_FILTER)
    return tmp_path


def run(root: Path, *args: str, **environment: str) -> tuple[int, list[str]]:
    """Run pytest in *root* and return its exit code and the node ids that passed.

    The child loads only the plugins a test asks for and does not inherit the parent's coverage: autoloading
    every installed plugin, and pytest-cov's subprocess hook, are most of what such a run costs.
    """
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("DQX_ANOMALY_", "PYTEST_", "TEST_", "COV_CORE_"))
    }
    env.update(environment)
    env.update(PYTEST_DISABLE_PLUGIN_AUTOLOAD="1", PYTHONPATH=f"{REPOSITORY}{os.pathsep}{root}")
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "suite", "-p", "no:cacheprovider", "-q", "-rA", *args],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    passed = sorted(line.split(" ", 1)[1].strip() for line in result.stdout.splitlines() if line.startswith("PASSED "))
    return result.returncode, passed


def test_workers_select_the_same_tests_as_a_single_process(project: Path) -> None:
    # One suite and one shard together exercise both filters.
    selection = {"DQX_ANOMALY_SUITE": "extended", "DQX_ANOMALY_SHARD": "1/2"}
    code, single = run(project, **selection)
    workers_code, workers = run(project, "-p", "xdist", "-n", "2", **selection)
    assert code == workers_code == 0
    assert single and single == workers


def test_the_actions_rerun_still_finds_a_test_in_the_suite(project: Path) -> None:
    code, passed = run(project, "-p", "rerun_filter", DQX_ANOMALY_SUITE="core", TEST_FILTER="test_core_b[2]")
    assert code == 0
    assert passed == ["suite/test_cases.py::test_core_b[2]"]


def test_an_invalid_selection_fails_the_session(project: Path) -> None:
    code, passed = run(project, DQX_ANOMALY_SUITE="nightly")
    assert code == pytest.ExitCode.USAGE_ERROR
    assert not passed


# Pinned so that moving a test into or out of AnomalyDetection-Core is a reviewed change: update it together with
# the anomaly_core marker.
CORE_TEST_COUNT = 37

COLLECTION_PROBE = """
def pytest_collection_finish(session):
    for item in session.items:
        print("NODE", item.nodeid, item.get_closest_marker("anomaly_core") is not None, sep="\\t")
"""


def test_the_real_anomaly_suite_splits_into_core_and_two_extended_shards(tmp_path: Path) -> None:
    """The actual tests/integration_anomaly collection, split the way CI splits it."""
    (tmp_path / "collection_probe.py").write_text(COLLECTION_PROBE)
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("DQX_ANOMALY_", "PYTEST_", "TEST_", "COV_CORE_"))
    }
    env.update(PYTEST_DISABLE_PLUGIN_AUTOLOAD="1", PYTHONPATH=f"{REPOSITORY}{os.pathsep}{tmp_path}")
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "tests/integration_anomaly", "--collect-only", "-q"]
        + ["-p", "no:cacheprovider", "-p", "collection_probe"],
        cwd=REPOSITORY,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    nodes = {
        fields[1]: fields[2] == "True"
        for fields in (line.split("\t") for line in result.stdout.splitlines())
        if fields[0] == "NODE"
    }
    assert nodes, result.stdout[-2000:] + result.stderr[-2000:]
    core = {nodeid for nodeid, is_core in nodes.items() if is_core}
    assert len(core) == CORE_TEST_COUNT
    extended = set(nodes) - core
    shards = [{nodeid for nodeid in extended if SuiteSelection("extended", k, 2).keeps(nodeid, False)} for k in (1, 2)]
    assert all(shards), "both Extended shards should receive tests"
    assert not shards[0] & shards[1]
    assert shards[0] | shards[1] == extended
