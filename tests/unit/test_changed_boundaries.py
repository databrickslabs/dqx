"""Exercise the CI change-detection script against a throwaway git repository."""

import json
import os
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / ".github" / "scripts" / "changed-boundaries.sh"
ALL_BOUNDARIES = ["core", "studio", "anomaly", "mcp", "skills_and_demos"]


def git(root: Path, *args: str) -> None:
    subprocess.run(
        ["git", "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null", *args],
        cwd=root,
        check=True,
        capture_output=True,
    )


def commit(root: Path, files: dict[str, str | None]) -> None:
    """Write (or, for None, delete) each file and commit the result."""
    for name, content in files.items():
        if content is None:
            git(root, "rm", "-q", name)
            continue
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
        git(root, "add", name)
    git(root, "commit", "-q", "-m", "change")


def boundaries(root: Path, *args: str) -> list[str]:
    # Without GITHUB_OUTPUT the script only prints; in CI it would otherwise append to the step's real outputs.
    env = {key: value for key, value in os.environ.items() if key != "GITHUB_OUTPUT"}
    result = subprocess.run(["bash", str(SCRIPT), *args], cwd=root, check=True, capture_output=True, text=True, env=env)
    return json.loads(result.stdout)


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    """A repository with app, MCP server and docs files on main, checked out on a feature branch."""
    git(tmp_path, "init", "-q", "-b", "main")
    git(tmp_path, "config", "user.email", "test@example.com")
    git(tmp_path, "config", "user.name", "test")
    commit(tmp_path, {"app/moved.py": "x = 1\n", "mcp-server/server.py": "y = 1\n", "docs/index.md": "docs\n"})
    git(tmp_path, "checkout", "-q", "-b", "feature")
    return tmp_path


def test_three_dot_diff_ignores_changes_made_on_the_base_branch(repo: Path) -> None:
    commit(repo, {"app/new.py": "z = 1\n"})
    git(repo, "checkout", "-q", "main")
    commit(repo, {"docs/index.md": "newer docs\n"})
    git(repo, "checkout", "-q", "feature")
    assert boundaries(repo, "main") == ["studio"]


def test_deletion_counts_for_its_boundary(repo: Path) -> None:
    commit(repo, {"mcp-server/server.py": None})
    assert boundaries(repo, "main") == ["mcp"]


def test_rename_counts_for_both_boundaries(repo: Path) -> None:
    commit(repo, {"app/moved.py": None, "mcp-server/moved.py": "x = 1\n"})
    assert boundaries(repo, "main") == ["studio", "mcp"]


def test_unmatched_paths_affect_no_boundary(repo: Path) -> None:
    commit(repo, {"CHANGELOG.md": "notes\n"})
    assert not boundaries(repo, "main")


def test_all_selects_every_boundary(repo: Path) -> None:
    assert boundaries(repo, "--all") == ALL_BOUNDARIES


@pytest.mark.parametrize(
    "path", ["demos/dqx_demo_library.py", "skills/dqx-apply-checks/SKILL.md", ".claude-plugin/plugin.json"]
)
def test_demo_and_skill_changes_select_their_boundary(repo: Path, path: str) -> None:
    commit(repo, {path: "content\n"})
    assert boundaries(repo, "main") == ["skills_and_demos"]


def test_docs_page_change_affects_no_boundary(repo: Path) -> None:
    commit(repo, {"docs/index.md": "newer docs\n"})
    assert not boundaries(repo, "main")


def test_github_outputs_cover_every_boundary(repo: Path) -> None:
    commit(repo, {"demos/demo.py": "x = 1\n"})
    output = repo / "github_output"
    subprocess.run(
        ["bash", str(SCRIPT), "main"],
        cwd=repo,
        check=True,
        capture_output=True,
        env={**os.environ, "GITHUB_OUTPUT": str(output)},
    )
    lines = output.read_text().splitlines()
    assert lines == [f"{b}={'true' if b == 'skills_and_demos' else 'false'}" for b in ALL_BOUNDARIES] + [
        'boundaries=["skills_and_demos"]',
        "anomaly_extended=false",
    ]


def test_anomaly_source_change_also_selects_studio(repo: Path) -> None:
    commit(repo, {"src/databricks/labs/dqx/anomaly/check_funcs.py": "x = 1\n"})
    assert boundaries(repo, "main") == ["studio", "anomaly"]


def test_anomaly_integration_test_change_selects_only_anomaly(repo: Path) -> None:
    commit(repo, {"tests/integration_anomaly/test_x.py": "x = 1\n"})
    assert boundaries(repo, "main") == ["anomaly"]


def outputs(root: Path, *args: str) -> dict[str, str]:
    """Run the script with GITHUB_OUTPUT set and return what it wrote there."""
    output = root / "github_output"
    output.unlink(missing_ok=True)
    subprocess.run(
        ["bash", str(SCRIPT), *args],
        cwd=root,
        check=True,
        capture_output=True,
        env={**os.environ, "GITHUB_OUTPUT": str(output)},
    )
    return dict(line.split("=", 1) for line in output.read_text().splitlines())


@pytest.mark.parametrize(
    "path",
    [
        "src/databricks/labs/dqx/engine.py",
        "src/databricks/labs/dqx/check_funcs.py",
        "src/databricks/labs/dqx/config.py",
        "src/databricks/labs/dqx/errors.py",
        "src/databricks/labs/dqx/utils.py",
        "tests/conftest.py",
        "tests/constants.py",
    ],
)
def test_a_shared_module_change_runs_anomaly_core_but_not_extended(repo: Path, path: str) -> None:
    # Shared code is covered by Core on every pull request and by the nightly run; the label runs Extended for it.
    commit(repo, {path: "x = 1\n"})
    result = outputs(repo, "main")
    assert result["anomaly"] == "true"
    assert result["anomaly_extended"] == "false"


@pytest.mark.parametrize(
    "path",
    [
        "src/databricks/labs/dqx/anomaly/scoring_run.py",
        "tests/integration_anomaly/test_x.py",
        "tests/anomaly_suites.py",
        "tests/session_ledger.py",
        "uv.lock",
        "pyproject.toml",
        ".github/workflows/anomaly.yml",
        ".github/workflows/anomaly-suite.yml",
        ".github/workflows/anomaly-extended-label.yml",
        ".github/workflows/changes.yml",
    ],
)
def test_an_anomaly_related_change_runs_extended(repo: Path, path: str) -> None:
    commit(repo, {path: "x = 1\n"})
    result = outputs(repo, "main")
    assert result["anomaly"] == "true"
    assert result["anomaly_extended"] == "true"


@pytest.mark.parametrize("path", ["app/new.py", "docs/index.md", "tests/unit/test_engine.py"])
def test_a_change_outside_anomaly_does_not_run_extended(repo: Path, path: str) -> None:
    commit(repo, {path: "x = 1\n"})
    assert outputs(repo, "main")["anomaly_extended"] == "false"


def test_all_runs_extended(repo: Path) -> None:
    assert outputs(repo, "--all")["anomaly_extended"] == "true"
