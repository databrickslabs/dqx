"""The deploy helpers unbind the Studio 0.1.2 Lakebase role only when it is still in bundle state.

Each test runs the real ``make app-deploy`` recipe (or ``make.ps1``) from a copy in a
temporary directory, against a fake ``databricks`` CLI that records its calls. The
release target skips the local build, so nothing but the deploy commands runs.
"""

import os
import shutil
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[2]
_OVERLAY = "target.legacy-lakebase-role.yml"

_DeployRunner = Callable[..., tuple[subprocess.CompletedProcess[str], list[str]]]

# Records each call; answers --version and bundle summary; fails on request.
_FAKE_CLI = """#!/bin/sh
echo "$*" >> "$FAKE_LOG"
case "$*" in
  --version*) echo "Databricks CLI v1.17.0"; exit 0 ;;
  *"bundle summary"*)
    [ -f target.legacy-lakebase-role.yml ] || { echo "overlay missing" >&2; exit 3; }
    [ "$FAKE_SUMMARY_RC" = "1" ] && exit 1
    if [ "$FAKE_ROLE_IN_STATE" = "1" ]; then
      printf '{"resources": {"postgres_roles": {"app_sp": {\\n  "id": "projects/p/branches/b/roles/sp-x"\\n}}}}\\n'
    else
      printf '{"resources": {"postgres_roles": {"app_sp": {"modified_status": "created"}}}}\\n'
    fi
    exit 0 ;;
  *"bundle deployment unbind"*) exit "${FAKE_UNBIND_RC:-0}" ;;
  *"bundle deploy"*)
    [ -f target.legacy-lakebase-role.yml ] && echo "OVERLAY_AT_DEPLOY" >> "$FAKE_LOG"
    exit 0 ;;
esac
exit 0
"""


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    """A minimal checkout: the Makefile, make.ps1 and the legacy-role overlay."""
    shutil.copy(_REPO / "Makefile", tmp_path / "Makefile")
    shutil.copy(_REPO / "make.ps1", tmp_path / "make.ps1")
    scripts = tmp_path / "app" / "scripts"
    scripts.mkdir(parents=True)
    shutil.copy(_REPO / "app" / "scripts" / "legacy_lakebase_role.yml", scripts / "legacy_lakebase_role.yml")
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    cli = fake_bin / "databricks"
    cli.write_text(_FAKE_CLI, encoding="utf-8")
    cli.chmod(0o755)
    return tmp_path


def _deploy(workspace: Path, command: list[str], **fake: str) -> tuple[subprocess.CompletedProcess[str], list[str]]:
    log = workspace / "calls.log"
    env = {**os.environ, "PATH": f"{workspace / 'bin'}{os.pathsep}{os.environ['PATH']}", "FAKE_LOG": str(log), **fake}
    result = subprocess.run(command, cwd=workspace, env=env, capture_output=True, text=True, check=False)
    calls = log.read_text(encoding="utf-8").splitlines() if log.exists() else []
    return result, calls


def _make(workspace: Path, **fake: str) -> tuple[subprocess.CompletedProcess[str], list[str]]:
    return _deploy(workspace, ["make", "app-deploy", "PROFILE=p", "TARGET=release"], **fake)


def _powershell(workspace: Path, **fake: str) -> tuple[subprocess.CompletedProcess[str], list[str]]:
    command = ["pwsh", "-NoProfile", "-File", "make.ps1", "app-deploy", "-Profile", "p", "-Target", "release"]
    return _deploy(workspace, command, **fake)


def _ran(calls: list[str], fragment: str) -> bool:
    return any(fragment in call for call in calls)


_RUNNERS = [
    pytest.param(
        _make,
        marks=pytest.mark.skipif(shutil.which("make") is None or sys.platform == "win32", reason="needs make + sh"),
        id="make",
    ),
    pytest.param(
        _powershell,
        marks=pytest.mark.skipif(shutil.which("pwsh") is None or sys.platform == "win32", reason="needs pwsh + sh"),
        id="make.ps1",
    ),
]


@pytest.mark.parametrize("deploy", _RUNNERS)
def test_fresh_install_skips_the_unbind_and_deploys(workspace: Path, deploy: _DeployRunner) -> None:
    result, calls = deploy(workspace)

    assert result.returncode == 0, result.stderr
    assert _ran(calls, "bundle summary")
    assert not _ran(calls, "bundle deployment unbind")
    assert _ran(calls, "bundle deploy ") and _ran(calls, "bundle run")
    deploy_call = next(call for call in calls if call.startswith("bundle deploy "))
    assert "--var legacy_lakebase_role_unbound=true" in deploy_call
    assert "OVERLAY_AT_DEPLOY" not in calls
    assert not (workspace / "app" / _OVERLAY).exists()


@pytest.mark.parametrize("deploy", _RUNNERS)
def test_upgrade_unbinds_the_legacy_role_before_deploying(workspace: Path, deploy: _DeployRunner) -> None:
    result, calls = deploy(workspace, FAKE_ROLE_IN_STATE="1")

    assert result.returncode == 0, result.stderr
    unbind = next(i for i, call in enumerate(calls) if "bundle deployment unbind app_sp" in call)
    deploy_at = next(i for i, call in enumerate(calls) if call.startswith("bundle deploy "))
    assert unbind < deploy_at
    assert "OVERLAY_AT_DEPLOY" not in calls
    assert not (workspace / "app" / _OVERLAY).exists()


@pytest.mark.parametrize("deploy", _RUNNERS)
@pytest.mark.parametrize("failure", [{"FAKE_UNBIND_RC": "1", "FAKE_ROLE_IN_STATE": "1"}, {"FAKE_SUMMARY_RC": "1"}])
def test_a_failed_check_or_unbind_stops_before_deploying_and_removes_the_overlay(
    workspace: Path, deploy: _DeployRunner, failure: dict[str, str]
) -> None:
    result, calls = deploy(workspace, **failure)

    assert result.returncode != 0
    assert not _ran(calls, "bundle deploy ")
    assert not (workspace / "app" / _OVERLAY).exists()
