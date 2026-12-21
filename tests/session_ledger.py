"""Records which collected tests a CI session actually finished, so a cut-off session fails visibly.

The acceptance action that runs the workspace suites stops a pytest session at a fixed deadline and
then reports success with whatever finished, and it never reports a test whose xdist worker crashed.
Either way tests go missing without a failure. This plugin keeps a ledger, and *check_ledger*
compares it:

- *collected.txt*: every test the session collected, after suite selection;
- *finished.txt*: one line per test that finished, with its duration in seconds;
- *complete*: written when the session ends normally.

It records only when *DQX_TEST_LEDGER_DIR* is set and *TEST_FILTER* is not: the action sets
*TEST_FILTER* when it re-runs a single failed test, and that re-run must not overwrite the ledger.
After the suite, ``python -m tests.session_ledger <dir>`` checks it.

Remove this plugin once the action fails such sessions itself (databrickslabs/sandbox#1024).
"""

import argparse
import os
import sys
from collections.abc import Sequence
from pathlib import Path

import pytest

LEDGER_VARIABLE = "DQX_TEST_LEDGER_DIR"
COLLECTED = "collected.txt"
FINISHED = "finished.txt"
COMPLETE = "complete"
SLOWEST_SHOWN = 15


class SessionLedger:
    """The pytest plugin that writes the ledger; registered only on the controller of a recorded run."""

    def __init__(self, directory: Path) -> None:
        self._directory = directory
        self._durations: dict[str, float] = {}
        directory.mkdir(parents=True, exist_ok=True)
        for name in (COLLECTED, FINISHED, COMPLETE):
            (directory / name).unlink(missing_ok=True)

    def _write_collected(self, nodeids: Sequence[str]) -> None:
        collected = self._directory / COLLECTED
        if not collected.exists():  # every xdist worker reports the same collection; keep the first
            collected.write_text("".join(f"{nodeid}\n" for nodeid in nodeids))

    @pytest.hookimpl(trylast=True)
    def pytest_collection_finish(self, session: pytest.Session) -> None:
        if session.items:  # under xdist the controller collects nothing; the workers report below
            self._write_collected([item.nodeid for item in session.items])

    @pytest.hookimpl(optionalhook=True)
    def pytest_xdist_node_collection_finished(self, node: object, ids: Sequence[str]) -> None:
        del node
        self._write_collected(ids)

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        self._durations[report.nodeid] = self._durations.get(report.nodeid, 0.0) + report.duration

    def pytest_runtest_logfinish(self, nodeid: str) -> None:
        with (self._directory / FINISHED).open("a", encoding="utf-8") as finished:
            finished.write(f"{nodeid}\t{self._durations.pop(nodeid, 0.0):.1f}\n")

    def pytest_sessionfinish(self, exitstatus: int) -> None:
        (self._directory / COMPLETE).write_text(f"{int(exitstatus)}\n")


def register_ledger(config: pytest.Config) -> None:
    """Register *SessionLedger* when this process should record; call from *pytest_configure*."""
    directory = os.environ.get(LEDGER_VARIABLE)
    if not directory or os.environ.get("TEST_FILTER") or hasattr(config, "workerinput"):
        return  # not recording, a single-test re-run, or an xdist worker (the controller records)
    if not config.pluginmanager.has_plugin("dqx-session-ledger"):
        config.pluginmanager.register(SessionLedger(Path(directory)), "dqx-session-ledger")


def check_ledger(directory: Path, warn_only: bool = False, summary: Path | None = None) -> int:
    """Compare the ledger in *directory* and report; return the process exit code.

    Fails (exit 1) when the session never completed or a collected test never finished, unless
    *warn_only*. Writes the counts, the missing tests and the slowest tests to *summary* when given
    (the GitHub step summary).
    """
    collected_file, finished_file = directory / COLLECTED, directory / FINISHED
    collected = collected_file.read_text(encoding="utf-8").splitlines() if collected_file.exists() else []
    durations: dict[str, float] = {}
    if finished_file.exists():
        for line in finished_file.read_text(encoding="utf-8").splitlines():
            nodeid, _, seconds = line.rpartition("\t")
            durations[nodeid] = float(seconds or 0.0)
    complete = (directory / COMPLETE).exists()
    missing = [nodeid for nodeid in collected if nodeid not in durations]
    problems = []
    if not collected:
        problems.append("the session recorded no collection")
    if not complete:
        problems.append("the session did not finish (stopped at a deadline or killed)")
    if missing:
        problems.append(f"{len(missing)} of {len(collected)} collected tests never finished")
    lines = [
        f"### Test session ledger: {len(durations)} of {len(collected)} collected tests finished",
        *(f"- **{problem}**" for problem in problems),
        *(f"  - `{nodeid}`" for nodeid in missing[:50]),
        "",
        "Slowest tests:",
        *(
            f"- {seconds / 60:.1f} min `{nodeid}`"
            for nodeid, seconds in sorted(durations.items(), key=lambda kv: -kv[1])[:SLOWEST_SHOWN]
        ),
    ]
    report = "\n".join(lines)
    print(report)
    if summary is not None:
        with summary.open("a", encoding="utf-8") as handle:
            handle.write(report + "\n")
    if problems and not warn_only:
        return 1
    if problems:
        print("::warning::Test session ledger: " + "; ".join(problems))
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Check that a pytest session finished every collected test.")
    parser.add_argument("directory", type=Path)
    parser.add_argument("--warn-only", action="store_true", help="report problems without failing")
    arguments = parser.parse_args(argv)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    return check_ledger(arguments.directory, arguments.warn_only, Path(summary) if summary else None)


if __name__ == "__main__":
    sys.exit(main())
