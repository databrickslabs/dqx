"""Selects the anomaly integration suites that CI runs as separate jobs.

CI runs *tests/integration_anomaly* through an action that passes pytest no arguments, so the
suite a job runs is chosen by environment variables, read once per collection:

- *DQX_ANOMALY_SUITE*: ``core`` keeps the tests marked ``anomaly_core``, ``extended`` keeps every
  other test, and unset keeps both. The two suites never overlap, and together they are the whole
  directory.
- *DQX_ANOMALY_SHARD*: ``k/n`` keeps the k-th of n shards of whatever the suite selected, by a
  stable hash of the test's node id, so the same test always lands in the same shard. Unset keeps
  every shard.

Only tests under the anomaly directory are filtered: with the variables exported, running another
directory selects exactly what it would without them.
"""

import os
import re
import zlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol, TypeVar

import pytest

SUITE_VARIABLE = "DQX_ANOMALY_SUITE"
SHARD_VARIABLE = "DQX_ANOMALY_SHARD"
CORE_MARKER = "anomaly_core"
SUITES = ("core", "extended")
_SHARD_PATTERN = re.compile(r"(\d{1,3})/(\d{1,3})")


class CollectedItem(Protocol):
    """The part of a collected pytest item that selection reads."""

    @property
    def nodeid(self) -> str: ...

    @property
    def path(self) -> Path: ...

    def get_closest_marker(self, name: str) -> object | None: ...


ItemT = TypeVar("ItemT", bound=CollectedItem)


@dataclass(frozen=True)
class SuiteSelection:
    """Which anomaly suite, and which shard of it, a run collects."""

    suite: str | None = None
    shard: int = 1
    shards: int = 1

    @classmethod
    def from_environment(cls, environment: Mapping[str, str]) -> "SuiteSelection":
        """Read the selection from *environment*, rejecting a value that would select nothing by mistake.

        Raises:
            ValueError: If the suite is not one of *SUITES*, or the shard is not ``k/n`` with 1 <= k <= n.
        """
        suite = environment.get(SUITE_VARIABLE, "").strip().lower() or None
        if suite is not None and suite not in SUITES:
            raise ValueError(f"{SUITE_VARIABLE} must be one of {', '.join(SUITES)}, or unset")
        shard_text = environment.get(SHARD_VARIABLE, "").strip()
        if not shard_text:
            return cls(suite)
        match = _SHARD_PATTERN.fullmatch(shard_text)
        if not match or not 1 <= int(match[1]) <= int(match[2]):
            raise ValueError(f"{SHARD_VARIABLE} must be k/n with 1 <= k <= n, for example 1/2")
        return cls(suite, int(match[1]), int(match[2]))

    @property
    def selects_everything(self) -> bool:
        return self.suite is None and self.shards == 1

    def keeps(self, nodeid: str, is_core: bool) -> bool:
        """Whether the test with *nodeid* belongs to this suite and shard."""
        if self.suite == "core" and not is_core:
            return False
        if self.suite == "extended" and is_core:
            return False
        return zlib.crc32(nodeid.encode()) % self.shards == self.shard - 1


def select_items(items: Sequence[ItemT], selection: SuiteSelection, root: Path) -> tuple[list[ItemT], list[ItemT]]:
    """Split *items* into those this run keeps and those it deselects.

    Tests outside *root* are always kept. The decision is per test and depends only on its node id
    and marker, so every xdist worker reaches the same collection, and the action's single-test
    re-run, which filters by name on top of this, still finds the test it is re-running.
    """
    if selection.selects_everything:
        return list(items), []
    kept: list[ItemT] = []
    deselected: list[ItemT] = []
    for item in items:
        in_scope = item.path == root or root in item.path.parents
        if not in_scope or selection.keeps(item.nodeid, item.get_closest_marker(CORE_MARKER) is not None):
            kept.append(item)
        else:
            deselected.append(item)
    return kept, deselected


def apply_suite_selection(config: pytest.Config, items: list[pytest.Item], root: Path) -> None:
    """Deselect the tests under *root* that the environment's suite and shard exclude.

    The body of the anomaly directory's *pytest_collection_modifyitems* hook. An invalid selection
    fails the run with a usage error rather than falling back to running everything.
    """
    try:
        selection = SuiteSelection.from_environment(os.environ)
    except ValueError as error:
        raise pytest.UsageError(str(error)) from None
    kept, deselected = select_items(items, selection, root)
    if deselected:
        config.hook.pytest_deselected(items=deselected)
        items[:] = kept
