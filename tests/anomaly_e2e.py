"""Artifact and task contracts for packaged anomaly end-to-end tests."""

import hashlib
import json
import re
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from zipfile import ZipFile

from databricks.sdk.service.jobs import NotebookTask, RunOutput, RunTask, Task, TaskDependency

from tests.anomaly_diagnostics import dependency_provenance, worker_traceback

PACKAGED_MODEL_CONFIGS = (
    ("distribution_single", "distribution", 1),
    ("distribution_ensemble", "distribution", 3),
    ("correlation_single", "correlation", 1),
)


def packaged_model_suffixes() -> list[str]:
    """All exact model names the packaged matrix can create, including ensemble members."""
    return [
        f"distributed_model_{name}" if size == 1 else f"distributed_model_{name}_ensemble_{member}"
        for name, _, size in PACKAGED_MODEL_CONFIGS
        for member in range(size)
    ]


@dataclass(frozen=True, repr=False)
class PackagedAnomalyCase:
    """Expected immutable package and the disposable job that exercises it."""

    job_id: int
    wheel_sha256: str
    revision: str
    serverless: bool
    cluster_id: str | None = None


@dataclass(frozen=True, repr=False)
class AnomalyModelCleanup:
    """Register a future model's cleanup before a remote training task starts."""

    full_name: str


def wheel_manifest(wheel: Path, repository: Path, revision: str) -> dict[str, object]:
    """Verify the wheel contains the current source and return public-safe hashes.

    CI intentionally replaces the package version while building its unique wheel,
    so that one file is included in the artifact manifest but excluded from the
    comparison with the restored checkout.
    """
    if not re.fullmatch(r"[a-f0-9]{40,64}", revision):
        raise ValueError("A full source revision is required for packaged anomaly tests")
    files = {}
    with ZipFile(wheel) as archive:
        for name in archive.namelist():
            if not name.startswith("databricks/labs/dqx/") or not name.endswith(".py"):
                continue
            if ".." in Path(name).parts:
                raise ValueError("Unsafe package member in anomaly wheel")
            files[name] = hashlib.sha256(archive.read(name)).hexdigest()
    sources = repository / "src" / "databricks" / "labs" / "dqx"
    expected = {str(path.relative_to(repository / "src")) for path in sources.rglob("*.py")}
    if not expected or set(files) != expected:
        raise ValueError("The anomaly wheel does not contain the complete current package")
    for name, digest in files.items():
        if name.endswith("/__version__.py"):
            continue
        if hashlib.sha256((repository / "src" / name).read_bytes()).hexdigest() != digest:
            raise ValueError("The anomaly wheel is stale; rebuild it from the current checkout")
    return {
        "wheel_sha256": hashlib.sha256(wheel.read_bytes()).hexdigest(),
        "revision": revision,
        "files": files,
    }


def packaged_anomaly_tasks(
    notebook_path: str, parameters: dict[str, str], *, serverless: bool, cluster_id: str | None
) -> list[Task]:
    """Train, score, then exercise a fresh client process without SHAP."""
    if not serverless and not cluster_id:
        raise ValueError("Classic packaged anomaly tests require the configured cluster")
    # The score task runs the whole scoring matrix and takes close to 45 minutes on serverless in CI, where
    # cost-optimised STANDARD mode starts each task slowly, so it gets 70; the job timeout bounds the total.
    timeout_seconds = {"train": 1800, "score": 4200, "score_without_shap": 1800}
    return [
        Task(
            task_key=phase,
            notebook_task=NotebookTask(notebook_path=notebook_path, base_parameters={**parameters, "phase": phase}),
            existing_cluster_id=None if serverless else cluster_id,
            depends_on=(
                [TaskDependency(task_key="train")]
                if phase == "score"
                else [TaskDependency(task_key="score")] if phase == "score_without_shap" else []
            ),
            max_retries=0,
            timeout_seconds=timeout_seconds[phase],
        )
        for phase in ("train", "score", "score_without_shap")
    ]


def _expected_completed_cases(phase: str) -> list[str]:
    """Return the exact completed-case manifest each packaged phase must emit."""
    if phase == "train":
        return sorted(name for name, _, _ in PACKAGED_MODEL_CONFIGS)
    if phase == "score":
        return sorted(
            f"{name}:{mode}:{contributions}"
            for name, _, _ in PACKAGED_MODEL_CONFIGS
            for mode in ("driver", "distributed")
            for contributions in ("off", "on")
        )
    if phase == "score_without_shap":
        return sorted(
            f"{name}:{mode}:{'rejected' if profile == 'distribution' and contributions == 'on' else contributions}"
            for name, profile, _ in PACKAGED_MODEL_CONFIGS
            for mode in ("driver", "distributed")
            for contributions in ("off", "on")
        )
    raise ValueError("Packaged anomaly task has an unknown phase")


def safe_packaged_result(result: str, case: PackagedAnomalyCase, phase: str) -> dict[str, object]:
    """Validate remote evidence and return only allowlisted package provenance."""
    try:
        parsed: object = json.loads(result)
    except (ValueError, TypeError):
        raise ValueError("Packaged anomaly task did not return a valid manifest") from None
    if not isinstance(parsed, dict):
        raise ValueError("Packaged anomaly task did not return a manifest object")
    if (
        parsed.get("wheel_sha256") != case.wheel_sha256
        or parsed.get("revision") != case.revision
        or parsed.get("phase") != phase
        or parsed.get("status") != "passed"
    ):
        raise ValueError("Packaged anomaly task provenance does not match the submitted artifact")
    expected_cases = _expected_completed_cases(phase)
    if parsed.get("completed_cases") != expected_cases:
        raise ValueError("Packaged anomaly task did not complete the scoring matrix")
    clients = parsed.get("environments")
    if not isinstance(clients, list) or len(clients) < 2:
        raise ValueError("Packaged anomaly task did not verify both driver and worker environments")
    environments = [_safe_environment(client, case) for client in clients]
    if {environment["source"] for environment in environments} != {"installed", "worker"}:
        raise ValueError("Packaged anomaly task did not verify both driver and worker environments")
    spark = parsed.get("spark")
    return {
        "phase": phase,
        "wheel_sha256": case.wheel_sha256,
        "revision": case.revision,
        "requested_compute": "serverless" if case.serverless else "classic",
        "completed_cases": expected_cases,
        "spark": (
            spark if isinstance(spark, str) and re.fullmatch(r"[0-9][A-Za-z0-9.+_-]{0,60}", spark) else "unavailable"
        ),
        "environments": environments,
    }


def _safe_environment(client: object, case: PackagedAnomalyCase) -> dict[str, object]:
    if not isinstance(client, dict):
        raise ValueError("Invalid packaged anomaly environment manifest")
    versions = client.get("packages")
    if not isinstance(versions, dict):
        raise ValueError("Missing packaged anomaly dependency versions")
    safe_versions = {
        name: value for name, value in versions.items() if isinstance(name, str) and isinstance(value, str)
    }
    python = client.get("python")
    source = client.get("source")
    if source not in {"installed", "worker"} or client.get("sources_verified") is not True:
        raise ValueError("Packaged anomaly task did not verify its installed source bytes")
    return dependency_provenance(
        safe_versions,
        python if isinstance(python, str) else "unavailable",
        wheel_sha256=case.wheel_sha256,
        revision=case.revision,
        source=str(source),
    )


def packaged_task_timings(tasks: list[RunTask]) -> list[dict[str, object]]:
    """Return each task attempt's key, result and durations in seconds, and nothing from its messages.

    A serverless task that fails can be retried by the platform, which shows up here as a second attempt of the
    same key, so this separates a slow task from a retried one.
    """

    def seconds(milliseconds: int | None) -> float | None:
        return round(milliseconds / 1000, 1) if milliseconds is not None else None

    return [
        {
            "task": task.task_key if task.task_key in {"train", "score", "score_without_shap"} else "unknown",
            "attempt": task.attempt_number,
            "result": task.state.result_state.value if task.state and task.state.result_state else None,
            "queue_s": seconds(task.queue_duration),
            "setup_s": seconds(task.setup_duration),
            "execution_s": seconds(task.execution_duration),
            "run_s": seconds(task.run_duration),
        }
        for task in tasks
    ]


def safe_packaged_task_failure(task: RunTask, output: RunOutput | None) -> dict[str, object]:
    """Retain task states and all available error channels without copying their payloads."""
    state = task.state
    details = task.status.termination_details if task.status else None
    messages = {
        "state_message": state.state_message if state else None,
        "termination_message": details.message if details else None,
        "error": output.error if output else None,
        "error_trace": output.error_trace if output else None,
    }
    return {
        "phase": task.task_key if task.task_key in {"train", "score", "score_without_shap"} else "unknown",
        "life_cycle_state": state.life_cycle_state.value if state and state.life_cycle_state else None,
        "result_state": state.result_state.value if state and state.result_state else None,
        "termination_code": details.code.value if details and details.code else None,
        "output_available": output is not None,
        "message_channels": [name for name, message in messages.items() if message],
        "message_sha256": {
            name: hashlib.sha256(message.encode()).hexdigest() for name, message in messages.items() if message
        },
        "diagnostics": worker_traceback("\n".join(message for message in messages.values() if message)),
        "error_classes": spark_error_classes(message for message in messages.values() if message),
    }


# A Spark error class is an uppercase identifier in brackets, e.g. [ISOLATION_STARTUP_FAILURE.GENERIC]. It names
# the failure without carrying any of the message, so it is safe to log where the message itself is not.
_SPARK_ERROR_CLASS = re.compile(r"\[([A-Z][A-Z0-9_]{2,80}(?:\.[A-Z][A-Z0-9_]{0,80}){0,3})\]")
_SCANNED_MESSAGE_CHARS = 20_000


def spark_error_classes(messages: Iterable[str]) -> list[str]:
    """Return the distinct Spark error classes named in *messages*, at most ten."""
    found = {match for message in messages for match in _SPARK_ERROR_CLASS.findall(message[:_SCANNED_MESSAGE_CHARS])}
    return sorted(found)[:10]
