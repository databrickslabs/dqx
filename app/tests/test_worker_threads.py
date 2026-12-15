import asyncio
import threading

import pytest

from databricks_labs_dqx_app.backend.worker_threads import run_in_worker


@pytest.mark.asyncio
async def test_run_in_worker_returns_the_function_result() -> None:
    assert await run_in_worker(lambda left, right: left + right, 2, right=3) == 5


@pytest.mark.asyncio
async def test_run_in_worker_raises_the_function_error() -> None:
    def fail() -> None:
        raise ValueError("boom")

    with pytest.raises(ValueError, match="boom"):
        await run_in_worker(fail)


@pytest.mark.asyncio
async def test_cancelled_caller_finishes_only_after_the_worker_thread_returns() -> None:
    started = threading.Event()
    release = threading.Event()
    finished = threading.Event()

    def blocking() -> None:
        started.set()
        release.wait(timeout=5)
        finished.set()

    caller = asyncio.create_task(run_in_worker(blocking))
    assert await asyncio.to_thread(started.wait, 5)
    caller.cancel()
    _done, pending = await asyncio.wait({caller}, timeout=0.2)
    assert pending == {caller}
    caller.cancel()  # a repeated cancel must not abandon the worker either
    release.set()
    await asyncio.wait({caller})

    assert caller.cancelled()
    assert finished.is_set()
