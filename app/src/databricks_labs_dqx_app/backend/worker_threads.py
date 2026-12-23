"""Run blocking calls on a worker thread without abandoning the thread on cancellation."""

import asyncio
from collections.abc import Callable
from typing import ParamSpec, TypeVar

_P = ParamSpec("_P")
_T = TypeVar("_T")


async def run_in_worker(func: Callable[_P, _T], /, *args: _P.args, **kwargs: _P.kwargs) -> _T:
    """Run *func* on a worker thread like *asyncio.to_thread*, but drain the thread when cancelled.

    *asyncio.to_thread* stops awaiting as soon as the caller is cancelled while the thread keeps
    running, so a shutdown can close shared resources (for example the Lakebase pool) under it.
    This waits for the thread to return before re-raising the cancellation, so a cancelled caller
    only finishes once its blocking work has.

    Args:
        func: Blocking callable to run.
        *args: Positional arguments for *func*.
        **kwargs: Keyword arguments for *func*.

    Returns:
        The value returned by *func*.

    Raises:
        asyncio.CancelledError: If the caller was cancelled, after *func* has returned.
    """
    worker = asyncio.ensure_future(asyncio.to_thread(func, *args, **kwargs))
    cancelled = False
    while not worker.done():
        try:
            await asyncio.wait({worker})
        except asyncio.CancelledError:
            cancelled = True
    if cancelled:
        if not worker.cancelled():
            worker.exception()  # Retrieve it so asyncio doesn't log it as never retrieved.
        raise asyncio.CancelledError
    return worker.result()
