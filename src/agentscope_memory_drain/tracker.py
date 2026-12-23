# -*- coding: utf-8 -*-
"""Anchored background task tracker with non-cancelling snapshot drain."""
from __future__ import annotations

import asyncio
import math
from typing import Coroutine


def validate_timeout(timeout: float | None) -> float | None:
    """Validate a ``timeout`` argument for :meth:`drain`.

    Args:
        timeout (`float | None`):
            Maximum seconds to wait, ``0`` for an immediate non-blocking
            poll, or ``None`` to wait indefinitely.

    Returns:
        `float | None`:
            Normalized timeout (``float("inf")`` and integers larger than
            ``float`` range are normalized to ``None``).

    Raises:
        TypeError:
            If ``timeout`` is a ``bool`` or not a real number / ``None``.
        ValueError:
            If ``timeout`` is negative or ``NaN``.
    """
    if timeout is None:
        return None
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
        raise TypeError(
            f"timeout must be a float, int, or None, got "
            f"{type(timeout).__name__}.",
        )
    if isinstance(timeout, int):
        if timeout < 0:
            raise ValueError(
                f"timeout must be non-negative or None, got {timeout!r}.",
            )
        try:
            return float(timeout)
        except OverflowError:
            return None
    if math.isnan(timeout) or timeout < 0:
        raise ValueError(
            f"timeout must be non-negative or None, got {timeout!r}.",
        )
    if math.isinf(timeout):
        return None
    return timeout


class BackgroundWriteTracker:
    """Anchor fire-and-forget write tasks and wait for snapshots to drain.

    CPython's event loop keeps only weak references to scheduled tasks.
    Tasks scheduled via :meth:`spawn` are anchored in an internal set until
    their done callback removes them, preventing premature GC while still
    exposing a non-cancelling :meth:`drain` operation for graceful shutdown.

    Notes:
        - All methods must be called from the same running asyncio event loop.
        - Callers passing coroutines to :meth:`spawn` are responsible for
          handling or logging exceptions inside the coroutine (as
          ``Mem0Middleware._bg`` does) or via a done callback; :meth:`drain`
          awaits settlement through :func:`asyncio.wait` and does not
          retrieve or re-raise task exceptions.
    """

    def __init__(self) -> None:
        """Initialize an empty task anchor set."""
        self._tasks: set[asyncio.Task[None]] = set()

    @property
    def tasks(self) -> frozenset[asyncio.Task[None]]:
        """Return an immutable snapshot of currently anchored task objects."""
        return frozenset(self._tasks)

    @property
    def pending_writes(self) -> int:
        """Count anchored background tasks that have not finished yet.

        Uses ``not task.done()`` rather than ``len(self._tasks)`` so tasks
        whose done callback has not yet executed on the event loop are not
        counted as pending.
        """
        return sum(1 for task in self._tasks if not task.done())

    def spawn(
        self,
        coro: Coroutine[object, object, None],
        *,
        name: str | None = None,
    ) -> asyncio.Task[None]:
        """Schedule ``coro`` as an anchored background task.

        Args:
            coro (`Coroutine[object, object, None]`):
                Coroutine representing one background write operation.
            name (`str | None`, optional):
                Optional asyncio task name for debugging.

        Returns:
            `asyncio.Task[None]`:
                The scheduled and anchored task.
        """
        task: asyncio.Task[None] = asyncio.create_task(coro, name=name)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def drain(self, *, timeout: float | None = None) -> int:
        """Wait for a snapshot of unfinished background tasks without
        cancelling them.

        Only tasks that are already scheduled and not yet done when the
        ``drain`` coroutine begins executing are awaited; writes spawned
        concurrently afterwards are left for a subsequent call so continuous
        traffic cannot livelock shutdown.

        Args:
            timeout (`float | None`, optional):
                Maximum seconds to wait. ``None`` waits indefinitely,
                ``0`` polls immediately without waiting, and negative or
                ``NaN`` values raise ``ValueError``.

        Returns:
            `int`:
                Number of tasks from the snapshot that are still running
                when ``drain`` returns (``0`` means the snapshot drained
                completely).

        Notes:
            - On timeout, pending tasks are **not** cancelled and continue
              running in the background.
            - If the caller awaiting ``drain`` is cancelled,
              ``asyncio.CancelledError`` propagates to the caller while the
              underlying background write tasks keep running.
            - Calling ``drain`` from inside one of its own tracked background
              tasks raises ``RuntimeError`` to avoid self-deadlock.
        """
        effective_timeout = validate_timeout(timeout)
        snapshot = {task for task in self._tasks if not task.done()}
        if asyncio.current_task() in snapshot:
            raise RuntimeError(
                "Cannot call drain() from inside a tracked background write "
                "task.",
            )
        if not snapshot:
            return 0
        if effective_timeout == 0.0:
            return len(snapshot)

        _, pending = await asyncio.wait(snapshot, timeout=effective_timeout)
        return len(pending)
