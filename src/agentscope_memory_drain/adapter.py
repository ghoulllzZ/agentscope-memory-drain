# -*- coding: utf-8 -*-
"""Reference Mem0Middleware mirror and non-monkeypatching stopgap helper.

This module intentionally does **not** fork or monkeypatch AgentScope.
It serves two purposes:

1. ``ReferenceMem0Middleware`` mirrors the core write-back dispatch and
   anchoring semantics of upstream
   ``agentscope.middleware._longterm_memory._mem0._middleware.Mem0Middleware``
   so demos and tests run with zero external dependencies.
2. ``drain_mem0_middleware`` / ``pending_mem0_writes`` act as a read-only
   stopgap for callers on current AgentScope releases; once upstream adds
   ``Mem0Middleware.drain()``, ``drain_mem0_middleware`` delegates directly
   to the official method.
"""
from __future__ import annotations

import asyncio
from collections.abc import Iterable
import logging
from typing import Any, Protocol, runtime_checkable

from .tracker import BackgroundWriteTracker, validate_timeout

logger = logging.getLogger(__name__)


@runtime_checkable
class AsyncMem0ClientProtocol(Protocol):
    """Minimal async mem0 client surface used by Mem0Middleware."""

    async def search(
        self,
        query: str,
        **kwargs: Any,
    ) -> dict[str, Any] | list[dict[str, Any]]:
        """Search memories."""

    async def add(
        self,
        messages: list[dict[str, str]],
        **kwargs: Any,
    ) -> dict[str, Any] | None:
        """Persist messages to mem0."""


class ReferenceMem0Middleware:
    """Zero-dependency reference mirror of AgentScope's Mem0Middleware write
    path with explicit ``pending_writes`` and ``drain(timeout=...)``.

    Matches upstream ``Mem0Middleware._dispatch_write`` semantics:

    - ``await_write=True`` awaits ``client.add(...)`` inline and logs any
      ``Exception`` without propagating.
    - ``await_write=False`` schedules an anchored background task that logs
      any ``Exception`` without propagating.
    - ``drain(timeout=...)`` waits for a snapshot of outstanding local write
      tasks without cancelling them. Completion confirms the local
      ``client.add(...)`` coroutine finished; it does **not** guarantee
      that write succeeded without error or that hosted Mem0 Platform has
      finished asynchronous remote extraction/indexing.
    """

    def __init__(
        self,
        *,
        user_id: str,
        client: AsyncMem0ClientProtocol,
        agent_id: str | None = None,
        await_write: bool = True,
    ) -> None:
        """Initialize the reference middleware.

        Args:
            user_id (`str`):
                Non-empty mem0 ``user_id`` namespace.
            client (`AsyncMem0ClientProtocol`):
                Async mem0-compatible client implementing ``search`` and
                ``add``.
            agent_id (`str | None`, optional):
                Optional mem0 ``agent_id`` namespace.
            await_write (`bool`, optional):
                When ``True`` (default), writes are awaited inline. When
                ``False``, writes run as anchored background tasks.
        """
        if not isinstance(user_id, str) or not user_id.strip():
            raise ValueError(
                "ReferenceMem0Middleware requires a non-empty `user_id`.",
            )
        self._user_id = user_id
        self._agent_id = agent_id
        self._client = client
        self._await_write = await_write
        self._tracker = BackgroundWriteTracker()

    @property
    def _background_writes(self) -> frozenset[asyncio.Task[None]]:
        """Expose anchored task snapshot for parity diagnostics."""
        return self._tracker.tasks

    @property
    def pending_writes(self) -> int:
        """Return the number of unfinished background write tasks."""
        return self._tracker.pending_writes

    async def drain(self, *, timeout: float | None = None) -> int:
        """Wait for outstanding background write tasks without cancelling them.

        Args:
            timeout (`float | None`, optional):
                Maximum seconds to wait. ``None`` waits indefinitely,
                ``0`` polls immediately without blocking.

        Returns:
            `int`:
                Number of tasks from the snapshot still running when
                ``drain`` returns (``0`` if all finished).
        """
        return await self._tracker.drain(timeout=timeout)

    async def record_turn(
        self,
        user_text: str,
        assistant_text: str,
    ) -> None:
        """Simulate the post-reply write-back triggered in ``on_reply``."""
        if not user_text or not assistant_text:
            return
        await self._dispatch_write(
            [
                {"role": "user", "content": user_text},
                {"role": "assistant", "content": assistant_text},
            ],
            user_id=self._user_id,
            agent_id=self._agent_id,
        )

    async def _async_add(
        self,
        messages: list[dict[str, str]],
        *,
        user_id: str,
        agent_id: str | None,
    ) -> dict[str, Any] | None:
        kwargs: dict[str, Any] = {"user_id": user_id}
        if agent_id:
            kwargs["agent_id"] = agent_id
        return await self._client.add(messages, **kwargs)

    async def _dispatch_write(
        self,
        messages: list[dict[str, str]],
        *,
        user_id: str,
        agent_id: str | None,
    ) -> None:
        """Mirror core upstream ``Mem0Middleware`` write-dispatch semantics."""
        if self._await_write:
            try:
                await self._async_add(
                    messages,
                    user_id=user_id,
                    agent_id=agent_id,
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "mem0 add failed for user_id=%s: %s",
                    user_id,
                    exc,
                )
            return

        async def _bg() -> None:
            try:
                await self._async_add(
                    messages,
                    user_id=user_id,
                    agent_id=agent_id,
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "mem0 background add failed for user_id=%s: %s",
                    user_id,
                    exc,
                )

        self._tracker.spawn(_bg(), name=f"mem0-bg-write:{user_id}")


_MISSING = object()


def _snapshot_background_writes(
    middleware: Any,
    *,
    primary_attr: str,
) -> set[asyncio.Task[Any]]:
    """Read and validate unfinished tasks from ``_background_writes``.

    Raises:
        TypeError:
            If ``_background_writes`` is missing, not an iterable of
            ``asyncio.Task`` instances, or is a ``str``/``bytes`` object.
    """
    raw_tasks: Any = getattr(middleware, "_background_writes", _MISSING)
    if raw_tasks is _MISSING:
        raise TypeError(
            f"{type(middleware).__name__} does not expose `{primary_attr}` "
            "or `_background_writes`; incompatible middleware version.",
        )
    if isinstance(raw_tasks, (str, bytes)) or not isinstance(
        raw_tasks,
        Iterable,
    ):
        raise TypeError(
            "middleware._background_writes must be an iterable of "
            f"asyncio.Task objects, got {type(raw_tasks).__name__}.",
        )
    snapshot: set[asyncio.Task[Any]] = set()
    for item in tuple(raw_tasks):
        if not isinstance(item, asyncio.Task):
            raise TypeError(
                "middleware._background_writes entries must be asyncio.Task "
                f"instances, got {type(item).__name__}.",
            )
        if not item.done():
            snapshot.add(item)
    return snapshot


def pending_mem0_writes(middleware: Any) -> int:
    """Count unfinished background writes on any Mem0Middleware-like object.

    Prefers the public ``pending_writes`` property when available; falls back
    to reading ``_background_writes`` without mutating the middleware.

    Raises:
        TypeError:
            If ``middleware`` exposes neither an ``int`` ``pending_writes``
            attribute nor a valid ``_background_writes`` task collection.
    """
    public_count: Any = getattr(middleware, "pending_writes", _MISSING)
    if public_count is not _MISSING:
        if isinstance(public_count, int) and not isinstance(
            public_count,
            bool,
        ):
            return public_count
        raise TypeError(
            "middleware.pending_writes must be an int, got "
            f"{type(public_count).__name__}.",
        )

    return len(
        _snapshot_background_writes(
            middleware,
            primary_attr="pending_writes",
        ),
    )


async def drain_mem0_middleware(
    middleware: Any,
    *,
    timeout: float | None = None,
) -> int:
    """Gracefully drain background writes on an AgentScope ``Mem0Middleware``.

    This is a read-only, non-monkeypatching stopgap helper:

    - If ``middleware`` already provides a public ``drain(timeout=...)``
      method (e.g., once upstream AgentScope ships it), this function
      delegates directly to ``middleware.drain(timeout=timeout)``.
    - Otherwise, it snapshots unfinished tasks from
      ``middleware._background_writes`` and awaits them via
      :func:`asyncio.wait` without cancelling timed-out tasks.

    Args:
        middleware (`Any`):
            An AgentScope ``Mem0Middleware`` or compatible object.
        timeout (`float | None`, optional):
            Maximum seconds to wait. ``None`` waits indefinitely, ``0`` polls
            immediately, negative / ``NaN`` raises ``ValueError``.

    Returns:
        `int`:
            Number of snapshot tasks still pending when returning.

    Raises:
        TypeError:
            If ``middleware`` exposes neither ``drain`` nor a valid
            ``_background_writes`` task collection, or if native ``drain``
            does not return an ``int``.
        RuntimeError:
            If called from inside one of the tracked background write tasks.
    """
    effective_timeout = validate_timeout(timeout)

    native_drain: Any = getattr(middleware, "drain", _MISSING)
    if native_drain is not _MISSING:
        if not callable(native_drain):
            raise TypeError(
                "middleware.drain must be callable, got "
                f"{type(native_drain).__name__}.",
            )
        result: Any = await native_drain(timeout=effective_timeout)
        if not isinstance(result, int) or isinstance(result, bool):
            raise TypeError(
                "middleware.drain() must return an int, got "
                f"{type(result).__name__}.",
            )
        return result

    snapshot = _snapshot_background_writes(
        middleware,
        primary_attr="drain()",
    )
    if asyncio.current_task() in snapshot:
        raise RuntimeError(
            "Cannot call drain_mem0_middleware() from inside a tracked "
            "background write task.",
        )
    if not snapshot:
        return 0
    if effective_timeout == 0.0:
        return len(snapshot)

    _, pending = await asyncio.wait(snapshot, timeout=effective_timeout)
    return len(pending)
