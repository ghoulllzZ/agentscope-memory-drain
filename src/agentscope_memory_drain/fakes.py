# -*- coding: utf-8 -*-
"""Deterministic fake async mem0 clients for demos and regression tests."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any


@dataclass
class StoredWrite:
    """One persisted write recorded by :class:`SlowFakeMem0Client`."""

    messages: list[dict[str, str]]
    user_id: str | None
    agent_id: str | None
    status: str = "STORED"


@dataclass
class SlowFakeMem0Client:
    """Async mem0 fake simulating latency, client closure, and cancellation.

    When ``closed`` is set (simulating closing an HTTP client or tearing down
    a short-lived process before pending writes finish), in-flight or new
    writes fail with ``RuntimeError("client closed")``.
    """

    delay: float = 0.05
    platform_pending: bool = False
    fail_on_call: set[int] = field(default_factory=set)
    started_calls: int = 0
    cancelled_calls: int = 0
    failed_calls: int = 0
    completed: list[StoredWrite] = field(default_factory=list)
    closed: bool = False
    first_started: asyncio.Event = field(default_factory=asyncio.Event)

    async def search(
        self,
        query: str,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Return stored memories matching a minimal mem0 dict shape."""
        _ = (query, kwargs)
        return {
            "results": [
                {"memory": entry.messages[-1]["content"]}
                for entry in self.completed
            ],
        }

    async def add(
        self,
        messages: list[dict[str, str]],
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Simulate an async write that may delay, fail, or be cancelled."""
        self.started_calls += 1
        call_index = self.started_calls
        self.first_started.set()

        if self.closed:
            self.failed_calls += 1
            raise RuntimeError("mem0 client is already closed")

        try:
            if self.delay > 0:
                await asyncio.sleep(self.delay)
        except asyncio.CancelledError:
            self.cancelled_calls += 1
            raise

        if self.closed:
            self.failed_calls += 1
            raise RuntimeError("mem0 client closed mid-write")

        if call_index in self.fail_on_call:
            self.failed_calls += 1
            raise RuntimeError(f"simulated write failure on call {call_index}")

        status = "PENDING" if self.platform_pending else "STORED"
        self.completed.append(
            StoredWrite(
                messages=messages,
                user_id=kwargs.get("user_id"),
                agent_id=kwargs.get("agent_id"),
                status=status,
            ),
        )
        if self.platform_pending:
            return {
                "event_id": f"evt-{call_index}",
                "status": "PENDING",
            }
        return {"results": [{"id": f"mem-{call_index}", "memory": "saved"}]}

    async def aclose(self) -> None:
        """Mark the fake backend closed, mirroring client teardown."""
        self.closed = True


class GateControlledMem0Client:
    """Fake client whose writes wait on an explicit ``asyncio.Event`` gate."""

    def __init__(self) -> None:
        """Initialize synchronization gates and call counters."""
        self.release = asyncio.Event()
        self.started_events: list[asyncio.Event] = []
        self.started_count = 0
        self.completed_count = 0
        self.cancelled_count = 0

    async def search(
        self,
        query: str,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Return empty search results."""
        _ = (query, kwargs)
        return {"results": []}

    async def add(
        self,
        messages: list[dict[str, str]],
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Block until ``self.release`` is set."""
        _ = (messages, kwargs)
        self.started_count += 1
        ev = asyncio.Event()
        ev.set()
        self.started_events.append(ev)
        try:
            await self.release.wait()
        except asyncio.CancelledError:
            self.cancelled_count += 1
            raise
        self.completed_count += 1
        return {"results": [{"id": f"m-{self.completed_count}"}]}


class UnanchoredBlockingMem0Client:
    """Fake client mirroring upstream ``TestBackgroundWriteAnchoring``.

    Awaits a bare ``asyncio.Future()`` referenced only from the suspended
    coroutine so cyclic GC will destroy the task if it is not anchored.
    """

    def __init__(self) -> None:
        """Initialize start signal and call log."""
        self.started = asyncio.Event()
        self.add_calls: list[dict[str, Any]] = []

    async def search(
        self,
        query: str,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Return empty search results."""
        _ = (query, kwargs)
        return {"results": []}

    async def add(
        self,
        messages: list[dict[str, str]],
        **kwargs: Any,
    ) -> dict[str, Any] | None:
        """Record call, signal start, then block on an unreferenced Future."""
        self.add_calls.append({"messages": messages, **kwargs})
        self.started.set()
        await asyncio.Future()
        return None
