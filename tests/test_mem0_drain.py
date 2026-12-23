# -*- coding: utf-8 -*-
"""Integration and regression tests for Mem0Middleware background drain."""
from __future__ import annotations

import asyncio
import gc
from typing import Any
from unittest import IsolatedAsyncioTestCase

from agentscope_memory_drain.adapter import (
    ReferenceMem0Middleware,
    drain_mem0_middleware,
    pending_mem0_writes,
)
from agentscope_memory_drain.fakes import (
    GateControlledMem0Client,
    SlowFakeMem0Client,
    UnanchoredBlockingMem0Client,
)
from examples.demo import run_demo, verify_demo_results


class TestReferenceMem0MiddlewareDrain(IsolatedAsyncioTestCase):
    """End-to-end tests mirroring AgentScope's Mem0Middleware write path."""

    async def test_ephemeral_agent_teardown_preserves_all_writes(
        self,
    ) -> None:
        """Draining before closing the mem0 client saves every turn."""
        client = SlowFakeMem0Client(delay=0.04)
        mw = ReferenceMem0Middleware(
            user_id="alice",
            agent_id="housing-temp",
            client=client,
            await_write=False,
        )

        for idx in range(3):
            await mw.record_turn(f"constraint-{idx}", f"noted-{idx}")

        self.assertEqual(mw.pending_writes, 3)
        remaining = await mw.drain(timeout=1.0)
        await client.aclose()

        self.assertEqual(remaining, 0)
        self.assertEqual(len(client.completed), 3)
        self.assertEqual(client.failed_calls, 0)
        self.assertEqual(client.cancelled_calls, 0)

    async def test_closing_client_without_drain_loses_pending_writes(
        self,
    ) -> None:
        """Baseline reproduction: closing client immediately loses writes."""
        client = SlowFakeMem0Client(delay=0.05)
        mw = ReferenceMem0Middleware(
            user_id="alice",
            client=client,
            await_write=False,
        )

        await mw.record_turn("final preference", "saved")
        await client.first_started.wait()
        # Close backend without draining first.
        await client.aclose()
        # Wait so the background task settles and logs its warning cleanly.
        with self.assertLogs(
            "agentscope_memory_drain.adapter",
            level="WARNING",
        ):
            self.assertEqual(await mw.drain(timeout=1.0), 0)

        self.assertEqual(len(client.completed), 0)
        self.assertEqual(client.failed_calls, 1)

    async def test_failed_background_write_does_not_raise_in_drain(
        self,
    ) -> None:
        """drain() preserves await_write=False error-logging semantics."""
        client = SlowFakeMem0Client(delay=0.01, fail_on_call={2})
        mw = ReferenceMem0Middleware(
            user_id="alice",
            client=client,
            await_write=False,
        )

        with self.assertLogs(
            "agentscope_memory_drain.adapter",
            level="WARNING",
        ):
            await mw.record_turn("u1", "a1")
            await mw.record_turn("u2", "a2")
            await mw.record_turn("u3", "a3")
            remaining = await mw.drain(timeout=1.0)

        self.assertEqual(remaining, 0)
        self.assertEqual(len(client.completed), 2)
        self.assertEqual(client.failed_calls, 1)

    async def test_mem0_platform_pending_receipt_drains_local_rpc_only(
        self,
    ) -> None:
        """drain() finishes once Platform returns PENDING; it does not poll."""
        client = SlowFakeMem0Client(delay=0.02, platform_pending=True)
        mw = ReferenceMem0Middleware(
            user_id="alice",
            client=client,
            await_write=False,
        )

        await mw.record_turn("likes tea", "remembered")
        self.assertEqual(await mw.drain(timeout=1.0), 0)
        self.assertEqual(len(client.completed), 1)
        self.assertEqual(client.completed[0].status, "PENDING")

    async def test_background_write_remains_gc_anchored(self) -> None:
        """Mirrors PR #4257: cyclic GC cannot collect anchored tasks."""
        loop = asyncio.get_running_loop()
        errors: list[dict[str, Any]] = []
        previous = loop.get_exception_handler()
        loop.set_exception_handler(lambda _loop, ctx: errors.append(ctx))
        self.addCleanup(loop.set_exception_handler, previous)

        client = UnanchoredBlockingMem0Client()
        mw = ReferenceMem0Middleware(
            user_id="alice",
            client=client,
            await_write=False,
        )

        async def _cancel_blocked() -> None:
            tasks = list(mw._background_writes)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

        self.addAsyncCleanup(_cancel_blocked)

        await mw.record_turn("hi", "hello")
        await client.started.wait()

        for _ in range(3):
            gc.collect()
        await asyncio.sleep(0)

        self.assertEqual(errors, [])
        self.assertEqual(mw.pending_writes, 1)
        self.assertEqual(await mw.drain(timeout=0), 1)
        self.assertEqual(len(client.add_calls), 1)

    async def test_await_write_true_persists_inline_and_logs_failures(
        self,
    ) -> None:
        """Inline mode awaits writes immediately and logs failures safely."""
        client = SlowFakeMem0Client(delay=0.01, fail_on_call={2})
        mw = ReferenceMem0Middleware(
            user_id="alice",
            client=client,
            await_write=True,
        )

        await mw.record_turn("u1", "a1")
        with self.assertLogs(
            "agentscope_memory_drain.adapter",
            level="WARNING",
        ):
            await mw.record_turn("u2", "a2")

        self.assertEqual(mw.pending_writes, 0)
        self.assertEqual(await mw.drain(timeout=1.0), 0)
        self.assertEqual(len(client.completed), 1)
        self.assertEqual(client.failed_calls, 1)

    async def test_empty_agent_id_omitted_like_upstream(self) -> None:
        """Empty agent_id is omitted from client.add kwargs (if agent_id:)."""
        seen_kwargs: list[dict[str, Any]] = []

        class RecordingClient:
            async def search(
                self,
                query: str,
                **kwargs: Any,
            ) -> dict[str, Any]:
                _ = (query, kwargs)
                return {"results": []}

            async def add(
                self,
                messages: list[dict[str, str]],
                **kwargs: Any,
            ) -> dict[str, Any]:
                _ = messages
                seen_kwargs.append(kwargs)
                return {"results": []}

        mw = ReferenceMem0Middleware(
            user_id="alice",
            agent_id="",
            client=RecordingClient(),
            await_write=True,
        )
        await mw.record_turn("hi", "hello")
        self.assertEqual(seen_kwargs, [{"user_id": "alice"}])

    def test_demo_comparison_invariants(self) -> None:
        """Symmetric before/after demo reproduces loss without drain."""
        before_client, after_client, remaining = run_demo()
        verify_demo_results(before_client, after_client, remaining)


class TestStopgapDrainHelper(IsolatedAsyncioTestCase):
    """Tests for non-monkeypatching drain_mem0_middleware() helper."""

    async def test_delegates_to_native_drain_when_present(self) -> None:
        """Once upstream ships Mem0Middleware.drain(), helper delegates."""
        called_with: list[float | None] = []

        class UpstreamWithDrain:
            pending_writes = 0

            async def drain(self, *, timeout: float | None = None) -> int:
                called_with.append(timeout)
                return 0

        mw = UpstreamWithDrain()
        self.assertEqual(pending_mem0_writes(mw), 0)
        self.assertEqual(await drain_mem0_middleware(mw, timeout=1.5), 0)
        self.assertEqual(called_with, [1.5])

    async def test_drains_legacy_middleware_via_background_writes(
        self,
    ) -> None:
        """Works read-only against current upstream Mem0Middleware layout."""
        client = GateControlledMem0Client()

        class LegacyMem0Middleware:
            """Mimics current upstream Mem0Middleware without drain()."""

            def __init__(self) -> None:
                self._background_writes: set[asyncio.Task[None]] = set()

            def schedule(self) -> None:
                async def _bg() -> None:
                    await client.add(
                        [{"role": "user", "content": "hi"}],
                        user_id="alice",
                    )

                task = asyncio.create_task(_bg())
                self._background_writes.add(task)
                task.add_done_callback(self._background_writes.discard)

        mw = LegacyMem0Middleware()
        mw.schedule()
        await asyncio.sleep(0)

        self.assertEqual(pending_mem0_writes(mw), 1)
        self.assertEqual(await drain_mem0_middleware(mw, timeout=0.02), 1)
        self.assertEqual(client.cancelled_count, 0)

        client.release.set()
        self.assertEqual(await drain_mem0_middleware(mw, timeout=1.0), 0)
        self.assertEqual(client.completed_count, 1)
        self.assertEqual(pending_mem0_writes(mw), 0)

    async def test_incompatible_middleware_raises_type_error(self) -> None:
        """Unsupported objects raise TypeError rather than returning 0."""

        class UnsupportedMiddleware:
            """Has neither drain() nor _background_writes."""

        mw = UnsupportedMiddleware()
        with self.assertRaises(TypeError):
            pending_mem0_writes(mw)
        with self.assertRaises(TypeError):
            await drain_mem0_middleware(mw, timeout=1.0)

    async def test_native_drain_non_int_return_raises_type_error(
        self,
    ) -> None:
        """Native drain() returning non-int or bool fails loudly."""

        class BadReturnMiddleware:
            async def drain(self, *, timeout: float | None = None) -> bool:
                _ = timeout
                return True

        with self.assertRaises(TypeError):
            await drain_mem0_middleware(BadReturnMiddleware(), timeout=1.0)

    async def test_corrupt_background_writes_raises_type_error(self) -> None:
        """Non-iterable or non-Task _background_writes fails with TypeError."""

        class NonIterableMiddleware:
            _background_writes = 123

        class StringMiddleware:
            _background_writes = "not-a-task-set"

        class BadEntryMiddleware:
            _background_writes = [None]

        for bad_mw in (
            NonIterableMiddleware(),
            StringMiddleware(),
            BadEntryMiddleware(),
        ):
            with self.subTest(middleware=type(bad_mw).__name__):
                with self.assertRaises(TypeError):
                    pending_mem0_writes(bad_mw)
                with self.assertRaises(TypeError):
                    await drain_mem0_middleware(bad_mw, timeout=0.1)

    async def test_stopgap_reentrant_drain_raises_runtime_error(self) -> None:
        """Stopgap helper refuses to self-deadlock inside a tracked task."""
        raised: list[Exception] = []

        class LegacySelfDrainMiddleware:
            def __init__(self) -> None:
                self._background_writes: set[asyncio.Task[None]] = set()

            def schedule(self) -> asyncio.Task[None]:
                async def _bg() -> None:
                    try:
                        await drain_mem0_middleware(self, timeout=0.05)
                    except RuntimeError as exc:
                        raised.append(exc)

                task = asyncio.create_task(_bg())
                self._background_writes.add(task)
                task.add_done_callback(self._background_writes.discard)
                return task

        mw = LegacySelfDrainMiddleware()
        await mw.schedule()
        self.assertEqual(len(raised), 1)
        self.assertEqual(pending_mem0_writes(mw), 0)
