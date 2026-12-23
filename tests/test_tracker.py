# -*- coding: utf-8 -*-
"""Unit tests for BackgroundWriteTracker and drain() async edge cases."""
from __future__ import annotations

import asyncio
import math
from unittest import IsolatedAsyncioTestCase

from agentscope_memory_drain.tracker import (
    BackgroundWriteTracker,
    validate_timeout,
)


class TestTimeoutValidation(IsolatedAsyncioTestCase):
    """Tests for timeout argument normalization and error checking."""

    def test_valid_timeouts(self) -> None:
        """None, zero, positive numbers, +inf, and huge ints normalize."""
        self.assertIsNone(validate_timeout(None))
        self.assertIsNone(validate_timeout(float("inf")))
        self.assertIsNone(validate_timeout(10**400))
        self.assertEqual(validate_timeout(0), 0.0)
        self.assertEqual(validate_timeout(2.5), 2.5)

    def test_invalid_timeouts_raise(self) -> None:
        """Negative, huge negative int, NaN, -inf, and bad types raise."""
        for bad_value in (-0.01, -1, -(10**400), float("nan"), float("-inf")):
            with self.subTest(timeout=bad_value):
                with self.assertRaises(ValueError):
                    validate_timeout(bad_value)
        for bad_type in (True, False, "1.0"):
            with self.subTest(timeout=bad_type):
                with self.assertRaises(TypeError):
                    validate_timeout(bad_type)  # type: ignore[arg-type]


class TestBackgroundWriteTracker(IsolatedAsyncioTestCase):
    """Tests for snapshot drain, non-cancellation, and concurrency."""

    async def test_drain_on_empty_tracker_returns_zero(self) -> None:
        """Draining with no tasks returns 0 immediately."""
        tracker = BackgroundWriteTracker()
        self.assertEqual(tracker.pending_writes, 0)
        self.assertEqual(await tracker.drain(), 0)
        self.assertEqual(await tracker.drain(timeout=0), 0)
        self.assertEqual(await tracker.drain(timeout=1.0), 0)

    async def test_drain_waits_for_all_pending_tasks(self) -> None:
        """drain() resolves to 0 once all snapshotted writes finish."""
        tracker = BackgroundWriteTracker()
        completed: list[int] = []

        async def _write(idx: int, delay: float) -> None:
            await asyncio.sleep(delay)
            completed.append(idx)

        tracker.spawn(_write(1, 0.02))
        tracker.spawn(_write(2, 0.04))
        self.assertEqual(tracker.pending_writes, 2)

        remaining = await tracker.drain(timeout=1.0)
        self.assertEqual(remaining, 0)
        self.assertEqual(sorted(completed), [1, 2])
        self.assertEqual(tracker.pending_writes, 0)

    async def test_drain_timeout_does_not_cancel_pending_tasks(self) -> None:
        """Timed-out tasks keep running and complete once unblocked."""
        tracker = BackgroundWriteTracker()
        gate = asyncio.Event()
        cancelled = False
        finished = False

        async def _slow() -> None:
            nonlocal cancelled, finished
            try:
                await gate.wait()
                finished = True
            except asyncio.CancelledError:
                cancelled = True
                raise

        tracker.spawn(_slow())
        await asyncio.sleep(0)

        remaining = await tracker.drain(timeout=0.02)
        self.assertEqual(remaining, 1)
        self.assertFalse(cancelled)
        self.assertFalse(finished)
        self.assertEqual(tracker.pending_writes, 1)

        gate.set()
        self.assertEqual(await tracker.drain(timeout=1.0), 0)
        self.assertTrue(finished)
        self.assertFalse(cancelled)

    async def test_zero_timeout_polls_without_blocking_or_cancelling(
        self,
    ) -> None:
        """timeout=0 returns current unfinished count immediately."""
        tracker = BackgroundWriteTracker()
        gate = asyncio.Event()

        async def _blocked() -> None:
            await gate.wait()

        tracker.spawn(_blocked())
        await asyncio.sleep(0)

        self.assertEqual(await tracker.drain(timeout=0), 1)
        self.assertEqual(tracker.pending_writes, 1)

        gate.set()
        self.assertEqual(await tracker.drain(timeout=1.0), 0)

    async def test_negative_or_nan_timeout_raises_even_when_empty(
        self,
    ) -> None:
        """Validation runs before the empty-set fast path."""
        tracker = BackgroundWriteTracker()
        with self.assertRaises(ValueError):
            await tracker.drain(timeout=-1.0)
        with self.assertRaises(ValueError):
            await tracker.drain(timeout=math.nan)

    async def test_snapshot_semantics_ignore_writes_spawned_mid_drain(
        self,
    ) -> None:
        """Writes spawned after drain() starts do not livelock that call."""
        tracker = BackgroundWriteTracker()
        first_gate = asyncio.Event()
        second_gate = asyncio.Event()

        async def _wait_on(ev: asyncio.Event) -> None:
            await ev.wait()

        tracker.spawn(_wait_on(first_gate))
        await asyncio.sleep(0)

        drain_task = asyncio.create_task(tracker.drain(timeout=1.0))
        await asyncio.sleep(0)

        # Spawn a second task while drain() is waiting on the first snapshot.
        tracker.spawn(_wait_on(second_gate))
        await asyncio.sleep(0)
        self.assertEqual(tracker.pending_writes, 2)

        # Release only the first task; the in-flight drain() must return 0.
        first_gate.set()
        self.assertEqual(await drain_task, 0)
        self.assertEqual(tracker.pending_writes, 1)

        # A subsequent drain() observes and waits for the second task.
        second_gate.set()
        self.assertEqual(await tracker.drain(timeout=1.0), 0)

    async def test_concurrent_drain_callers_both_succeed(self) -> None:
        """Multiple callers may await drain() concurrently."""
        tracker = BackgroundWriteTracker()
        gate = asyncio.Event()

        async def _wait() -> None:
            await gate.wait()

        tracker.spawn(_wait())
        await asyncio.sleep(0)

        d1 = asyncio.create_task(tracker.drain(timeout=1.0))
        d2 = asyncio.create_task(tracker.drain(timeout=1.0))
        await asyncio.sleep(0)

        gate.set()
        r1, r2 = await asyncio.gather(d1, d2)
        self.assertEqual((r1, r2), (0, 0))

    async def test_caller_cancellation_does_not_cancel_background_tasks(
        self,
    ) -> None:
        """Cancelling a drain() waiter leaves background tasks alive."""
        tracker = BackgroundWriteTracker()
        gate = asyncio.Event()
        bg_cancelled = False
        bg_finished = False

        async def _bg() -> None:
            nonlocal bg_cancelled, bg_finished
            try:
                await gate.wait()
                bg_finished = True
            except asyncio.CancelledError:
                bg_cancelled = True
                raise

        tracker.spawn(_bg())
        await asyncio.sleep(0)

        waiter = asyncio.create_task(tracker.drain())
        await asyncio.sleep(0)
        waiter.cancel()

        with self.assertRaises(asyncio.CancelledError):
            await waiter

        self.assertFalse(bg_cancelled)
        self.assertEqual(tracker.pending_writes, 1)

        gate.set()
        self.assertEqual(await tracker.drain(timeout=1.0), 0)
        self.assertTrue(bg_finished)
        self.assertFalse(bg_cancelled)

    async def test_pending_writes_excludes_done_tasks_before_callback(
        self,
    ) -> None:
        """pending_writes excludes done tasks still present in _tasks."""
        tracker = BackgroundWriteTracker()

        async def _instant() -> None:
            return None

        finished_task: asyncio.Task[None] = asyncio.create_task(_instant())
        await finished_task
        self.assertTrue(finished_task.done())

        # Simulate the window after task completion and before discard runs.
        tracker._tasks.add(finished_task)  # pylint: disable=protected-access
        self.assertEqual(len(tracker.tasks), 1)
        self.assertEqual(tracker.pending_writes, 0)
        self.assertEqual(await tracker.drain(timeout=0), 0)
        self.assertEqual(await tracker.drain(timeout=1.0), 0)

    async def test_reentrant_drain_from_tracked_task_raises(self) -> None:
        """Calling drain() inside a tracked task fails fast instead of
        self-deadlocking."""
        tracker = BackgroundWriteTracker()
        raised: list[Exception] = []

        async def _self_drain() -> None:
            try:
                await tracker.drain(timeout=0.05)
            except RuntimeError as exc:
                raised.append(exc)

        task = tracker.spawn(_self_drain())
        await task
        self.assertEqual(len(raised), 1)
        self.assertEqual(tracker.pending_writes, 0)

    async def test_externally_cancelled_task_settles_cleanly(self) -> None:
        """External cancellation of a tracked task lets drain() finish."""
        tracker = BackgroundWriteTracker()
        gate = asyncio.Event()

        async def _blocked() -> None:
            await gate.wait()

        task = tracker.spawn(_blocked())
        await asyncio.sleep(0)
        task.cancel()

        self.assertEqual(await tracker.drain(timeout=1.0), 0)
        self.assertTrue(task.cancelled())
        self.assertEqual(tracker.pending_writes, 0)
