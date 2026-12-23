# -*- coding: utf-8 -*-
"""Deterministic before/after demo for ``await_write=False`` teardown.

Run from repository root:

- POSIX: ``PYTHONPATH=src python -m examples.demo``
- Windows PowerShell: ``$env:PYTHONPATH="src"; python -m examples.demo``
"""
from __future__ import annotations

import asyncio
import logging
from typing import Any

from agentscope_memory_drain.adapter import ReferenceMem0Middleware

TURNS: list[tuple[str, str]] = [
    ("Budget cap is 5000 CNY/month.", "Noted: max monthly budget 5000 CNY."),
    ("Must be within 5km of the office.", "Noted: 5km radius constraint."),
    ("Prefer quiet south-facing rooms.", "Noted: quiet, south-facing unit."),
]


class DeterministicDemoClient:
    """Deterministic fake mem0 client: turn 1 finishes; turns 2-3 wait."""

    def __init__(self) -> None:
        self.completed: list[list[dict[str, str]]] = []
        self.cancelled_calls = 0
        self.failed_calls = 0
        self.closed = False
        self._call_index = 0
        self.turn1_done = asyncio.Event()
        self.all_started = asyncio.Event()
        self.release_remaining = asyncio.Event()

    async def search(
        self,
        query: str,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Return stored memories."""
        _ = (query, kwargs)
        return {"results": []}

    async def add(
        self,
        messages: list[dict[str, str]],
        **kwargs: Any,
    ) -> dict[str, Any]:
        """Persist turn 1 immediately; gate turns 2-3 deterministically."""
        _ = kwargs
        self._call_index += 1
        idx = self._call_index
        if idx == 3:
            self.all_started.set()

        if idx == 1:
            self.completed.append(messages)
            self.turn1_done.set()
            return {"results": [{"id": "mem-1", "memory": "saved"}]}

        try:
            await self.release_remaining.wait()
        except asyncio.CancelledError:
            self.cancelled_calls += 1
            raise

        if self.closed:
            self.failed_calls += 1
            raise RuntimeError("mem0 client closed mid-write")

        self.completed.append(messages)
        return {"results": [{"id": f"mem-{idx}", "memory": "saved"}]}

    async def aclose(self) -> None:
        """Close the fake backend."""
        self.closed = True


async def _run_without_drain(client: DeterministicDemoClient) -> None:
    """Exit right after turns complete; loop teardown cancels pending tasks."""
    mw = ReferenceMem0Middleware(
        user_id="alice",
        agent_id="housing-agent-ephemeral",
        client=client,
        await_write=False,
    )
    for user_text, assistant_text in TURNS:
        await mw.record_turn(user_text, assistant_text)
    await client.turn1_done.wait()
    await client.all_started.wait()
    # Caller closes the mem0 client and exits asyncio.run() immediately,
    # cancelling the two still-in-flight background writes.
    await client.aclose()


async def _run_with_drain(client: DeterministicDemoClient) -> int:
    """Drain outstanding background writes before closing the client."""
    mw = ReferenceMem0Middleware(
        user_id="alice",
        agent_id="housing-agent-ephemeral",
        client=client,
        await_write=False,
    )
    for user_text, assistant_text in TURNS:
        await mw.record_turn(user_text, assistant_text)
    await client.turn1_done.wait()
    await client.all_started.wait()

    # Simulate the in-flight RPCs completing while drain() is waiting.
    loop = asyncio.get_running_loop()
    loop.call_later(0.02, client.release_remaining.set)

    remaining = await mw.drain(timeout=2.0)
    await client.aclose()
    return remaining


def main() -> None:
    """Run both scenarios in fresh event loops and print the comparison."""
    logging.basicConfig(level=logging.ERROR)

    before_client = DeterministicDemoClient()
    asyncio.run(_run_without_drain(before_client))

    after_client = DeterministicDemoClient()
    remaining = asyncio.run(_run_with_drain(after_client))

    print("=== Ephemeral Agent Teardown Demo (await_write=False) ===")
    print(f"Turns dispatched per run : {len(TURNS)}")
    print()
    print("[BEFORE] Without drain() before shutdown:")
    print(
        f"  Writes persisted : {len(before_client.completed)} / {len(TURNS)}",
    )
    print(f"  Writes cancelled : {before_client.cancelled_calls}")
    print(f"  Writes failed    : {before_client.failed_calls}")
    print()
    print("[AFTER]  With await mw.drain(timeout=2.0) before shutdown:")
    print(
        f"  Writes persisted : {len(after_client.completed)} / {len(TURNS)}",
    )
    print(f"  Remaining pending: {remaining}")
    print(f"  Writes cancelled : {after_client.cancelled_calls}")
    print(f"  Writes failed    : {after_client.failed_calls}")


if __name__ == "__main__":
    main()
