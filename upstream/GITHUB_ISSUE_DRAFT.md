# Upstream GitHub Issue Draft (`agentscope-ai/agentscope`)

> **Target repo**: `https://github.com/agentscope-ai/agentscope/issues/new`  
> **Rule note**: AgentScope's `pr-guard` bot requires opening a problem Issue first and linking the subsequent PR with `Fixes #<number>`.  
> **Reference repo**: `https://github.com/ghoulllzZ/agentscope-memory-drain`

---

## Suggested Issue Title

`[Feature] Allow graceful shutdown of Mem0Middleware background writes`

---

## Issue Body (Copy & Paste Ready)

### Problem

When `Mem0Middleware` runs with `await_write=False`, post-turn writes are dispatched as background `asyncio.Task`s and anchored in private `self._background_writes` (added in #4257 in `Mem0Middleware.__init__` and `Mem0Middleware._dispatch_write` of [`src/agentscope/middleware/_longterm_memory/_mem0/_middleware.py`](https://github.com/agentscope-ai/agentscope/blob/main/src/agentscope/middleware/_longterm_memory/_mem0/_middleware.py)) so CPython's GC does not drop them mid-flight.

However, `Mem0Middleware` currently exposes no public API for callers to wait for outstanding background writes before shutdown.

This affects any short-lived or cleanly-shutting-down caller using `await_write=False`:
- CLI scripts or batch jobs exiting `asyncio.run(...)` right after the final `agent.reply(...)`
- Per-task agents or HTTP/worker handlers tearing down and closing the underlying async `mem0` client
- Tests trying to tear down cleanly without accessing private middleware attributes

Even the repository's own test suite currently reaches into private `mw._background_writes` in `TestBackgroundWriteAnchoring._drain` inside [`tests/mem0_middleware_test.py`](https://github.com/agentscope-ai/agentscope/blob/main/tests/mem0_middleware_test.py).

Sibling middleware `ReMeMiddleware` already documents that AgentScope does not manage middleware lifecycle and exposes an explicit teardown method (`ReMeMiddleware.close()`). For `Mem0Middleware`, callers using `await_write=False` need a supported way to wait for in-flight local write tasks before shutting down.

### Minimal Reproduction

```python
import asyncio
from agentscope.middleware import Mem0Middleware


class SlowFakeMem0Client:
    def __init__(self) -> None:
        self.saved: list[list[dict[str, str]]] = []
        self.cancelled = 0

    async def search(self, query: str, **kwargs) -> dict:
        return {"results": []}

    async def add(self, messages: list[dict[str, str]], **kwargs) -> dict:
        try:
            await asyncio.sleep(0.1)
        except asyncio.CancelledError:
            self.cancelled += 1
            raise
        self.saved.append(messages)
        return {"results": [{"id": "m1", "memory": "saved"}]}


async def run(client: SlowFakeMem0Client) -> None:
    mw = Mem0Middleware(user_id="alice", client=client, await_write=False)
    await mw._dispatch_write(
        [
            {"role": "user", "content": "Prefer quiet south-facing rooms."},
            {"role": "assistant", "content": "Noted."},
        ],
        user_id="alice",
        agent_id=None,
    )
    # Returning immediately lets asyncio.run() cancel the pending write task
    # because there is no public drain API to await before loop shutdown.


client = SlowFakeMem0Client()
asyncio.run(run(client))
print(f"saved={len(client.saved)}, cancelled={client.cancelled}")
# Output: saved=0, cancelled=1
```

### Proposed Direction

Expose a minimal, non-cancelling `drain()` method on `Mem0Middleware` (and optionally a read-only `pending_writes` count):

```python
async def drain(self, *, timeout: float | None = None) -> int:
    """Wait for a snapshot of outstanding local write tasks without cancelling them."""
```

Key behavioral boundaries:
- **Snapshot at execution start**: Captures unfinished tasks (`not task.done()`) when the `drain()` coroutine begins executing; writes scheduled concurrently afterwards are left for a subsequent call.
- **Non-cancelling**: Wait for a snapshot of outstanding local write tasks without cancelling them (using `asyncio.wait`, not `asyncio.wait_for`). On timeout or caller cancellation, remaining background writes continue running.
- **Honest completion guarantee**: Task completion confirms only that each snapshotted local write task has settled (whether `client.add(...)` returned normally or raised and was logged under `await_write=False`). Completion does **not** guarantee successful persistence or completion of asynchronous remote indexing on hosted Mem0 Platform.
- **Hard cancellation out of scope**: `TestBackgroundWriteAnchoring._drain` intentionally cancels a permanently blocked `Future`; a pure non-cancelling `drain()` is meant for graceful shutdown rather than replacing forced cancellation in that test.

### Open Questions for Maintainers

Before opening a PR, I would love feedback on two design choices:

1. **Naming & lifecycle alignment**: Should this be a non-terminal `drain(timeout=...)` (so callers can flush and continue using the middleware), or would you prefer aligning with `ReMeMiddleware.close()` or a broader middleware lifecycle hook?
2. **Return shape**: Is returning `int` (number of snapshotted tasks still pending when returning, `0` when drained) plus an optional `pending_writes` property preferred over `bool` or `None`?

A minimal, zero-dependency reference implementation with a deterministic before/after demo and `IsolatedAsyncioTestCase` regression suite is available at https://github.com/ghoulllzZ/agentscope-memory-drain. Happy to submit a minimal, well-tested PR once the preferred API shape is confirmed.
