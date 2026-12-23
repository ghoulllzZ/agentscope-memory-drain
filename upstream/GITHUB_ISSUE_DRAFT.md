# Upstream GitHub Issue Draft (`agentscope-ai/agentscope`)

> - **Target repo**: `https://github.com/agentscope-ai/agentscope/issues/new`
> - **Contribution workflow**: Per AgentScope's [`CONTRIBUTING.md`](https://github.com/agentscope-ai/agentscope/blob/1ede9c6/CONTRIBUTING.md), open an issue to align on public API design before submitting a PR, then link the PR with `Fixes #<number>` or `Refs #<number>`.
> - **Verified upstream baseline**: [`agentscope-ai/agentscope@1ede9c6`](https://github.com/agentscope-ai/agentscope/commit/1ede9c6)
> - **Reference repo**: `https://github.com/ghoulllzZ/agentscope-memory-drain`

---

## Suggested Issue Title

`[Feature] Allow graceful shutdown of Mem0Middleware background writes`

---

## Issue Body (Copy & Paste Ready)

### Problem

When `Mem0Middleware` runs with `await_write=False`, post-turn writes are dispatched as background `asyncio.Task`s and anchored in private `self._background_writes` (added in #4257 in `Mem0Middleware.__init__` and `Mem0Middleware._dispatch_write` of [`src/agentscope/middleware/_longterm_memory/_mem0/_middleware.py`](https://github.com/agentscope-ai/agentscope/blob/1ede9c6/src/agentscope/middleware/_longterm_memory/_mem0/_middleware.py), verified at `1ede9c6`) so CPython's GC does not drop them mid-flight.

However, `Mem0Middleware` currently exposes no public API for callers to wait for outstanding background writes before shutdown.

This affects any short-lived or cleanly-shutting-down caller using `await_write=False`:
- CLI scripts or batch jobs exiting `asyncio.run(...)` right after the final `agent.reply(...)`
- Per-task agents or HTTP/worker handlers tearing down and closing the underlying async `mem0` client
- Tests trying to tear down cleanly without accessing private middleware attributes

Even the repository's own test suite currently reaches into private `mw._background_writes` in `TestBackgroundWriteAnchoring._drain` inside [`tests/mem0_middleware_test.py`](https://github.com/agentscope-ai/agentscope/blob/1ede9c6/tests/mem0_middleware_test.py).

Sibling middleware `ReMeMiddleware` already documents in `ReMeMiddleware.close()` ([`src/agentscope/middleware/_longterm_memory/_reme/_middleware.py`](https://github.com/agentscope-ai/agentscope/blob/1ede9c6/src/agentscope/middleware/_longterm_memory/_reme/_middleware.py)) that AgentScope does not manage middleware lifecycle and exposes an explicit teardown method. For `Mem0Middleware`, callers using `await_write=False` need a supported way to wait for in-flight local write tasks before shutting down.

### Minimal Reproduction

*(To keep the reproducer self-contained without configuring an LLM model/API key for a full `agent.reply(...)` turn, it invokes `_dispatch_write(...)` directly — the exact helper called at the end of `Mem0Middleware.on_reply(...)`.)*

```python
import asyncio
from agentscope.middleware import Mem0Middleware


class SlowFakeMem0Client:
    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.saved: list[list[dict[str, str]]] = []
        self.cancelled = 0

    async def search(self, query: str, **kwargs) -> dict:
        return {"results": []}

    async def add(self, messages: list[dict[str, str]], **kwargs) -> dict:
        self.started.set()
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
    await client.started.wait()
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
    """Wait for a snapshot of pending background writes without cancelling."""
```

Key behavioral boundaries:
- **Snapshot at execution start**: Captures unfinished tasks (`not task.done()`) when the `drain()` coroutine begins executing; writes scheduled concurrently afterwards are left for a subsequent call so continuous traffic cannot livelock shutdown.
- **Non-cancelling**: Uses `asyncio.wait` (not `asyncio.wait_for`). On timeout or caller cancellation, remaining background writes keep running. Note that if the caller proceeds to close the client or exit `asyncio.run(...)` with `remaining > 0`, those remaining tasks will still fail or be cancelled by loop teardown.
- **Re-entrancy guard**: Calling `drain()` from inside one of its own tracked background write tasks raises `RuntimeError` instead of self-deadlocking.
- **Honest completion guarantee**: Task completion confirms only that each snapshotted local write task has settled (whether `client.add(...)` returned normally or raised and was logged under `await_write=False`). Completion does **not** guarantee successful persistence or completion of asynchronous remote indexing on hosted Mem0 Platform.
- **Hard cancellation out of scope**: `TestBackgroundWriteAnchoring._drain` intentionally cancels a permanently blocked `Future`; a pure non-cancelling `drain()` is meant for graceful shutdown rather than replacing forced cancellation in that test.

### Open Questions for Maintainers

Before opening a PR, I would love feedback on three small design choices:

1. **Naming & lifecycle alignment**: Should this be a non-terminal `drain(timeout=...)` (so callers can flush and continue using the middleware), or would you prefer aligning with `ReMeMiddleware.close()` or a broader middleware lifecycle hook?
2. **Return shape**: Is returning `int` (number of snapshotted tasks still pending when returning, `0` when drained) preferred over `bool` or `None`?
3. **Minimal surface area**: Should we also expose a read-only `pending_writes` property, or keep the first PR strictly to `drain()` only?

A minimal, zero-dependency reference implementation with a deterministic before/after demo, `IsolatedAsyncioTestCase` regression suite, and a proposed minimal patch (verified against `agentscope@1ede9c6`, targeting Python 3.11+ per `CONTRIBUTING.md`) is available at https://github.com/ghoulllzZ/agentscope-memory-drain. Happy to open a small, clean PR once the preferred API shape is confirmed.
