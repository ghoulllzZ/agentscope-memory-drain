# Upstream GitHub Issue Draft (`agentscope-ai/agentscope`)

> - **Target repo**: `https://github.com/agentscope-ai/agentscope/issues/new`
> - **Contribution workflow**: Per AgentScope's [`CONTRIBUTING.md`](https://github.com/agentscope-ai/agentscope/blob/bb5f62f/CONTRIBUTING.md), open an issue to align on public API design before submitting a PR, then link the PR with `Fixes #<number>` or `Refs #<number>`.
> - **Verified upstream baseline**: [`agentscope-ai/agentscope@bb5f62f`](https://github.com/agentscope-ai/agentscope/commit/bb5f62f)
> - **Reference repo**: `https://github.com/ghoulllzZ/agentscope-memory-drain`

---

## Suggested Issue Title

`[Feature] Allow graceful shutdown of Mem0Middleware background writes`

---

## Issue Body (Copy & Paste Ready)

### Problem

When `Mem0Middleware` runs with `await_write=False`, post-turn writes are anchored in private `self._background_writes` (PR #4257 in [`_mem0/_middleware.py`](https://github.com/agentscope-ai/agentscope/blob/bb5f62f/src/agentscope/middleware/_longterm_memory/_mem0/_middleware.py), verified at `bb5f62f`), but there is **no public API** to wait for outstanding writes before shutdown.

Short-lived scripts (`asyncio.run(...)`), per-task workers closing the async `mem0` client, and test teardown currently lose in-flight writes unless they reach into private `mw._background_writes` (as [`tests/mem0_middleware_test.py`](https://github.com/agentscope-ai/agentscope/blob/bb5f62f/tests/mem0_middleware_test.py) does in `TestBackgroundWriteAnchoring._drain`). For comparison, sibling [`ReMeMiddleware.close()`](https://github.com/agentscope-ai/agentscope/blob/bb5f62f/src/agentscope/middleware/_longterm_memory/_reme/_middleware.py) notes that AgentScope does not manage middleware lifecycle and exposes an explicit teardown method.

### Minimal Reproduction (Public `on_reply` Path, No API Key Required)

```python
import asyncio
from types import SimpleNamespace
from agentscope.message import AssistantMsg, UserMsg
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

    async def next_handler(**_kwargs):
        yield AssistantMsg("assistant", "Noted.")

    fake_agent = SimpleNamespace(state=SimpleNamespace(context=[]))
    async for _ in mw.on_reply(
        agent=fake_agent,
        input_kwargs={
            "inputs": UserMsg("user", "Prefer quiet south-facing rooms."),
        },
        next_handler=next_handler,
    ):
        pass
    await client.started.wait()
    # Returning immediately lets asyncio.run() cancel the background write
    # because there is no public drain API to await before loop shutdown.


client = SlowFakeMem0Client()
asyncio.run(run(client))
print(f"saved={len(client.saved)}, cancelled={client.cancelled}")
# Output: saved=0, cancelled=1
```

### Proposed Minimal API

```python
async def drain(self, *, timeout: float | None = None) -> int:
    """Wait for a snapshot of pending background writes without cancelling.

    Returns the number of snapshotted tasks still pending when returning
    (0 means the snapshot drained completely).
    """
```

Intended boundaries:
- **Snapshot & non-cancelling**: Snapshots unfinished tasks (`not task.done()`) at execution start and uses `asyncio.wait` (not `asyncio.wait_for`), so concurrent writes cannot livelock shutdown and timeout/caller cancellation does not cancel in-flight writes.
- **Re-entrancy guard**: Calling `drain()` from inside a tracked background write task raises `RuntimeError` instead of self-deadlocking.
- **Honest scope**: Waits only for local `client.add(...)` tasks to settle (errors remain logged under `await_write=False`; no remote Mem0 Platform queue polling; does not replace hard cancellation in `TestBackgroundWriteAnchoring._drain`).

### Open Questions for Maintainers

1. **Naming & lifecycle**: Prefer non-terminal `drain(timeout=...)`, or aligning with `ReMeMiddleware.close()` / a broader middleware lifecycle hook?
2. **Return type**: Is `int` (remaining snapshotted tasks; `0` when drained) preferred over `bool` or `None`?
3. **Minimal surface**: Keep the first PR strictly to `drain()`, or also expose a read-only `pending_writes` property?

A zero-dependency reference implementation, before/after demo, `IsolatedAsyncioTestCase` suite, and proposed minimal patch (targeting Python 3.11+ per `CONTRIBUTING.md`) are at https://github.com/ghoulllzZ/agentscope-memory-drain. Happy to open a small PR once the preferred API shape is confirmed.
