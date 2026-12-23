# agentscope-memory-drain

Reference implementation, regression suite, and non-monkeypatching stopgap helper for **graceful shutdown of `Mem0Middleware` background writes** in [`agentscope-ai/agentscope`](https://github.com/agentscope-ai/agentscope).

> **Scope & Intent**: This repository is **not** a fork of AgentScope and does **not** monkeypatch AgentScope internals. It provides a minimal, self-contained reference implementation and reproducible demo supporting an upstream feature proposal to add a public `drain()` operation to `Mem0Middleware`. Once upstream ships a native `drain()` method, this package delegates directly to it and serves as a conformance/regression harness.

---

## Problem

When `Mem0Middleware` is configured with `await_write=False`, post-turn memory writes run in fire-and-forget `asyncio.Task`s. After [PR #4257](https://github.com/agentscope-ai/agentscope/pull/4257), those tasks are safely anchored in `self._background_writes` so CPython's GC will not drop them mid-flight.

However, `Mem0Middleware` still exposes **no public API** to observe pending writes or wait for them to finish before shutdown. For any short-lived caller — CLI scripts (`asyncio.run(...)`), HTTP request/worker teardown, ephemeral agent disposal, or test cleanup — exiting after the final `agent.reply(...)` abruptly cancels or breaks in-flight writes to the mem0 client, silently losing the final turn's memory.

## Evidence in Upstream AgentScope

1. [`src/agentscope/middleware/_longterm_memory/_mem0/_middleware.py`](https://github.com/agentscope-ai/agentscope/blob/main/src/agentscope/middleware/_longterm_memory/_mem0/_middleware.py) anchors background tasks in private `self._background_writes` inside `Mem0Middleware.__init__` and `Mem0Middleware._dispatch_write`, with no public `drain()` / `pending_writes` API.
2. Upstream's own test suite ([`tests/mem0_middleware_test.py`](https://github.com/agentscope-ai/agentscope/blob/main/tests/mem0_middleware_test.py), `TestBackgroundWriteAnchoring._drain`) had to reach into private `mw._background_writes` to shut down cleanly:
   ```python
   @staticmethod
   async def _drain(mw: Mem0Middleware) -> None:
       """Cancel whatever is still waiting so the loop can close."""
       tasks = list(getattr(mw, "_background_writes", ()))
       for task in tasks:
           task.cancel()
       await asyncio.gather(*tasks, return_exceptions=True)
   ```
3. Sibling middleware [`ReMeMiddleware`](https://github.com/agentscope-ai/agentscope/blob/main/src/agentscope/middleware/_longterm_memory/_reme/_middleware.py) already documents that AgentScope has no framework-managed middleware lifecycle and provides an explicit teardown method (`close()`).

---

## Quickstart (Zero External Dependencies, Python 3.10+)

Run the deterministic before/after teardown demo:

```bash
# POSIX (macOS / Linux)
PYTHONPATH=src python -m examples.demo
```

```powershell
# Windows PowerShell
$env:PYTHONPATH="src"; python -m examples.demo
```

Run the full async test suite (using stdlib `unittest.IsolatedAsyncioTestCase`, matching AgentScope):

```bash
# POSIX (macOS / Linux)
PYTHONPATH=src python -m unittest discover -s tests -v
```

```powershell
# Windows PowerShell
$env:PYTHONPATH="src"; python -m unittest discover -s tests -v
```

### Before / After Demo Output

```text
=== Ephemeral Agent Teardown Demo (await_write=False) ===
Turns dispatched per run : 3

[BEFORE] Without drain() before shutdown:
  Writes persisted : 1 / 3
  Writes cancelled : 2
  Writes failed    : 0

[AFTER]  With await mw.drain(timeout=2.0) before shutdown:
  Writes persisted : 3 / 3
  Remaining pending: 0
  Writes cancelled : 0
  Writes failed    : 0
```

---

## Proposed Minimal Upstream API

```python
@property
def pending_writes(self) -> int:
    """Count anchored background write tasks that have not finished yet."""

async def drain(self, *, timeout: float | None = None) -> int:
    """Wait for a snapshot of outstanding local write tasks without cancelling them.

    Returns the number of tasks from the snapshot still pending when returning
    (0 means the snapshot drained completely).
    """
```

Recommended shutdown sequence for callers:

1. Stop accepting new turns for the agent.
2. Wait for any in-flight `reply()` calls to finish.
3. Call `remaining = await mw.drain(timeout=5.0)` (log or handle `remaining > 0`).
4. Close the mem0 client / shut down the event loop.

### Stopgap Usage Against Current Upstream `Mem0Middleware`

```python
from agentscope_memory_drain import drain_mem0_middleware, pending_mem0_writes

# Non-monkeypatching helper: delegates to mw.drain() once upstream adds it,
# otherwise awaits a non-cancelling snapshot of mw._background_writes.
remaining = await drain_mem0_middleware(mw, timeout=5.0)
```

---

## Explicit Semantics & Caveats

- **Snapshot semantics**: `drain()` captures unfinished tasks present when called; new writes scheduled concurrently are left for a subsequent `drain()` so continuous traffic cannot livelock shutdown.
- **Non-cancelling by default**: Uses `asyncio.wait(..., timeout=timeout)`, never `asyncio.wait_for`. Timed-out tasks keep running; cancelling the coroutine awaiting `drain()` propagates `CancelledError` without cancelling background write tasks.
- **No persistence or remote-indexing guarantee**: `drain()` waits for the local `client.add(...)` coroutine to finish. Consistent with `await_write=False`, exceptions inside background writes are logged rather than re-raised, and on hosted Mem0 Platform a `PENDING` response means the server accepted the request — `drain()` does **not** poll remote extraction queues.
- **Cancellation / `close()` deliberately deferred**: Upstream's `TestBackgroundWriteAnchoring._drain` intentionally cancels a permanently blocked `Future` — pure non-cancelling `drain()` is not a drop-in replacement for hard test cancellation. Whether `Mem0Middleware` should also add a terminal `close()` or cancellation option is left open for maintainer feedback.

---

## Upstream Proposal Artifacts

- Ready-to-post GitHub Issue draft: [`upstream/GITHUB_ISSUE_DRAFT.md`](upstream/GITHUB_ISSUE_DRAFT.md)
- Minimal patch preview against upstream `main`: [`upstream/proposed_mem0_patch.diff`](upstream/proposed_mem0_patch.diff)

## Roadmap

1. Open the upstream Issue on `agentscope-ai/agentscope` and confirm API naming (`drain()` vs `close()` alignment) and return type (`int` vs `bool`) with maintainers.
2. Submit a small, clean PR (`Fixes #<issue>`) matching AgentScope's Black (79-col) / flake8 / pylint / mypy gates.
3. Once upstream ships native `drain()`, keep this repository purely as a thin conformance/regression test suite.

## License

Apache-2.0
