# agentscope-memory-drain（中文说明）

面向 [`agentscope-ai/agentscope`](https://github.com/agentscope-ai/agentscope) 中 `Mem0Middleware(await_write=False)` 后台长期记忆写入的**可等待优雅退出参考实现、回归测试套件与上游 Issue/补丁草案**。

## 为什么做这个小工具

- 在 `agentscope` `main` 分支中，`Mem0Middleware` 的 [PR #4257](https://github.com/agentscope-ai/agentscope/pull/4257) 已经把后台写入任务锚定到私有集合 `self._background_writes`，解决了 GC 误回收问题；
- 但它尚未提供公开的退出等待接口——连官方测试 [`tests/mem0_middleware_test.py:1112, 1129-1135`](https://github.com/agentscope-ai/agentscope/blob/main/tests/mem0_middleware_test.py) 也不得不读取私有属性 `mw._background_writes`；
- 短命脚本、临时 Agent 实例销毁、Worker 退出或测试收尾时，直接关闭 mem0 客户端或事件循环会静默丢失末轮记忆写入。

## 快速运行（零外部依赖，Python 3.10+）

```powershell
# 运行前后对比 Demo（复现退出丢写 vs drain 完整保留）
$env:PYTHONPATH="src"; python -m examples.demo

# 运行完整异步单测（标准库 unittest.IsolatedAsyncioTestCase）
$env:PYTHONPATH="src"; python -m unittest discover -s tests -v
```

## 目录与上游推进材料

- `src/agentscope_memory_drain/tracker.py`：核心 `BackgroundWriteTracker`（快照语义 + `asyncio.wait` 超时不取消 + 负/NaN 超时校验 + `pending_writes` 过滤 `not task.done()`）
- `src/agentscope_memory_drain/adapter.py`：无依赖 `ReferenceMem0Middleware` 与不 monkeypatch 的 `drain_mem0_middleware()` 过渡辅助函数
- `examples/demo.py`：一键前后对比 Demo
- `tests/`：完整异步边界回归测试
- `upstream/GITHUB_ISSUE_DRAFT.md`：可直接粘贴到 `agentscope-ai/agentscope` 的英文首帖 Issue 草案（已遵循官方 `pr-guard` 先 Issue 后 PR 规则）
- `upstream/proposed_mem0_patch.diff`：严格贴合上游 79 列 Black / 类型注解 / Docstring 风格的最小补丁预览
