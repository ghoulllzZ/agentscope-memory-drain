# agentscope-memory-drain（中文说明）

[English README](README.md)

面向 [`agentscope-ai/agentscope`](https://github.com/agentscope-ai/agentscope)（已核验上游 `main` 基线提交 `bb5f62f`）中 `Mem0Middleware(await_write=False)` 后台长期记忆写入的**可等待优雅退出参考实现、回归测试套件与上游提案与补丁草案**。

## 为什么做这个小工具

- 在 `agentscope` `main`（`bb5f62f`）中，`Mem0Middleware` 通过 [PR #4257](https://github.com/agentscope-ai/agentscope/pull/4257) 把后台写入任务锚定到私有集合 `self._background_writes`，解决了 GC 误回收问题；
- 但它尚未提供公开的退出等待接口——连官方测试 [`tests/mem0_middleware_test.py`](https://github.com/agentscope-ai/agentscope/blob/bb5f62f/tests/mem0_middleware_test.py) 中的 `TestBackgroundWriteAnchoring._drain` 也不得不读取私有属性 `mw._background_writes`；
- 短命脚本、临时 Agent 实例销毁、Worker 退出或测试收尾时，直接关闭 mem0 客户端或退出事件循环会静默丢失末轮记忆写入。

## 快速运行（零外部依赖，Python 3.10+）

```powershell
# 运行前后对比 Demo（并自动校验预期断言：丢写 2/3 vs drain 完整保留 3/3）
$env:PYTHONPATH="src"; python -m examples.demo --check

# 运行完整异步单测（标准库 unittest.IsolatedAsyncioTestCase）
$env:PYTHONPATH="src"; python -m unittest discover -s tests -v
```

## 目录与上游推进材料

- `src/agentscope_memory_drain/tracker.py`：核心 `BackgroundWriteTracker`（执行起始快照语义 + `asyncio.wait` 超时不取消 + 严格超时校验 + 重入自等待 `RuntimeError` 防护 + `pending_writes` 过滤 `not task.done()`）
- `src/agentscope_memory_drain/adapter.py`：无依赖 `ReferenceMem0Middleware` 与不 monkeypatch、带运行时类型校验的 `drain_mem0_middleware()` 过渡辅助函数
- `examples/demo.py`：两端后端时序完全对称的一键前后对比 Demo（支持 `--check` 供 CI 断言）
- `tests/`：完整异步边界回归测试
- 上游提案已提交至 [AgentScope Discussion #5158](https://github.com/agentscope-ai/agentscope/discussions/5158)（该仓库的 Feature Request 模板将提案导向 Discussions），等待维护者确认 API 形态后再提交 PR
- `upstream/GITHUB_ISSUE_DRAFT.md`：上游提案的原始英文草案
- `upstream/proposed_mem0_patch.diff`：贴合上游 `bb5f62f`、79 列 Black / 类型注解风格的精简补丁预览（含真实 `Mem0Middleware` 单元测试）
