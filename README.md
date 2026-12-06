# AIOps Multi-Agent Root Cause Analysis Platform（智能故障根因分析平台）

面向对象：`Agent 应用 / AI 后端工程师` 校招与日常实习核心主项目（基于 `FastAPI + SSE + LangGraph + Checkpointer + 混合 RAG + MCP + Docker 沙箱 + Eval` 4 期演进路线）。

当前仓库已完成 **第 1 期（Phase 1 MVP）**：
* `FastAPI` + `SSE` 实时状态流式推送；
* `LangGraph` 状态机（`triage_node -> diagnose_node -> [approval_node | report_node]`）；
* 多用户会话隔离（`X-User-Id` 越权返回 `403`）+ 单会话并发锁（防串线返回 `409`）；
* 本地 `AsyncSqliteSaver` 持久化 Checkpoint（已预留 `postgres` 切换口），支持 `interrupt()` / `Command(resume=...)` 人工审批与**重启服务断点恢复**；
* 零构建单文件演示页 + 零费用 Mock 自动化测试 + 第 1 期面试“八股文”手册。

---

## 快速开始

### 1. 安装依赖与运行零费用单元测试

```powershell
uv sync
uv run pytest -v
uv run ruff check .
uv run pyright
```

### 2. 模式 A：零费用本地浏览器体验（无需 API Key）

```powershell
$env:USE_MOCK_LLM="true"
uv run aiops-api
```
浏览器打开 `http://127.0.0.1:8000`：
1. 新建会话 → 点击“填充高危示例 (HikariCP 打满)” → 点击“开始排查”；
2. 观察实时流推送到 `approval_required` 暂停等待审批；
3. **验证服务重启不断档**：此时直接在终端按 `Ctrl+C` 杀掉 `uvicorn`，再重新执行 `uv run aiops-api` 并刷新网页 → 点击刚才的会话 ID → 依然能看到待审批卡片，点击【批准执行】即可继续生成最终报告！
4. 将左上角用户从 `alice` 换成 `bob` 刷新，可验证会话彻底隔离（`bob` 看不到 `alice` 的会话）。

### 3. 模式 B：接入阿里云百炼 `deepseek-v4.1-flash` 真实大模型

```powershell
Copy-Item .env.example .env
# 编辑 .env，填入你的百炼 LLM_API_KEY（确保 USE_MOCK_LLM=false）
uv run aiops-api
```

---

## 配套文档导航

* [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)：4 期完整演进蓝图（Multi-Agent、混合 RAG、MCP Server、Docker 沙箱、PostgreSQL 表结构与 Eval 评测方案）。
* [docs/PHASE1_INTERVIEW.md](docs/PHASE1_INTERVIEW.md)：第 1 期专属面试“八股文”速记手册（8 道高频题：30 秒背诵版 + 通俗类比 + 源码定位 + 连环追问）。
