# AIOps Multi-Agent Root Cause Analysis Platform（智能故障根因分析平台）

面向对象：`Agent 应用 / AI 后端工程师` 校招与日常实习核心主项目（基于 `FastAPI + SSE + LangGraph + Checkpointer + 混合 RAG + MCP + Docker 沙箱 + Eval` 4 期演进路线）。

当前仓库已完成 **第 1 期（MVP）**、**第 2A 期（PG + Redis 断线续流）**、**第 2B 期（Multi-Agent + Code MCP）**、**第 3A 期（Agentic RAG + 长期记忆）** 与 **第 3B 期（安全日志分析沙箱）**：
* `FastAPI` + `SSE` 实时状态流式推送（生产者-消费者解耦，支持 `GET .../runs/{run_id}/events?after_seq=...` 与 `Last-Event-ID` 断线续流）；
* `LangGraph` 状态机（`triage_node -> diagnose_node -> [approval_node | report_node]`）；
* 多用户会话隔离（`X-User-Id` 越权返回 `403`）+ 单会话互斥锁（`InMemoryLockBackend` / Redis `SET NX EX` + 看门狗续期 + Lua 释放，防串线返回 `409`）；
* 持久化双后端：本地 `SQLite`（零依赖）与 **PostgreSQL (`AsyncPostgresSaver` + `PostgresSessionStore`) + Redis Streams**（支持 `interrupt()` / `Command(resume=...)` 人工审批、锁感知重启自愈、刷新页面不丢帧）；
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

### 3. 模式 B：连接 PostgreSQL + Redis（第 2A 期，断线续流 + 分布式锁）

```powershell
uv sync --extra infra
# 启动本仓库 docker-compose.yml（或虚拟机 Docker），并在 .env 中配置：
# CHECKPOINT_BACKEND=postgres / SESSION_BACKEND=postgres / LOCK_BACKEND=redis / STREAM_BACKEND=redis
# DATABASE_URL=postgresql://aiops:aiops@<HOST>:5432/aiops
# REDIS_URL=redis://<HOST>:6379/0
$env:USE_MOCK_LLM="true"
uv run aiops-api
```
验证断线续流：在点击“开始排查”后立刻按 `F5` 刷新浏览器，页面会自动带着 `lastSeq` 请求 `GET /api/v1/sessions/{id}/runs/{run_id}/events?after_seq=...` 补齐错过的 SSE 事件并继续衔接实时流。

跑真机联调集成测试：
```powershell
$env:RUN_LIVE_INFRA_TESTS="1"
uv run pytest -v tests/test_live_pg_redis.py
```

### 4. 模式 C：接入阿里云百炼 `deepseek-v4.1-flash` 真实大模型

```powershell
Copy-Item .env.example .env
# 编辑 .env，填入你的百炼 LLM_API_KEY（确保 USE_MOCK_LLM=false）
uv run aiops-api
```

---

## 配套文档导航

* [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)：4 期完整演进蓝图（Multi-Agent、混合 RAG、MCP Server、Docker 沙箱、PostgreSQL 表结构与 Eval 评测方案）。
* [docs/PHASE1_INTERVIEW.md](docs/PHASE1_INTERVIEW.md)：第 1 期专属面试“八股文”速记手册（8 道高频题：30 秒背诵版 + 通俗类比 + 源码定位 + 连环追问）。
* [docs/PHASE2A_INTERVIEW.md](docs/PHASE2A_INTERVIEW.md)：第 2A 期专属面试“八股文”与源码导读手册（15 道高频题：分布式锁 + 看门狗/Lua + Redis Streams 断线续流 + 竞态消除 + 锁感知自愈 + PG 跨平台踩坑 + 提示词注入防御 + 上下文管理/Prompt Cache）。
* [docs/PHASE2B_INTERVIEW.md](docs/PHASE2B_INTERVIEW.md)：第 2B 期专属面试速记卡（Code MCP `stdio` 解耦、LangGraph 并行 Fan-Out/Fan-In 与 `InvalidUpdateError`、子 Agent 上下文隔离、Critic 交叉验证）。
* [docs/PHASE3A_INTERVIEW.md](docs/PHASE3A_INTERVIEW.md)：第 3A 期专属面试速记卡（BM25+向量+RRF+精排、Agentic Query Rewrite、Citation 溯源防幻觉、长期记忆回流过滤与多租户隔离）。
* [docs/PHASE3B_INTERVIEW.md](docs/PHASE3B_INTERVIEW.md)：第 3B 期专属面试速记卡（日志安全沙箱 4 层纵深防御、AST 白名单、环境变量清洗、Docker 加固参数与防僵尸容器清理）。
