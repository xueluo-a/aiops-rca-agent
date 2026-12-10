# AIOps 智能故障根因分析 Multi-Agent 平台 —— 4 期总架构蓝图

## 一、终极目标架构（4 期全部完成态）

```mermaid
flowchart TD
    UI["演示前端 / API 调用方"] --> API["FastAPI + asyncio + SSE 网关"]
    API --> SM["SessionManager: 会话隔离 + 并发锁"]
    SM --> REDIS["Redis Streams: 断线续流 + 分布式锁"]
    SM --> SUP["LangGraph Supervisor: 故障分诊与并行派发"]
    SUP --> LOG["Log Agent: Docker 沙箱跑 Python/DuckDB"]
    SUP --> RAG["Runbook Agent: 混合 RAG + Rerank + 引用溯源"]
    SUP --> CODE["Code Agent: 复用 mini-research-agent 封装为 MCP Server"]
    LOG --> CRITIC["Critic Agent: 证据交叉核验与反幻觉"]
    RAG --> CRITIC
    CODE --> CRITIC
    CRITIC --> HITL["HITL 审批门禁: PostgreSQL Checkpoint 挂起与恢复"]
    HITL --> MEM["长期记忆回流: 已确认根因沉淀为历史案例"]
    SUP -. "全链路追踪" .-> OBS["Langfuse + OTel + 自动化 Eval 评测"]
```

---

## 二、4 期增量演进里程碑（严格控制每期范围，跑通一期再进下一期）

| 期数 | 核心建设内容 | 验收标准 | 覆盖的实习 JD 关键词 |
| :--- | :--- | :--- | :--- |
| **第 1 期（已完成）** | FastAPI + SSE + LangGraph 单图 + SQLite Checkpointer + 会话隔离 & 并发锁 + HITL `interrupt()`；已补齐**三段式智能日志截取**、**同会话多轮追问 (`run_history`)** 与 **`TokenUsage`/`cached_tokens` 统计** | 7+ 个 Mock 单测全绿；杀掉重启 uvicorn 后待审批会话照常恢复 | `FastAPI`、`SSE`、`LangGraph`、`Checkpoint`、`Session 隔离`、`HITL`、`Context Engineering` |
| **第 2 期（已完成：2A 基础设施 + 2B Multi-Agent & MCP）** | **2A**：PostgreSQL Checkpointer + Redis Streams 断线续流 + 分布式锁 + 看门狗；**2B**：将 `mini-research-agent` 改造成 **Code MCP Server**，主图升级为 `Supervisor -> [Log Agent \|\| Code Agent] -> Critic` 并行协同与交叉核验 | 多子 Agent 并行查证、日志与源码定位交叉印证（`corroborated`）；Redis 断流与 PG 重启不丢状态 | `Multi-Agent`、`MCP`、`LangGraph Fan-Out/Fan-In`、`PostgreSQL Checkpointer`、`Redis Streams` |
| **第 3A 期（已完成）** | **Agentic RAG**（`BM25 + 向量 + RRF + 二阶段 Rerank + Citation 引用溯源 + 低分自动 Query Rewrite`）；`Runbook Agent` 三路并行协同；**多租户长期故障记忆回流（`IncidentMemoryStore`）** | 模糊查询自动改写召回正确 SOP 并附带精确 `#L起-L止` 引用；已批准方案跨会话命中强化，被拒绝动作绝不污染记忆库 | `Agentic RAG`、`Hybrid Search`、`RRF`、`Rerank`、`Query Rewrite`、`Citation`、`Long-Term Memory` |
| **第 3B 期（已完成）** | **安全日志分析沙箱**（`AST` 静态白名单 + 环境变量清洗 + 超时输出截断 + `LocalSubprocessSandbox` / 断网只读限额 `DockerLogSandbox`） | 全量日志精确统计行数/峰值分钟/P95 耗时；越权导入/`eval`/环境变量窃取/超时均被强拦截 | `Log Sandbox`、`AST Guard`、`Docker 隔离`、`p95 统计` |
| **第 4 期** | 接入 **Langfuse** 观测；构建 **40~60 条真实故障 Eval 数据集**，对比“单 Agent 基线 vs Multi-Agent + 混合 RAG + 沙箱 + Critic”量化指标 | 产出带真实实验数据的评估报告，形成简历上的硬核量化战绩 | `Langfuse`、`OpenTelemetry`、`Eval`、`Prompt Cache` |

---

## 三、PostgreSQL 规划表结构（第 2~3 期）

*(第 1 期已通过 `SessionManager` 建好 SQLite 版 `sessions` 表，且 `checkpointer.py` 已预留 `postgres` 工厂切换口。)*

1. **`sessions`（会话元数据与权限归属）**：`session_id (PK)`, `owner_id (INDEX)`, `title`, `status`, `created_at`, `updated_at`
2. **LangGraph 自动管理表**（由 `AsyncPostgresSaver.setup()` 创建）：`checkpoints`, `checkpoint_blobs`, `checkpoint_writes`
3. **`runbook_chunks`（混合 RAG 知识分块，第 3 期）**：
   * `chunk_id (PK)`, `doc_name`, `section_title`, `content`
   * `embedding VECTOR(1024)`（`pgvector` HNSW 索引）
   * `tsv TSVECTOR`（全文/关键词倒排索引，与向量做 RRF 融合）
4. **`incident_memories`（长期故障经验记忆，第 3 期）**：
   * `memory_id (PK)`, `owner_id`, `fingerprint`, `root_cause_summary`, `verified_fix`, `embedding VECTOR(1024)`, `hit_count`, `updated_at`

---

## 四、第 4 期 Eval 评测数据集与量化对比方案

避免自编几条玩具数据，计划从两类来源构建 **40~60 条标准评测 Case（每条标注标准答案 `ground_truth_root_cause` 与必含证据关键词）**：
1. **公开运维日志/微服务故障样本**（如 Loghub / RCAEval 等开源数据集抽样脱敏）；
2. **高频 Java / Spring Boot 典型生产故障复现**：HikariCP 连接池打满、慢 SQL 死锁、JVM Heap OOM、Tomcat 线程池打满、Redis 缓存击穿、下游微服务雪崩超时、空指针引发批量重试风暴。

**核心对比指标（简历最终量化模板）**：

| 实验组 | Top-1 根因准确率 | 关键证据引用准确率 | 平均 Token 消耗 | 平均耗时 | 幻觉/误操作率 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 基线：单 Agent + 直接塞截断日志 | 待测 | 待测 | 待测 | 待测 | 待测 |
| 最终版：Multi-Agent + 混合 RAG + 沙箱 + Critic | 目标显著提升 | 目标 >= 85% | 结合 Cache 控制 | 目标可控 | 显著下降 |
