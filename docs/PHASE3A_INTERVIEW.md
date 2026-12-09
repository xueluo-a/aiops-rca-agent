# Phase 3A 面试八股速记卡（Agentic RAG + 多租户长期故障记忆）

> 定位：面向 **Agent 应用 / AI 后端实习** 面试，全部结合本仓库 [rag.py](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/rag.py)、[memory.py](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/memory.py)、[graph.py](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/graph.py) 真实源码，并用基础 Java 概念类比。

---

## 1. 为什么用“BM25 + 向量 + RRF + 精排”，而不是只用纯向量检索？

- **纯向量的盲区**：运维故障日志里有大量精确报错字面量（如 `HikariPool-1`、`exportDailyOrders`、`t_order_detail`、`HTTP 503`）。纯语义向量容易把它们“糊”成相近语义，反而漏掉精确类名/表名；而纯关键词搜中文同义表述（例如“数据库连接打满” vs “连接池耗尽”）又容易查不到。
- **本项目的两路召回 + RRF + 二阶段精排**（见 [rag.py `rank_hybrid_candidates`](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/rag.py#L220-L310)）：
  1. **Okapi BM25 路**：专治精确类名、配置键、表名、报错码命中；
  2. **向量余弦相似度路**：负责语义相近描述召回（支持零依赖 `LocalHashEmbeddingProvider` 与真实 `OpenAIEmbeddingProvider` 接口切换）；
  3. **RRF 倒数秩融合**：按排名 `1 / (60 + rank_bm25) + 1 / (60 + rank_vec)` 融合，不用强行对齐两种截然不同的打分量纲；且**仅让真正有信号的文档进排名池**（`bm25 > 0` 或 `cosine > 0.08`），防止全 0 分文档按数组顺序混分；
  4. **二阶段 Rerank**：综合“RRF 归一分 (0.45) + 查询词覆盖率 (0.35) + 标题重合度 (0.20)”重排输出 Top-K。

---

## 2. Naive RAG 和 Agentic RAG 的核心区别是什么？

- **Naive RAG**：用户问什么就直接查一次知识库，查得歪或分数很低也硬往大模型里塞，容易答非所问。
- **本项目的 Agentic RAG（低分自动 Query Rewrite）**（见 [rag.py `search_with_rewrite`](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/rag.py#L358-L398)）：
  - **第 1 轮**：先拿用户原始故障摘要 `primary_query`（例如很模糊的一句“下单全挂了”）去搜；
  - **阈值判断**：若最高分 `rerank_score < RAG_REWRITE_THRESHOLD (0.35)`，说明首轮 Query 没抓到重点；
  - **第 2 轮自主改写**：自动提取 `Supervisor` 分诊后的故障分类、关键现象和 `search_targets`（如 `HikariPool-1`、`exportDailyOrders`、`t_order_detail`）拼接为扩展 Query 二次检索，合并两轮结果去重再精排，同时把 `rewritten=True` 和 `queries_used` 透明展示到报告和前端事件流。

---

## 3. 怎么做 Citation 引用溯源并防止大模型“假引用”？

1. **分块阶段生成确定性坐标**（[rag.py `chunk_markdown_document`](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/rag.py#L168-L217)）：按 Markdown 标题分块并记录真实 1-based 起止行号，拼出唯一标识 `runbook:hikari_pool_exhausted_sop.md#L11-L16`；记忆条目则是 `memory:mem_xxx`。
2. **输出后白名单校验**（[agents.py `OpenAIIncidentAnalyzer.consult_runbooks` / `critic_review`](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/agents.py)）：拿到模型返回的 `citations` 后，只保留在真实检索结果集合 `valid_citations` 中出现过的 ID，彻底杜绝模型编造不存在的 SOP 行号。

---

## 4. 长期故障记忆（Long-Term Memory）怎么沉淀？为什么要过滤“被拒绝的操作”？

- **Java 类比**：就像给排查平台加了一张**按租户隔离的经验库表 `incident_memories`**，带唯一键 `UNIQUE(owner_id, fingerprint)`（基于故障分类 + `search_targets` 的 SHA-256 指纹）。
- **记忆生命周期闭环**：
  1. **写回门禁（只存已验证经验）**：在 [graph.py `report_node`](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/graph.py#L380-L403) 里，**只有 `approved`（人工批准）或 `skipped`（低危观察）才会写入长期记忆**；如果工程师点了 `rejected`（拒绝了 Agent 提出的错误高危方案），绝不写回记忆库——防止错误方案污染未来推荐！
  2. **幂等强化（`hit_count + 1`）**：同租户再次遇到同类故障时，PostgreSQL 用 `ON CONFLICT (owner_id, fingerprint) DO UPDATE`（SQLite 先查后更）把 `hit_count` 加 1 并刷新最新方案；
  3. **多租户隔离（`WHERE owner_id = ?`）**：`alice` 的排障经验只有 `alice` 新开会话时能通过 `search_memories` 召回，严格隔离给 `bob`（`bob` 的 `/api/v1/memories` 和 RAG 召回都看不到 `alice` 的私有经验）。

---

## 5. 为什么现在同时存在 `run_history` 和 `incident_memories` 两套记忆？

- **`run_history`（短期会话级工作记忆）**：存在 LangGraph `IncidentState` 里，生命周期跟随单个 `session_id`，用来支撑同一个故障会话里的第 2 轮、第 3 轮连续追问；
- **`incident_memories`（长期跨会话经验记忆）**：独立持久化在 SQLite / PostgreSQL 业务表里，当 `alice` 下周新建另一个排查会话时，依然能从历史经验里秒级召回上次验证有效的处置步骤。
