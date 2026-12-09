# Phase 2B 面试八股速记卡（Multi-Agent 并行协同 + Code MCP）

> 定位：面向 **Agent 应用 / AI 后端实习** 面试，全部结合本仓库真实实现（`mcp_server.py`、`mcp_client.py`、`agents.py`、`graph.py`）并用基础 Java 概念类比。

---

## 1. 为什么要把 `mini-research-agent` 封装成独立 MCP Server，而不是直接 `import`？

- **Java 类比**：就像微服务里“日志分析服务”不去直接 `new` 另一个工程里的工具类，而是定义统一标准接口（类似 Feign / gRPC），把源码检索作为独立能力暴露出来。
- **工程收益**：
  1. **权限与安全边界物理隔离**：MCP Server 运行在独立子进程，只拿到目标代码仓库路径并强制走 `WorkspaceGuard`（路径穿越拦截 + `.env`/密钥文件过滤）；主 Agent 即使提示词被注入，也只能通过这 4 个只读工具按规矩提问。
  2. **热插拔与跨项目复用**：今天是 `mini-research-agent` 查本地 Java 仓库，明天换成团队统一的 GitLab MCP Server，只要协议还是 MCP，主图 `Code Agent` 代码几乎不用改。
  3. **优雅降级**：配置 `CODE_MCP_ENABLED=false` 时直接注入 `NullCodeInspector`，图照样跑通，结论自动标为 `log_only`。

---

## 2. MCP `stdio` 和 `Streamable HTTP` 两种传输模式怎么选？开发中有哪些坑？

- **对比**：
  - `stdio`：父进程拉起子进程，通过标准输入 `stdin` / 标准输出 `stdout` 互传 JSON-RPC 2.0 换行消息。零端口冲突、零鉴权配置、随父进程同生共死，最适合**本机随主进程拉起的本地工具箱**。
  - `Streamable HTTP`：独立部署的 HTTP 长服务（配合 SSE / HTTP POST），适合**跨机器共享、多人共用的远程工具网关**（例如第 3 期或公司内网共用代码检索服务）。
- **本项目踩过的 2 个真实坑**：
  1. **stdout 污染坑**：`stdio` 模式下 `stdout` 专用于发 JSON-RPC 报文，哪怕写错一行 `print("debug")` 都会让客户端 JSON 解析崩溃，因此 `mcp_server.py` 把日志流全部重定向到 `sys.stderr`。
  2. **Windows 事件循环冲突坑**：`psycopg` 异步模式在 Windows 上强制要求 `SelectorEventLoop`，但 `SelectorEventLoop` 调用 `asyncio.create_subprocess_exec` 拉起 MCP 子进程会直接抛 `NotImplementedError`。我们在 `mcp_client.py` 中实现了 `_ThreadedProactorRunner` 后台线程运行 `ProactorEventLoop`，通过 `run_coroutine_threadsafe` 桥接调用，从而让 PostgreSQL 连接池与 MCP `stdio` 在 Windows 上和平共存。

---

## 3. LangGraph 并行 Fan-Out / Fan-In 为什么会报 `InvalidUpdateError`？你们怎么解决？

- **原理类比**：想象 `IncidentState` 是一张多线程共用的 `Map` 工单。`Supervisor` 派发后，`log_agent_node` 与 `code_agent_node` 同一轮并行跑完交卷。
- **踩坑原因**：如果两个并行节点在返回值里都写了同一个没有合并规则（Reducer）的普通字段（比如普通 `int`/`dict`），LangGraph 汇合时会发现同一帧出现两个写请求、不知道覆盖谁，直接抛 `InvalidUpdateError`。
- **本项目双保险解法**（见 [graph.py](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/graph.py) 与 [context.py](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/context.py)）：
  1. **结果字段彻底正交**：`log_agent_node` 只写 `log_findings`，`code_agent_node` 只写 `code_findings`，绝不碰 `log_truncated` 等无关标量；
  2. **共享累加字段配 Reducer**：`messages` 用 `add_messages`，`run_token_usage` 配自定义 `reduce_usage_dicts`（自动把并行双方消费的 Token 求和；新一轮启动传 `"__reset__": 1` 时直接覆盖清零，避免多轮追问累加脏账）。

---

## 4. Subagent 上下文隔离（Context Isolation）是怎么落地的？

- **痛点**：如果让全局对话 `IncidentState["messages"]` 记录 `Code Agent` 调 `grep_search`、`read_file` 返回的几百行源码原文，不仅下一轮 Token 暴涨，还会干扰 `Critic` 与 `Supervisor` 的注意力。
- **解法**（见 [agents.py](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/agents.py) `inspect_code`）：
  - `Code Agent` 内部自己维护局部变量 `sub_messages: list[dict]` 跑工具循环（最多 `CODE_MCP_MAX_CALLS=4` 次）；
  - 循环结束后提炼出精简结构化 `CodeFindings`（仅保留调用清单 + 关键 `文件:行号` 证据 + 一句话结论）回写主图 `code_findings`，中间几百行搜索结果随着局部列表销毁而释放。

---

## 5. 为什么要在汇总前加一个 `Critic Agent`？它如何反幻觉？

- **单 Agent 的盲区**：只看日志时，模型只能“猜”慢 SQL 是不是长事务没释放连接；或者在没查到代码时硬编一个类和方法名糊弄人。
- **`Critic` 的裁决职责**：
  1. **交叉印证**：把日志堆栈 `LogFindings` 与源码证据 `CodeFindings` 对表；只有双方都给出实锤（例如日志报 `exportDailyOrders` 28s 慢查询 + 代码里确实看到 `@Transactional` 包裹全表 `SELECT *`），才标 `verification_status="corroborated"`；
  2. **诚实降级**：未开 MCP 明确标 `log_only`，开了 MCP 却没检索到直接代码证据标 `needs_more_evidence`，杜绝“没看源码却假装看过了”的幻觉；
  3. **风险分级串联 HITL**：裁决完给出 `risk_level="high"|"low"`，高危动作依然进入 `approval_node` 触发 `interrupt()` 挂起等待值班工程师确认。
