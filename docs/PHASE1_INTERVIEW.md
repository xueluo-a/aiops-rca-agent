# 第 1 期面试“八股文”速记手册（AIOps 故障排查 MVP）

> 每道题按 **【30 秒背诵版八股】→【大白话 / 基础 Java 类比】→【本项目对应源码】→【面试官连环追问】** 编排。
> 目标：让你一边理解第 1 期这 6 个文件，一边把 AI 后端高频八股背到条件反射。

---

### 八股 1：AI 对话为什么几乎全用 SSE，而不用普通 HTTP 或 WebSocket？

* **【30 秒背诵版】**：
  普通 HTTP 要等全部结果生成完才返回，大模型耗时几十秒会导致用户白屏和网关超时；WebSocket 虽然支持双向全双工，但状态维护复杂、对重连/负载均衡不够友好，且绝大多数 AI 对话是“用户发一次请求，服务端连续推几十次结果”的**单向流**。**SSE（Server-Sent Events）基于纯 HTTP 长连接，天然单向流式推送、协议轻量、配合 HTTP/2 复用极佳**，需要人工审批或追问时再另发一次 POST 即可，工程性价比最高。
* **【Java 类比】**：普通 Spring Boot `Controller` 返回 JSON 是“等整桌菜炒齐一次性端上来”；SSE 就是“HTTP 连接保持不挂，每炒好一道菜推一行 `event: xxx\ndata: {...}\n\n` 出来”。
* **【本项目源码】**：[api.py](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/api.py) 里的 `_format_sse()` 和 `StreamingResponse(..., media_type="text/event-stream")`。
* **【连环追问】**：*“线上 Nginx 代理 SSE 时经常发现前端半天收不到字，最后一次性全吐出来，为什么？怎么修？”*
  * **答**：Nginx 默认会开启代理缓冲（攒够一定字节才发给浏览器）。必须在响应头加 **`X-Accel-Buffering: no`** 和 `Cache-Control: no-cache`（本项目 `api.py` 已经加上了）。

---

### 八股 2：LangGraph 和原生 `for` 循环、LangChain 有什么区别？State / Node / Edge / Reducer 分别是什么？

* **【30 秒背诵版】**：
  * **原生 `for` 循环**适合单 Agent 简单自由探索，但一旦出现多步骤状态落盘、人工审批挂起、分支路由，手写状态机样板代码很重；
  * **LangChain** 偏向线性链式封装，早期黑盒过重、难定制状态回溯；
  * **LangGraph** 是显式有向图状态机，把系统拆成 **State（全局共享工单）、Node（只管读写工单的步骤函数）、Edge（决定下一步去哪的连线）**，并原生支持 **Checkpointer 存盘与 `interrupt()` 挂起恢复**。本项目在节点内部直接调官方 `AsyncOpenAI` SDK，既享受了 LangGraph 的状态机与存盘能力，又避免了重封装黑盒。
* **【Java 类比】**：
  * `State`（`IncidentState`）= **贯穿整个审批流程的表单对象（DTO）**；
  * `Node`（`triage_node` 等）= **每个处理环节的 Service 方法**（只返回自己修改的那几个字段，框架自动合并进 `State`）；
  * `add_messages` Reducer = **特殊合并规则**（普通字段新值覆盖旧值；标了 `add_messages` 的列表则是“把新消息追加到旧消息后面”，而不是整表覆盖）。
* **【本项目源码】**：[graph.py](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/graph.py) 里的 `IncidentState` 和 `build_incident_graph()`。
* **【连环追问】**：*“为什么节点返回值只写 `return {'severity': 'P1'}`，不用把整个 `state` 全返回一遍？”*
  * **答**：LangGraph 采用局部状态增量更新（Partial Update），只传变化的键，配合 Reducer 自动合并，减少误覆盖风险。

---

### 八股 3：多用户场景下，“会话隔离”具体要防哪两件事？你们怎么做的？

* **【30 秒背诵版】**：
  一防**上下文与身份串号（越权泄露）**：推理引擎必须做成**无状态**的，每次请求通过 `thread_id`（即 `session_id`）从数据库加载对应上下文；同时所有读写/执行接口必须校验**会话 `owner_id == 当前登录用户`**，否则返回 `403 Forbidden`。
  二防**同会话并发写乱（状态竞态）**：同一会话同一时刻只允许一个请求在跑，否则两路消息交错追加会把 `tool_calls` 配对搞乱。
* **【Java 类比】**：就像你写“我的订单”接口，不能只按 `orderId` 查完就返回，必须校验 `order.getUserId().equals(currentUserId)`，防水平越权（IDOR）。
* **【本项目源码】**：[sessions.py](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/sessions.py) 里的 `get_owned_session()`、`list_sessions()`，以及 [graph.py](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/graph.py) 里的 `make_thread_config(session_id)`。
* **【连环追问】**：*“如果只把 LangGraph 的 `thread_id` 设成 `session_id`，能防住用户 B 偷看用户 A 的会话吗？”*
  * **答**：**不能！** 只要用户 B 猜到或拿到 `session_id`，只靠 `thread_id` 一样能读出状态。必须在业务层维护一张带 `owner_id` 的会话元数据表（如本项目的 `sessions` 表）做强鉴权。

---

### 八股 4：同一个用户手抖连点两次“发送”，怎么防止把会话状态写坏？

* **【30 秒背诵版】**：
  为每个 `session_id` 加一把**非阻塞互斥锁**。第 2 个请求进来时，如果发现锁已经被占用，不排队死等（否则会造成重复调大模型烧钱、甚至等超时），而是**直接快速失败返回 `HTTP 409 Conflict`**。
  另外，**加锁和状态校验必须放在 `StreamingResponse` 返回之前**；一旦进入流式生成器内部再报错，HTTP 状态码已经发出 `200 OK`，客户端就收不到 `409` 了。锁的释放放在流式生成器的 **`finally` 块**中，确保断连或异常时不会死锁。
* **【Java 类比】**：等价于给同一个 `sessionId` 抢一把 `ReentrantLock.tryLock()`，抢不到立刻抛冲突，抢到了在 `finally` 里 `unlock()`。
* **【本项目源码】**：[sessions.py](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/sessions.py) 里的 `try_acquire_lock()` 和 [api.py](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/api.py) 里的 `run_incident_stream()`。
* **【连环追问】**：*“单机 `asyncio.Lock` 在分布式多台机器部署时会失效，怎么升级？”*
  * **答**：把内存 `dict[str, asyncio.Lock]` 换成 **Redis 分布式锁**（`SET lock:session:{id} {token} NX EX 120` 抢锁，释放时用 Lua 脚本比对 `token` 防误删他人锁），并在长任务期间配合看门狗续期或合理的超时兜底。

---

### 八股 5：LangGraph Checkpointer（存盘器）存了什么？为什么重启服务不丢进度？SQLite 和 PostgreSQL 怎么选？

* **【30 秒背诵版】**：
  开启 Checkpointer 后，LangGraph 在**每走完一个 Node（Super-step）** 时，会自动把当前完整 `State`、下一步要执行的节点名、挂起的 `interrupt` 信息，按 `thread_id` 持久化存进数据库。
  即使后端进程被杀掉重启，新进程只要连着同一个数据库并传入相同的 `thread_id`，就能通过 `aget_state()` 精确恢复出挂起前的现场并继续往下跑。
  * **SQLite (`AsyncSqliteSaver`)**：零依赖本地单文件，适合单机开发、演示与轻量持久化；缺点是高并发写入时容易锁库（`database is locked`），不支持多实例共享；
  * **PostgreSQL (`AsyncPostgresSaver`)**：生产级首选，支持连接池并发写和多实例无状态横向扩展，还能和业务表、`pgvector` 向量检索放在同一个库里。
* **【本项目源码】**：[checkpointer.py](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/checkpointer.py) 里的工厂函数 `open_checkpointer()`。

---

### 八股 6：Human-in-the-Loop（HITL）人工审批 `interrupt()` 暂停时，服务器有没有一直占着线程或 HTTP 连接？

* **【30 秒背诵版】**：
  **绝对没有！**（这是面试最爱考的核心误区）。
  当节点内部执行到 `interrupt(payload)` 时，LangGraph 会立刻把当前状态和载荷写进 Checkpointer 数据库，然后**干净地结束本次图执行、释放 HTTP 连接和协程内存**。
  等几分钟甚至几小时后运维点“同意”，前端发一个新请求携带 `Command(resume=...)`；LangGraph 从数据库重新加载上次的 Checkpoint，**从 `approval_node` 的第一行重新执行该节点**，这一次 `interrupt()` 不再暂停，而是直接把前端传来的 `resume` 值作为返回值交给后续代码！
* **【致命坑点（必答加分！）】**：
  正因为恢复时**会从该节点第一行重新跑一遍**，所以 **`interrupt()` 调用之前千万不能放发邮件、扣款、改数据库等不可重复的副作用操作**——否则恢复审批时会把那些动作又执行一遍！如果非要有前置动作，必须拆到上一个独立节点里做完。
* **【本项目源码】**：[graph.py](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/graph.py) 里的 `approval_node` 与 [api.py](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/api.py) 里的 `approve_incident_stream()`。

---

### 八股 7：如果服务器在任务跑了一半时突然断电/被强杀，数据库里留着一条状态永远是 `running` 的“僵尸会话”怎么办？

* **【30 秒背诵版】**：
  进程突然被 `kill -9` 时，`finally` 块来不及执行，数据库里会留下状态一直卡在 `running` 的脏记录。
  解法是**启动自愈 + 超时兜底**：
  1. 单实例重启时，在 `SessionManager.initialize()` 里把遗留的 `status = 'running'` 批量修正为 `failed`（同时**绝不碰 `awaiting_approval`**，保证人工审批重启后照常恢复）；
  2. 多实例生产环境则通过“心跳时间戳 / 任务最大租约超时”把超时未更新心跳的 `running` 标记为失败。
* **【本项目源码】**：[sessions.py](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/sessions.py) 里的 `SessionManager.initialize()`。

---

### 八股 8：第 1 期已经做了持久化 Checkpoint，为什么第 2 期还要加 Redis Streams 做“断线续流（Resumable Stream）”？

* **【30 秒背诵版】**：
  这是两件不同的事：
  * **LangGraph Checkpointer** 保证的是“**每个节点跑完后**，状态存盘不丢”；
  * **但某个节点内部可能正在跑 60 秒的流式输出或工具调用**！在当前第 1 期写法里，图执行是挂在当前 HTTP `StreamingResponse` 协程里的：如果用户中途刷新页面、或者手机进电梯断网 5 秒，**SSE 连接一断，正在吐字的过程就会被中止或丢失中间帧**。
  * **第 2 期解法（生产者-消费者解耦）**：把图执行放到后台独立 Worker 跑，它把产出的每一个 SSE 事件带自增序号 `seq_id` 写入 **Redis Stream**；前端连接 `GET /runs/{id}/events?after_seq=N` 来读流。断网重连后只要带上上次收到的 `seq_id`，就能从 Redis Stream 补齐错过的帧并无缝衔接实时流！
