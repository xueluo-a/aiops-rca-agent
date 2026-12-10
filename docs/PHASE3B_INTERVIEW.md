# Phase 3B 面试八股速记卡（安全日志分析沙箱）

> 定位：面向 **Agent 应用 / AI 后端实习** 面试，全部结合本仓库 [sandbox.py](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/sandbox.py)、[graph.py](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/graph.py)、[agents.py](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/agents.py) 真实源码，并用基础 Java 概念类比。

---

## 1. 已经有智能截断 `smart_truncate_logs` 了，为什么还要加“安全日志分析沙箱”？

- **原因 1：截断一定会丢全局统计数字**。
  - 一份 20,000 行的生产日志，按 8000 字符截断后只剩几十行采样；大模型看不到被省掉的 19,900 行里到底有几个 `ERROR`、哪一分钟爆得最猛、慢 SQL 的 `p95` 耗时是多少。
- **原因 2：大模型天生不擅长精确计数**。
  - 让 LLM 自己数“有多少个 HTTP 503”很容易数错幻觉；而让沙箱里确定性的 Python 脚本跑一遍全量日志，**统计数字 100% 精确、Token 消耗几乎为零**。
- **架构配合**（见 [graph.py `log_agent_node`](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/graph.py#L195-L215)）：
  - 全量 `raw_logs` 通过 `stdin` 喂给沙箱算出 `LogSandboxStats`（总行数、级别分布、峰值分钟、Top 异常、`max/p95` 慢耗时），再把**截断后的高信号日志样本 + 沙箱精确统计 JSON** 一起交给人或大模型分析。

---

## 2. 沙箱为什么不能直接 `exec()`？你们做了哪 4 层纵深防御？

直接把模型生成或动态执行的脚本丢进当前进程 `exec()`，等于把服务器 Root 权限拱手让人。我们在 [sandbox.py](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/sandbox.py) 里设计了 **4 层纵深防御（Defense-in-Depth）**：

1. **第 1 层：AST 抽象语法树静态白名单（跑之前先安检）**（`validate_sandbox_script`）
   - 只允许导入 `collections`、`csv`、`datetime`、`json`、`math`、`re`、`statistics`、`sys`；像 `os`、`subprocess`、`socket`、`urllib` 一概拒签；
   - 封杀 `eval`、`exec`、`open`、`getattr`、`__import__` 等高危内建函数；
   - 拦截一切双下划线属性访问（`.__class__`、`.__subclasses__`），堵死经典的 Python 沙箱原型链逃逸。
2. **第 2 层：最小权限环境变量清洗（防窃取 Key）**（`_build_scrubbed_env`）
   - 子进程启动时**绝不继承宿主机 `os.environ`**，只保留 `PYTHONUTF8=1` 等 3 个编码变量，把 `LLM_API_KEY`、`DATABASE_URL`、`REDIS_URL` 全部剥干净；就算脚本侥幸看到环境变量，里面也是空的。
3. **第 3 层：时间、输出双上限 + 孤立目录**（`_run_subprocess_sandbox`）
   - 强制 `python -I`（隔离模式，屏蔽用户目录三方库），工作目录切到一次性 `TemporaryDirectory`，超过 `LOG_SANDBOX_TIMEOUT_SECONDS` 强杀，标准输出超出 `LOG_SANDBOX_MAX_OUTPUT_CHARS` 强制截断防打爆内存。
4. **第 4 层：Docker 容器级硬件/内核隔离**（`DockerLogSandbox.build_docker_command`）
   - 生产部署打开 `LOG_SANDBOX_BACKEND=docker`，拉起容器必带全套加固参数：
     - `--network=none`（彻底断网，防数据外传）；
     - `--read-only`（只读根文件系统）+ `--tmpfs /tmp:rw,noexec,nosuid,size=16m`；
     - `--cap-drop=ALL` + `--security-opt=no-new-privileges`（剥夺全部内核权限，禁止提权）；
     - `--memory=256m`、`--cpus=0.5`、`--pids-limit=64`（防止死循环或 `fork` 炸弹拖垮宿主机）。

---

## 3. Docker 超时为什么会留“僵尸容器”？你们怎么防？

- **坑点**：Python `subprocess.run(..., timeout=5)` 超时后，只是把宿主机侧的 `docker run` 客户端 CLI 进程杀掉了，**Docker Daemon 里运行中的那个容器本身不会自动停**，久而久之变成耗光 CPU/内存的僵尸容器！
- **解法**（见 [sandbox.py `DockerLogSandbox`](file:///c:/Users/86151/PycharmProjects/aiops-rca-agent/src/aiops_agent/sandbox.py#L319-L368)）：
  - 启动容器前生成一个唯一名字 `--name aiops-sbx-<hex>`；
  - 一旦捕获 `subprocess.TimeoutExpired`，立刻触发回调 `on_timeout` 执行 `docker rm -f <container_name>`，连带清理内核里的容器实例。

---

## 4. 为什么这里不用 `asyncio.create_subprocess_exec`，而用 `asyncio.to_thread(subprocess.run)`？

- 前面 Phase 2A/2B 踩过 Windows 坑：接 PostgreSQL 时主事件循环是 `SelectorEventLoop`，它不支持 `asyncio.create_subprocess_exec`；
- 在工具沙箱里执行的是短平快的脚本（一次跑完返回结果），直接通过 `asyncio.to_thread(subprocess.run, ...)` 放到线程池运行，**既不阻塞 FastAPI 异步循环，又天然兼容 Windows `SelectorEventLoop` / `ProactorEventLoop` 和 Linux**，零跨平台黑魔法。
