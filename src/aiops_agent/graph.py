from __future__ import annotations

import asyncio
import re
from typing import Annotated, Any, Protocol, TypedDict, cast

from langchain_core.messages import AIMessage, AnyMessage
from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages
from langgraph.types import StateSnapshot, interrupt
from openai import AsyncOpenAI, BadRequestError
from pydantic import BaseModel

from aiops_agent.config import AppSettings
from aiops_agent.schemas import DiagnosisResult, TriageResult

# ==============================================================================
# 1. 图状态定义（State）：所有节点共同读写的一张“任务工单”
# ==============================================================================


class IncidentState(TypedDict, total=False):
    messages: Annotated[list[AnyMessage], add_messages]
    incident_summary: str
    raw_logs: str

    # Step 1：triage_node 产出的故障分诊信息
    severity: str
    category: str
    key_symptoms: list[str]

    # Step 2：diagnose_node 产出的根因定位与建议动作
    suspected_root_cause: str
    evidence: list[str]
    remediation_plan: str
    risk_level: str
    proposed_action: str

    # Step 3：approval_node 产出的人工审批结果（仅高危动作触发）
    approval_decision: str
    approval_comment: str

    # Step 4：report_node 产出的最终处置与报告
    execution_result: str
    final_report: str


# ==============================================================================
# 2. 分析器接口与双实现（Mock 规则版 + 阿里云百炼/OpenAI 真实版）
# ==============================================================================


class IncidentAnalyzer(Protocol):
    """故障分析接口（等价 Java interface，方便在测试与无 Key 演示时替换实现）。"""

    async def triage(self, incident_summary: str, raw_logs: str) -> TriageResult: ...

    async def diagnose(
        self,
        incident_summary: str,
        raw_logs: str,
        triage: TriageResult,
    ) -> DiagnosisResult: ...

    async def aclose(self) -> None: ...


class RuleBasedMockAnalyzer:
    """零费用的确定性规则分析器：用于单元测试和 USE_MOCK_LLM=true 本地页面演示。"""

    def __init__(self, artificial_delay: float = 0.0) -> None:
        self._artificial_delay = artificial_delay

    async def triage(self, incident_summary: str, raw_logs: str) -> TriageResult:
        if self._artificial_delay > 0:
            await asyncio.sleep(self._artificial_delay)

        text = f"{incident_summary}\n{raw_logs}".lower()
        if "hikaripool" in text or "connection is not available" in text:
            return TriageResult(
                severity="P1",
                category="数据库连接池耗尽 (Database Pool Exhaustion)",
                key_symptoms=[
                    "HikariPool-1 获取连接超时 (30000ms)",
                    "存在耗时 28s+ 的慢 SQL (OrderReportService.exportDailyOrders)",
                    "活跃连接 20/20 占满且 64 个线程等待，接口返回 HTTP 503",
                ],
            )
        if "outofmemory" in text or "oom" in text:
            return TriageResult(
                severity="P0",
                category="JVM 堆内存溢出 (OutOfMemoryError)",
                key_symptoms=["JVM Heap 持续飙高", "触发 Full GC 后仍无法回收对象"],
            )
        if "deadlock" in text or "timeout" in text or "503" in text or "500" in text:
            return TriageResult(
                severity="P1",
                category="服务超时或数据库锁竞争",
                key_symptoms=["请求大量超时或返回 5xx 错误"],
            )
        return TriageResult(
            severity="P3",
            category="轻量缓存抖动 / 已自愈告警",
            key_symptoms=["缓存命中率短时波动至 85.8%", "后台预热完成后已自动恢复至 96.4%"],
        )

    async def diagnose(
        self,
        incident_summary: str,
        raw_logs: str,
        triage: TriageResult,
    ) -> DiagnosisResult:
        if self._artificial_delay > 0:
            await asyncio.sleep(self._artificial_delay)

        text = f"{incident_summary}\n{raw_logs}".lower()
        if "hikaripool" in text or "connection is not available" in text:
            return DiagnosisResult(
                suspected_root_cause=(
                    "报表导出接口 OrderReportService.exportDailyOrders 执行全表慢查询"
                    "（耗时 28.4s），长期占用 HikariCP 连接，导致主交易接口连接池打满引发 503。"
                ),
                evidence=[
                    "HikariPool-1 - Connection is not available, request timed out after 30000ms",
                    "Slow query detected (duration=28450ms): SELECT * FROM t_order_detail",
                    "Active connections=20/20, idle=0, pendingThreads=64 -> HTTP 503",
                ],
                remediation_plan=(
                    "1) 立即熔断/限流 `/api/orders/export` 报表导出接口，释放连接池；\n"
                    "2) 终止阻塞时间超过 20s 的数据库慢查询会话；\n"
                    "3) 后续为 t_order_detail(create_time, status) 补充联合索引并读写分离。"
                ),
                risk_level="high",
                proposed_action=(
                    "kill_slow_queries_and_rate_limit(service='order-service', max_qps=5)"
                ),
            )
        if triage.severity in {"P0", "P1"}:
            return DiagnosisResult(
                suspected_root_cause="核心链路资源耗尽或下游依赖持续阻塞，需要人工介入止血。",
                evidence=[line.strip() for line in raw_logs.splitlines()[:3] if line.strip()],
                remediation_plan="建议先保留堆快照/线程栈，再重启异常实例并临时限流。",
                risk_level="high",
                proposed_action="restart_unhealthy_pod_and_enable_fallback(service='core-api')",
            )
        return DiagnosisResult(
            suspected_root_cause=(
                "Redis 热点 SKU 缓存短暂过期引起轻度回源，后台预热任务已自动恢复。"
            ),
            evidence=[line.strip() for line in raw_logs.splitlines()[:3] if line.strip()],
            remediation_plan="无需高危变更，建议持续观察 15 分钟并增加热点 Key 随机过期抖动。",
            risk_level="low",
            proposed_action="observe_only(duration='15m')",
        )

    async def aclose(self) -> None:
        return None


_JSON_FENCE_RE = re.compile(r"^```(?:json)?\s*|\s*```$", re.IGNORECASE)


def _strip_json_fences(raw: str) -> str:
    return _JSON_FENCE_RE.sub("", raw.strip()).strip()


class OpenAIIncidentAnalyzer:
    """基于官方 AsyncOpenAI SDK 的真实大模型分析器（兼容阿里云百炼 / DeepSeek / Qwen）。"""

    def __init__(self, settings: AppSettings) -> None:
        self._model = settings.llm_model
        self._supports_json_object = True
        self._client = AsyncOpenAI(
            api_key=settings.llm_api_key.get_secret_value() or "missing-api-key",
            base_url=settings.llm_base_url,
            timeout=settings.llm_timeout_seconds,
            max_retries=2,
        )

    async def _ask_structured[T: BaseModel](
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        schema_cls: type[T],
    ) -> T:
        kwargs: dict[str, Any] = {
            "model": self._model,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            "temperature": 0.1,
        }
        if self._supports_json_object:
            kwargs["response_format"] = {"type": "json_object"}

        try:
            resp = await self._client.chat.completions.create(**kwargs)
        except BadRequestError as exc:
            if self._supports_json_object and "response_format" in str(exc):
                self._supports_json_object = False
                kwargs.pop("response_format", None)
                resp = await self._client.chat.completions.create(**kwargs)
            else:
                raise

        content = resp.choices[0].message.content or "{}"
        cleaned = _strip_json_fences(content)
        return schema_cls.model_validate_json(cleaned)

    async def triage(self, incident_summary: str, raw_logs: str) -> TriageResult:
        system_prompt = (
            "你是一名资深 AIOps 故障分诊专家。请根据故障描述和日志提取结构化分诊结果，"
            "严格只输出合法 JSON，不要包含 Markdown 代码块或多余解释。\n"
            "JSON 字段要求：\n"
            '- "severity": 只能是 "P0" | "P1" | "P2" | "P3"\n'
            '- "category": 故障类别短语（中文）\n'
            '- "key_symptoms": 2~4 条关键异常现象列表（字符串数组）'
        )
        user_prompt = f"故障摘要：\n{incident_summary}\n\n原始日志：\n{raw_logs[:8000]}"
        return await self._ask_structured(
            system_prompt=system_prompt,
            user_prompt=user_prompt,
            schema_cls=TriageResult,
        )

    async def diagnose(
        self,
        incident_summary: str,
        raw_logs: str,
        triage: TriageResult,
    ) -> DiagnosisResult:
        system_prompt = (
            "你是一名资深后端故障根因分析专家。结合分诊结果与日志，给出根因和修复方案，"
            "严格只输出合法 JSON，不要包含 Markdown 代码块或多余解释。\n"
            "JSON 字段要求：\n"
            '- "suspected_root_cause": 根因定位结论（中文）\n'
            '- "evidence": 引用的日志证据列表（字符串数组）\n'
            '- "remediation_plan": 分步骤处置方案（中文）\n'
            '- "risk_level": 若建议限流/重启/杀慢查询/回滚等线上变更填 "high"，仅需观察填 "low"\n'
            '- "proposed_action": 一行拟执行的动作标识（如 kill_slow_queries(...) 或 observe_only）'
        )
        user_prompt = (
            f"故障摘要：\n{incident_summary}\n\n"
            f"分诊结果：severity={triage.severity}, category={triage.category}, "
            f"symptoms={triage.key_symptoms}\n\n"
            f"原始日志：\n{raw_logs[:8000]}"
        )
        return await self._ask_structured(
            system_prompt=system_prompt,
            user_prompt=user_prompt,
            schema_cls=DiagnosisResult,
        )

    async def aclose(self) -> None:
        await self._client.close()


# ==============================================================================
# 3. 构建 LangGraph 状态图（包含条件路由 + Human-in-the-Loop 审批中断）
# ==============================================================================


def build_incident_graph(
    analyzer: IncidentAnalyzer,
    checkpointer: BaseCheckpointSaver[Any],
):
    """构建 Phase 1 故障排查状态机并挂载 Checkpointer。

    流转路径：
      START -> triage_node -> diagnose_node
        ├─ risk_level == "high" -> approval_node (触发 interrupt 挂起等人工) -> report_node -> END
        └─ risk_level == "low"  ---------------------------------------------> report_node -> END
    """

    async def triage_node(state: IncidentState) -> dict[str, Any]:
        summary = state.get("incident_summary", "")
        logs = state.get("raw_logs", "")
        result = await analyzer.triage(summary, logs)
        trace = AIMessage(content=f"[Triage] {result.severity} | {result.category}")
        return {
            "messages": [trace],
            "severity": result.severity,
            "category": result.category,
            "key_symptoms": result.key_symptoms,
        }

    async def diagnose_node(state: IncidentState) -> dict[str, Any]:
        triage = TriageResult(
            severity=cast(Any, state.get("severity", "P2")),
            category=state.get("category", "未知故障"),
            key_symptoms=state.get("key_symptoms", []),
        )
        result = await analyzer.diagnose(
            state.get("incident_summary", ""),
            state.get("raw_logs", ""),
            triage,
        )
        trace = AIMessage(
            content=f"[Diagnose] risk={result.risk_level} | action={result.proposed_action}"
        )
        return {
            "messages": [trace],
            "suspected_root_cause": result.suspected_root_cause,
            "evidence": result.evidence,
            "remediation_plan": result.remediation_plan,
            "risk_level": result.risk_level,
            "proposed_action": result.proposed_action,
        }

    def _route_after_diagnose(state: IncidentState) -> str:
        return "approval_node" if state.get("risk_level") == "high" else "report_node"

    async def approval_node(state: IncidentState) -> dict[str, Any]:
        # 注意八股考点：当 Command(resume=...) 恢复执行时，LangGraph 会从本节点第一行重新执行，
        # 因此在 interrupt() 调用之前绝不要写发邮件、改数据库等不可重复的副作用代码！
        human_reply = interrupt(
            {
                "proposed_action": state.get("proposed_action", ""),
                "risk_level": state.get("risk_level", "high"),
                "remediation_plan": state.get("remediation_plan", ""),
                "suspected_root_cause": state.get("suspected_root_cause", ""),
            }
        )
        if isinstance(human_reply, dict):
            decision = str(human_reply.get("decision", "rejected"))
            comment = str(human_reply.get("comment", ""))
        else:
            decision = "approved" if str(human_reply).lower() == "approved" else "rejected"
            comment = ""

        trace = AIMessage(content=f"[Approval] decision={decision} | comment={comment or '无'}")
        return {
            "messages": [trace],
            "approval_decision": decision,
            "approval_comment": comment,
        }

    async def report_node(state: IncidentState) -> dict[str, Any]:
        risk = state.get("risk_level", "low")
        decision = state.get("approval_decision", "")
        comment = state.get("approval_comment", "")
        action = state.get("proposed_action", "")

        if risk == "low":
            exec_result = f"低风险故障，跳过高危变更审批，已记录动作：{action}。"
        elif decision == "approved":
            exec_result = (
                f"值班工程师已批准（备注：{comment or '无'}），"
                f"已模拟执行止血动作：{action}。"
            )
        else:
            exec_result = (
                f"值班工程师已拒绝执行高危动作（备注：{comment or '无'}），"
                f"未对线上做任何变更（原拟定动作：{action}）。"
            )

        evidence_lines = "\n".join(f"- `{item}`" for item in state.get("evidence", []))
        symptom_lines = "\n".join(f"- {item}" for item in state.get("key_symptoms", []))
        report = (
            f"## 故障根因分析报告\n\n"
            f"- **故障摘要**：{state.get('incident_summary', '')}\n"
            f"- **严重程度 / 分类**：{state.get('severity', '')} / {state.get('category', '')}\n"
            f"- **风险定级**：{risk}\n\n"
            f"### 关键异常现象\n{symptom_lines or '- (无)'}\n\n"
            f"### 根因定位\n{state.get('suspected_root_cause', '')}\n\n"
            f"### 日志证据\n{evidence_lines or '- (无)'}\n\n"
            f"### 处置方案\n{state.get('remediation_plan', '')}\n\n"
            f"### 最终执行结论\n{exec_result}\n"
        )
        return {
            "messages": [AIMessage(content="[Report] 故障分析报告已生成。")],
            "execution_result": exec_result,
            "final_report": report,
        }

    workflow = StateGraph(IncidentState)
    workflow.add_node("triage_node", triage_node)
    workflow.add_node("diagnose_node", diagnose_node)
    workflow.add_node("approval_node", approval_node)
    workflow.add_node("report_node", report_node)

    workflow.add_edge(START, "triage_node")
    workflow.add_edge("triage_node", "diagnose_node")
    workflow.add_conditional_edges(
        "diagnose_node",
        _route_after_diagnose,
        {"approval_node": "approval_node", "report_node": "report_node"},
    )
    workflow.add_edge("approval_node", "report_node")
    workflow.add_edge("report_node", END)

    return workflow.compile(checkpointer=checkpointer)


def make_thread_config(session_id: str) -> RunnableConfig:
    """将 session_id 映射为 LangGraph 的 thread_id，实现按会话隔离存盘。"""
    return cast(RunnableConfig, {"configurable": {"thread_id": session_id}})


def extract_pending_interrupt(snapshot: StateSnapshot) -> dict[str, Any] | None:
    """从 LangGraph 状态快照中提取尚未处理的 interrupt() 审批载荷。"""
    for task in getattr(snapshot, "tasks", ()) or ():
        interrupts = getattr(task, "interrupts", ()) or ()
        if interrupts:
            value = interrupts[0].value
            return value if isinstance(value, dict) else {"value": value}
    return None
