from __future__ import annotations

import re
from typing import Annotated, Any, TypedDict, cast

from langchain_core.messages import AIMessage, AnyMessage
from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages
from langgraph.types import StateSnapshot, interrupt

from aiops_agent.agents import (
    IncidentAnalyzer,
    OpenAIIncidentAnalyzer,
    RuleBasedMockAnalyzer,
    cast_triage,
    wrap_untrusted_block,
)
from aiops_agent.context import (
    format_history_context,
    reduce_usage_dicts,
    smart_truncate_logs,
)
from aiops_agent.mcp_client import CodeInspector, NullCodeInspector
from aiops_agent.memory import IncidentMemoryStore, build_incident_fingerprint
from aiops_agent.rag import RunbookKnowledgeBase
from aiops_agent.sandbox import LogSandbox, NullLogSandbox
from aiops_agent.schemas import (
    CodeFindings,
    IncidentMemoryRecord,
    LogFindings,
    RetrievedChunk,
    RiskLevel,
    RoundSummary,
    RunbookFindings,
)

__all__ = [
    "IncidentAnalyzer",
    "IncidentState",
    "OpenAIIncidentAnalyzer",
    "RuleBasedMockAnalyzer",
    "build_incident_graph",
    "enforce_effective_risk",
    "extract_pending_interrupt",
    "make_thread_config",
    "requires_human_approval",
    "wrap_untrusted_block",
]

_SAFE_OBSERVE_ACTION_RE = re.compile(r"^observe_only(?:\([^();|&`$\r\n]*\))?$", re.IGNORECASE)
_CRITICAL_SEVERITIES = frozenset({"P0", "P1"})


def enforce_effective_risk(
    *,
    severity: str,
    llm_risk_level: str,
    proposed_action: str,
) -> RiskLevel:
    """Fail-Closed 确定性审批护栏：绝不轻信大模型单方面判定的 low 风险。"""
    if llm_risk_level != "low":
        return "high"
    if severity in _CRITICAL_SEVERITIES:
        return "high"
    if not _SAFE_OBSERVE_ACTION_RE.match(proposed_action.strip()):
        return "high"
    return "low"


def requires_human_approval(state: IncidentState) -> bool:
    """基于状态字段执行二次 Fail-Closed 检查，决定是否强制进入人工审批。"""
    return (
        enforce_effective_risk(
            severity=str(state.get("severity", "P2")),
            llm_risk_level=str(state.get("risk_level", "high")),
            proposed_action=str(state.get("proposed_action", "")),
        )
        == "high"
    )


# ==============================================================================
# 1. 图状态定义（State）：并行节点共享字段必须配 Reducer，独享字段互不写冲突
# ==============================================================================


class IncidentState(TypedDict, total=False):
    messages: Annotated[list[AnyMessage], add_messages]
    owner_id: str
    incident_summary: str
    raw_logs: str
    log_truncated: bool

    # Step 1：supervisor_node 产出的故障分诊与并行分工计划
    severity: str
    category: str
    key_symptoms: list[str]
    investigation_plan: str
    search_targets: list[str]

    # Step 2 (三路并行 Fan-Out)：log_agent_node / code_agent_node / runbook_agent_node
    log_findings: dict[str, Any]
    code_findings: dict[str, Any]
    runbook_findings: dict[str, Any]

    # Step 3 (汇聚 Fan-In)：critic_node 交叉验证产出的最终根因、置信状态与溯源引用
    suspected_root_cause: str
    evidence: list[str]
    remediation_plan: str
    risk_level: str
    proposed_action: str
    verification_status: str
    critic_notes: str
    citations: list[str]

    # Step 4：approval_node 产出的人工审批结果（仅高危动作触发）
    approval_decision: str
    approval_comment: str

    # Step 5：report_node 产出的最终处置、报告与长期记忆回流 ID
    execution_result: str
    final_report: str
    saved_memory_id: str

    # 跨轮追问历史与并发安全的 Token 统计
    run_history: list[dict[str, Any]]
    run_token_usage: Annotated[dict[str, int], reduce_usage_dicts]


# ==============================================================================
# 2. 构建 Phase 2B Multi-Agent 并行协同图 + Code MCP + HITL Checkpointer
# ==============================================================================


def build_incident_graph(
    analyzer: IncidentAnalyzer,
    checkpointer: BaseCheckpointSaver[Any],
    *,
    code_inspector: CodeInspector | None = None,
    runbook_kb: RunbookKnowledgeBase | None = None,
    memory_store: IncidentMemoryStore | None = None,
    log_sandbox: LogSandbox | None = None,
    log_budget_chars: int = 8_000,
    log_error_context_lines: int = 2,
    max_history_rounds: int = 3,
    code_mcp_max_calls: int = 4,
    rag_top_k: int = 3,
    rag_rewrite_threshold: float = 0.35,
):
    """构建 Phase 3B 三路并行 + 安全沙箱状态机并挂载 Checkpointer。

    流转路径：
      START -> supervisor_node
        ├──(并行 Fan-Out)──> log_agent_node (含安全沙箱全量统计) ──┐
        ├──(并行 Fan-Out)──> code_agent_node (Code MCP)         ──┼──(Fan-In)──> critic_node
        └──(并行 Fan-Out)──> runbook_agent_node (Agentic RAG)  ──┘
          ├─ risk_level == "high" -> approval_node (interrupt) -> report_node (含记忆回流) -> END
          └─ risk_level == "low"  ------------------------------> report_node (含记忆回流) -> END
    """
    inspector = code_inspector or NullCodeInspector()
    active_sandbox = log_sandbox or NullLogSandbox()

    async def supervisor_node(state: IncidentState) -> dict[str, Any]:
        summary = state.get("incident_summary", "")
        raw_logs = state.get("raw_logs", "")
        prepared_logs, truncated = smart_truncate_logs(
            raw_logs,
            log_budget_chars,
            context_lines=log_error_context_lines,
        )
        history_ctx = format_history_context(state.get("run_history", []), max_history_rounds)
        result = await analyzer.triage(summary, prepared_logs, history_context=history_ctx)
        trace = AIMessage(
            content=(
                f"[Supervisor] {result.severity} | {result.category} | "
                f"targets={result.search_targets}"
            )
        )
        return {
            "messages": [trace],
            "log_truncated": truncated,
            "severity": result.severity,
            "category": result.category,
            "key_symptoms": result.key_symptoms,
            "investigation_plan": result.investigation_plan,
            "search_targets": result.search_targets,
            "approval_decision": "",
            "approval_comment": "",
            "run_token_usage": result.llm_usage.model_dump(),
        }

    async def log_agent_node(state: IncidentState) -> dict[str, Any]:
        # 注意并发安全：log_agent_node 只写 messages / log_findings / run_token_usage(有Reducer)
        # 先把全量 raw_logs 送进安全沙箱跑精确统计，再把截断日志 + 精确统计喂给分析器
        triage = cast_triage(dict(state))
        raw_logs = state.get("raw_logs", "")
        sandbox_res = await active_sandbox.analyze_logs(raw_logs)
        prepared_logs, _ = smart_truncate_logs(
            raw_logs,
            log_budget_chars,
            context_lines=log_error_context_lines,
        )
        history_ctx = format_history_context(state.get("run_history", []), max_history_rounds)
        findings = await analyzer.analyze_logs(
            state.get("incident_summary", ""),
            prepared_logs,
            triage,
            sandbox_result=sandbox_res,
            history_context=history_ctx,
        )
        trace = AIMessage(content=f"[LogAgent] {findings.hypothesis}")
        return {
            "messages": [trace],
            "log_findings": findings.model_dump(exclude={"llm_usage"}),
            "run_token_usage": findings.llm_usage.model_dump(),
        }

    async def code_agent_node(state: IncidentState) -> dict[str, Any]:
        # 子 Agent 的工具调用完全隔离在 inspect_code 局部作用域中，只回传摘要 JSON
        triage = cast_triage(dict(state))
        findings = await analyzer.inspect_code(
            state.get("incident_summary", ""),
            triage,
            inspector,
            max_calls=code_mcp_max_calls,
        )
        trace = AIMessage(
            content=(
                f"[CodeAgent] mcp={findings.mcp_enabled} | "
                f"calls={len(findings.tool_calls_made)} | {findings.summary}"
            )
        )
        return {
            "messages": [trace],
            "code_findings": findings.model_dump(exclude={"llm_usage"}),
            "run_token_usage": findings.llm_usage.model_dump(),
        }

    async def runbook_agent_node(state: IncidentState) -> dict[str, Any]:
        # 第三路并行分支：混合检索 SOP 知识库 + 同租户长期故障经验记忆（写独享键 runbook_findings）
        if runbook_kb is None and memory_store is None:
            disabled = RunbookFindings(
                rag_enabled=False,
                guidance_summary="知识库检索未启用。",
            )
            return {
                "messages": [AIMessage(content="[RunbookAgent] rag=disabled")],
                "runbook_findings": disabled.model_dump(exclude={"llm_usage"}),
                "run_token_usage": disabled.llm_usage.model_dump(),
            }

        triage = cast_triage(dict(state))
        summary = state.get("incident_summary", "")
        owner_id = state.get("owner_id", "demo-user")

        runbook_hits: list[RetrievedChunk] = []
        queries_used: list[str] = [summary]
        rewritten = False

        if runbook_kb is not None:
            fallback_terms = [
                triage.category,
                *triage.search_targets,
                *triage.key_symptoms[:2],
            ]
            runbook_hits, queries_used, rewritten = await runbook_kb.search_with_rewrite(
                summary,
                fallback_terms,
                top_k=rag_top_k,
                rewrite_threshold=rag_rewrite_threshold,
            )

        memory_hits: list[RetrievedChunk] = []
        if memory_store is not None:
            mem_query = " ".join([summary, triage.category, *triage.search_targets]).strip()
            memory_hits = await memory_store.search_memories(owner_id, mem_query, top_k=2)

        findings = await analyzer.consult_runbooks(
            summary,
            triage,
            runbook_hits,
            memory_hits,
            queries_used=queries_used,
            rewritten=rewritten,
        )
        trace = AIMessage(
            content=(
                f"[RunbookAgent] rewrite={findings.rewritten} | "
                f"citations={findings.citations}"
            )
        )
        return {
            "messages": [trace],
            "runbook_findings": findings.model_dump(exclude={"llm_usage"}),
            "run_token_usage": findings.llm_usage.model_dump(),
        }

    async def critic_node(state: IncidentState) -> dict[str, Any]:
        triage = cast_triage(dict(state))
        raw_log_findings = state.get("log_findings") or {}
        raw_code_findings = state.get("code_findings") or {}
        raw_runbook_findings = state.get("runbook_findings") or {}
        log_findings = LogFindings.model_validate(
            raw_log_findings
            if raw_log_findings
            else {
                "timeline_summary": "",
                "key_errors": [],
                "suspected_components": [],
                "hypothesis": "",
            }
        )
        code_findings = CodeFindings.model_validate(raw_code_findings)
        runbook_findings = (
            RunbookFindings.model_validate(raw_runbook_findings)
            if raw_runbook_findings
            else RunbookFindings(rag_enabled=False)
        )
        history_ctx = format_history_context(state.get("run_history", []), max_history_rounds)

        result = await analyzer.critic_review(
            state.get("incident_summary", ""),
            triage,
            log_findings,
            code_findings,
            runbook_findings=runbook_findings,
            history_context=history_ctx,
        )
        effective_risk = enforce_effective_risk(
            severity=triage.severity,
            llm_risk_level=result.risk_level,
            proposed_action=result.proposed_action,
        )
        critic_notes = result.critic_notes
        if effective_risk != result.risk_level:
            upgrade_note = (
                "（Fail-Closed 护栏：非只读白名单动作或 P0/P1 故障，已强制提升为高危人工审批）"
            )
            critic_notes = f"{critic_notes} {upgrade_note}".strip()
            trace_content = (
                f"[Critic] status={result.verification_status} | "
                f"risk={effective_risk} (Fail-Closed 拦截提升，原模型判定={result.risk_level}) | "
                f"citations={len(result.citations)}"
            )
        else:
            trace_content = (
                f"[Critic] status={result.verification_status} | "
                f"risk={effective_risk} | citations={len(result.citations)}"
            )
        trace = AIMessage(content=trace_content)
        return {
            "messages": [trace],
            "suspected_root_cause": result.suspected_root_cause,
            "evidence": result.evidence,
            "remediation_plan": result.remediation_plan,
            "risk_level": effective_risk,
            "proposed_action": result.proposed_action,
            "verification_status": result.verification_status,
            "critic_notes": critic_notes,
            "citations": result.citations,
            "run_token_usage": result.llm_usage.model_dump(),
        }

    def _route_after_critic(state: IncidentState) -> str:
        return "approval_node" if requires_human_approval(state) else "report_node"

    async def approval_node(state: IncidentState) -> dict[str, Any]:
        # 注意八股考点：Command(resume=...) 会从本节点第一行重新执行，
        # 因此在 interrupt() 调用之前绝不要写不可重复的外部副作用代码！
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
        verification_status = state.get("verification_status", "log_only")
        critic_notes = state.get("critic_notes", "")

        if decision == "approved":
            exec_result = (
                f"值班工程师已批准（备注：{comment or '无'}），"
                f"已模拟执行止血动作：{action}。"
            )
            effective_decision = "approved"
        elif decision == "rejected":
            exec_result = (
                f"值班工程师已拒绝执行高危动作（备注：{comment or '无'}），"
                f"未对线上做任何变更（原拟定动作：{action}）。"
            )
            effective_decision = "rejected"
        elif risk == "low":
            exec_result = f"低风险故障，跳过高危变更审批，已记录动作：{action}。"
            effective_decision = "skipped"
        else:
            exec_result = (
                f"未获得明确人工批准，已按 Fail-Closed 策略中止变更（原拟定动作：{action}）。"
            )
            effective_decision = "rejected"

        prior_history = list(state.get("run_history", []))
        last_index = int(prior_history[-1].get("round_index", 0)) if prior_history else 0
        summary_entry = RoundSummary(
            round_index=last_index + 1,
            incident_summary=state.get("incident_summary", ""),
            severity=state.get("severity", ""),
            category=state.get("category", ""),
            suspected_root_cause=state.get("suspected_root_cause", ""),
            remediation_plan=state.get("remediation_plan", ""),
            risk_level=risk,
            approval_decision=effective_decision,
            execution_result=exec_result,
            verification_status=verification_status,
        ).model_dump()
        keep_limit = max(max_history_rounds, 10)
        next_history = (prior_history + [summary_entry])[-keep_limit:]

        context_notes: list[str] = []
        if state.get("log_truncated"):
            context_notes.append("超长日志已按“开头 + 中间异常上下文 + 末尾堆栈”智能截取")
        if prior_history:
            context_notes.append(f"已参考同会话前 {len(prior_history)} 轮排查结论")
        note_line = (
            f"- **上下文处理**：{'；'.join(context_notes)}\n" if context_notes else ""
        )

        code_findings = state.get("code_findings") or {}
        code_calls = list(code_findings.get("tool_calls_made", []))
        code_evidence = list(code_findings.get("code_evidence", []))
        code_summary = str(code_findings.get("summary", ""))
        code_section_lines: list[str] = []
        if code_summary:
            code_section_lines.append(f"- 核验结论：{code_summary}")
        if code_calls:
            code_section_lines.append(f"- MCP 工具调用：{', '.join(code_calls)}")
        for item in code_evidence:
            code_section_lines.append(f"- `{item}`")

        code_body = (
            "\n".join(code_section_lines) if code_section_lines else "- (未启用 Code MCP)"
        )

        # 长期记忆回流：仅已批准或低危观察方案写回记忆库，拒绝操作绝不污染记忆库
        saved_memory_id = ""
        if memory_store is not None and effective_decision in {"approved", "skipped"}:
            fingerprint = build_incident_fingerprint(
                state.get("category", ""),
                list(state.get("search_targets", [])),
                state.get("incident_summary", ""),
            )
            saved_rec = await memory_store.save_or_update(
                IncidentMemoryRecord(
                    memory_id="",
                    owner_id=state.get("owner_id", "demo-user"),
                    fingerprint=fingerprint,
                    incident_summary=state.get("incident_summary", ""),
                    severity=state.get("severity", "P2"),
                    category=state.get("category", ""),
                    root_cause_summary=state.get("suspected_root_cause", ""),
                    verified_fix=state.get("remediation_plan", ""),
                    verification_status=verification_status,
                    hit_count=1,
                    updated_at="",
                )
            )
            saved_memory_id = saved_rec.memory_id

        rb_findings = state.get("runbook_findings") or {}
        rag_citations = list(state.get("citations") or rb_findings.get("citations") or [])
        rag_queries = list(rb_findings.get("queries_used") or [])
        rag_rewritten = bool(rb_findings.get("rewritten", False))
        rag_summary = str(rb_findings.get("guidance_summary", ""))
        rag_lines: list[str] = []
        if rag_summary:
            rag_lines.append(f"- 检索结论：{rag_summary}")
        if rag_queries:
            rewrite_tag = "（触发 Agentic Query Rewrite）" if rag_rewritten else ""
            rag_lines.append(f"- 检索 Query{rewrite_tag}：`{' -> '.join(rag_queries)}`")
        if rag_citations:
            rag_lines.extend(f"- 引用溯源：`{item}`" for item in rag_citations)
        if saved_memory_id:
            rag_lines.append(f"- 经验沉淀：已回流至长期故障记忆库 (`memory:{saved_memory_id}`)")
        rag_body = "\n".join(rag_lines) if rag_lines else "- (未命中知识库或历史记忆)"

        log_findings_data = state.get("log_findings") or {}
        sandbox_summary = str(log_findings_data.get("sandbox_summary", ""))
        sandbox_section = (
            f"### 日志全量统计（安全沙箱）\n- {sandbox_summary}\n\n"
            if sandbox_summary
            else ""
        )

        evidence_lines = "\n".join(f"- `{item}`" for item in state.get("evidence", []))
        symptom_lines = "\n".join(f"- {item}" for item in state.get("key_symptoms", []))
        report = (
            f"## 故障根因分析报告\n\n"
            f"- **故障摘要**：{state.get('incident_summary', '')}\n"
            f"- **严重程度 / 分类**：{state.get('severity', '')} / {state.get('category', '')}\n"
            f"- **风险定级**：{risk}\n"
            f"- **交叉核验状态**：{verification_status}"
            f"{f'（{critic_notes}）' if critic_notes else ''}\n"
            f"{note_line}\n"
            f"### 关键异常现象\n{symptom_lines or '- (无)'}\n\n"
            f"### 根因定位\n{state.get('suspected_root_cause', '')}\n\n"
            f"{sandbox_section}"
            f"### 综合证据（日志 + 代码）\n{evidence_lines or '- (无)'}\n\n"
            f"### 代码核验证据（Code MCP）\n{code_body}\n\n"
            f"### 运维知识库与历史记忆引用（Agentic RAG）\n{rag_body}\n\n"
            f"### 处置方案\n{state.get('remediation_plan', '')}\n\n"
            f"### 最终执行结论\n{exec_result}\n"
        )
        return {
            "messages": [AIMessage(content=f"[Report] 第 {last_index + 1} 轮故障分析报告已生成。")],
            "execution_result": exec_result,
            "final_report": report,
            "run_history": next_history,
            "saved_memory_id": saved_memory_id,
        }

    workflow = StateGraph(IncidentState)
    workflow.add_node("supervisor_node", supervisor_node)
    workflow.add_node("log_agent_node", log_agent_node)
    workflow.add_node("code_agent_node", code_agent_node)
    workflow.add_node("runbook_agent_node", runbook_agent_node)
    workflow.add_node("critic_node", critic_node)
    workflow.add_node("approval_node", approval_node)
    workflow.add_node("report_node", report_node)

    workflow.add_edge(START, "supervisor_node")
    # 三路并行 Fan-Out：Supervisor 结束后，Log / Code / Runbook 三个专家同时启动
    workflow.add_edge("supervisor_node", "log_agent_node")
    workflow.add_edge("supervisor_node", "code_agent_node")
    workflow.add_edge("supervisor_node", "runbook_agent_node")
    # 汇聚 Fan-In：三个并行子 Agent 都完成后，再进入 Critic 交叉验证
    workflow.add_edge(["log_agent_node", "code_agent_node", "runbook_agent_node"], "critic_node")
    workflow.add_conditional_edges(
        "critic_node",
        _route_after_critic,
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
