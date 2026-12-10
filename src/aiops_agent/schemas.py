from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import BaseModel, Field

SessionStatus = Literal["idle", "running", "awaiting_approval", "completed", "failed"]
RiskLevel = Literal["low", "high"]
VerificationStatus = Literal["corroborated", "log_only", "needs_more_evidence"]


# ==============================================================================
# 1. REST 接口请求与响应模型（等价 Spring Boot 里的 DTO / VO）
# ==============================================================================


class CreateSessionRequest(BaseModel):
    title: str = Field(default="New Incident", min_length=1, max_length=120)


class SessionInfo(BaseModel):
    session_id: str
    owner_id: str
    title: str
    status: SessionStatus
    last_run_id: str | None = None
    created_at: str
    updated_at: str


class TokenUsage(BaseModel):
    prompt_tokens: int = 0
    completion_tokens: int = 0
    cached_tokens: int = 0

    @property
    def total_tokens(self) -> int:
        return self.prompt_tokens + self.completion_tokens


class RoundSummary(BaseModel):
    """单轮排查的精炼结构化记录（跨轮追问时保留关键结论，避免反复存旧日志）。"""

    round_index: int
    incident_summary: str
    severity: str
    category: str
    suspected_root_cause: str
    remediation_plan: str
    risk_level: str
    approval_decision: str = ""
    execution_result: str = ""
    verification_status: str = ""


class RunIncidentRequest(BaseModel):
    incident_summary: str = Field(min_length=1, max_length=500)
    raw_logs: str = Field(default="", max_length=200_000)


class ApprovalRequest(BaseModel):
    decision: Literal["approved", "rejected"]
    comment: str = Field(default="", max_length=500)


class SessionStateResponse(BaseModel):
    session: SessionInfo
    state: dict[str, Any]
    pending_approval: dict[str, Any] | None = None


# ==============================================================================
# 2. LangGraph 节点内部使用的结构化推理结果
# ==============================================================================


class TriageResult(BaseModel):
    severity: Literal["P0", "P1", "P2", "P3"]
    category: str
    key_symptoms: list[str]
    investigation_plan: str = ""
    search_targets: list[str] = Field(default_factory=list)
    llm_usage: TokenUsage = Field(default_factory=TokenUsage)


class LogSandboxStats(BaseModel):
    """安全沙箱对全量原始日志做 Python 统计后的确定性指标（不受截断窗口丢数影响）。"""

    total_lines: int = 0
    total_chars: int = 0
    level_counts: dict[str, int] = Field(default_factory=dict)
    time_range: str = ""
    peak_error_minute: str = ""
    top_exceptions: list[str] = Field(default_factory=list)
    http_5xx_count: int = 0
    slow_duration_ms: dict[str, float] = Field(default_factory=dict)
    top_components: list[str] = Field(default_factory=list)


class LogSandboxResult(BaseModel):
    enabled: bool = False
    backend: str = "disabled"
    ok: bool = False
    duration_ms: float = 0.0
    error: str = ""
    stats: LogSandboxStats | None = None
    summary: str = ""


class LogFindings(BaseModel):
    timeline_summary: str
    key_errors: list[str]
    suspected_components: list[str]
    hypothesis: str
    sandbox_summary: str = ""
    sandbox_stats: LogSandboxStats | None = None
    llm_usage: TokenUsage = Field(default_factory=TokenUsage)


class CodeFindings(BaseModel):
    mcp_enabled: bool = False
    searched_targets: list[str] = Field(default_factory=list)
    tool_calls_made: list[str] = Field(default_factory=list)
    code_evidence: list[str] = Field(default_factory=list)
    summary: str = ""
    llm_usage: TokenUsage = Field(default_factory=TokenUsage)


class RetrievedChunk(BaseModel):
    """混合检索命中的 Runbook 分块或历史故障经验记录（带可点击溯源 Citation）。"""

    citation: str
    source_type: Literal["runbook", "memory"]
    doc_name: str
    section_title: str
    snippet: str
    bm25_score: float = 0.0
    vector_score: float = 0.0
    rrf_score: float = 0.0
    rerank_score: float = 0.0


class RunbookFindings(BaseModel):
    rag_enabled: bool = True
    queries_used: list[str] = Field(default_factory=list)
    rewritten: bool = False
    runbook_hits: list[RetrievedChunk] = Field(default_factory=list)
    memory_hits: list[RetrievedChunk] = Field(default_factory=list)
    citations: list[str] = Field(default_factory=list)
    guidance_summary: str = ""
    llm_usage: TokenUsage = Field(default_factory=TokenUsage)


class IncidentMemoryRecord(BaseModel):
    """跨会话沉淀的长期故障经验（已验证根因与有效止血方案）。"""

    memory_id: str
    owner_id: str
    fingerprint: str
    incident_summary: str
    severity: str
    category: str
    root_cause_summary: str
    verified_fix: str
    verification_status: str
    hit_count: int = 1
    updated_at: str


class DiagnosisResult(BaseModel):
    suspected_root_cause: str
    evidence: list[str]
    remediation_plan: str
    risk_level: RiskLevel
    proposed_action: str
    verification_status: VerificationStatus = "log_only"
    critic_notes: str = ""
    citations: list[str] = Field(default_factory=list)
    llm_usage: TokenUsage = Field(default_factory=TokenUsage)


# ==============================================================================
# 3. SSE 实时推送事件（Discriminated Union，由 type 字段唯一区分）
# ==============================================================================


class RunStartedEvent(BaseModel):
    type: Literal["run_started"] = "run_started"
    session_id: str
    run_id: str
    mode: Literal["start", "resume"]


class NodeFinishedEvent(BaseModel):
    type: Literal["node_finished"] = "node_finished"
    node: str
    summary: str
    payload: dict[str, Any]


class ApprovalRequiredEvent(BaseModel):
    type: Literal["approval_required"] = "approval_required"
    session_id: str
    proposed_action: str
    risk_level: RiskLevel
    remediation_plan: str
    suspected_root_cause: str


class RunFinishedEvent(BaseModel):
    type: Literal["run_finished"] = "run_finished"
    session_id: str
    status: Literal["completed", "awaiting_approval"]
    final_report: str | None = None
    duration_ms: float
    usage: TokenUsage | None = None


class RunErrorEvent(BaseModel):
    type: Literal["run_error"] = "run_error"
    session_id: str
    error: str


SSEEvent = Annotated[
    RunStartedEvent
    | NodeFinishedEvent
    | ApprovalRequiredEvent
    | RunFinishedEvent
    | RunErrorEvent,
    Field(discriminator="type"),
]
