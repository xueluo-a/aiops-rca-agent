from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver

from aiops_agent.agents import RuleBasedMockAnalyzer
from aiops_agent.api import create_app
from aiops_agent.config import AppSettings
from aiops_agent.graph import build_incident_graph, make_thread_config
from aiops_agent.mcp_client import StdioCodeMCPClient, resolve_project_path
from aiops_agent.rag import RunbookKnowledgeBase
from aiops_agent.schemas import (
    CodeFindings,
    DiagnosisResult,
    LogFindings,
    RetrievedChunk,
    RunbookFindings,
    TokenUsage,
    TriageResult,
)


def _make_settings(tmp_path: Path, **overrides: Any) -> AppSettings:
    return AppSettings(
        _env_file=None,  # type: ignore[call-arg]
        USE_MOCK_LLM=True,
        CHECKPOINT_BACKEND="sqlite",
        SESSION_BACKEND="sqlite",
        LOCK_BACKEND="memory",
        STREAM_BACKEND="memory",
        MEMORY_BACKEND="sqlite",
        SQLITE_DB_PATH=tmp_path / "checkpoints.db",
        SESSION_DB_PATH=tmp_path / "sessions.db",
        MEMORY_DB_PATH=tmp_path / "memories.db",
        **overrides,
    )


def _parse_sse_frames(raw_text: str) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    for block in raw_text.strip().split("\n\n"):
        if not block.strip() or block.lstrip().startswith(":"):
            continue
        for line in block.splitlines():
            if line.startswith("data: "):
                events.append(json.loads(line[6:]))
    return events


class _ParallelProbeAnalyzer:
    """用 asyncio.Event 栅栏验证 3 路并行节点并发执行与 Token Reducer。"""

    def __init__(self) -> None:
        self._log_entered = asyncio.Event()
        self._code_entered = asyncio.Event()
        self._runbook_entered = asyncio.Event()
        self.all_three_ran_concurrently = False

    async def triage(
        self,
        incident_summary: str,
        raw_logs: str,
        *,
        history_context: str = "",
    ) -> TriageResult:
        return TriageResult(
            severity="P2",
            category="并行探针测试",
            key_symptoms=["三路并发扇出/扇入测试"],
            investigation_plan="同时启动 Log Agent、Code Agent 与 Runbook Agent",
            search_targets=["OrderReportService"],
            llm_usage=TokenUsage(prompt_tokens=100, completion_tokens=20, cached_tokens=50),
        )

    async def analyze_logs(
        self,
        incident_summary: str,
        raw_logs: str,
        triage: TriageResult,
        *,
        sandbox_result: Any = None,
        history_context: str = "",
    ) -> LogFindings:
        self._log_entered.set()
        await asyncio.wait_for(self._code_entered.wait(), timeout=2.0)
        await asyncio.wait_for(self._runbook_entered.wait(), timeout=2.0)
        self.all_three_ran_concurrently = True
        return LogFindings(
            timeline_summary="t0 -> t1",
            key_errors=["err1"],
            suspected_components=["OrderReportService"],
            hypothesis="log hypothesis",
            llm_usage=TokenUsage(prompt_tokens=200, completion_tokens=30, cached_tokens=100),
        )

    async def inspect_code(
        self,
        incident_summary: str,
        triage: TriageResult,
        code_inspector: Any,
        *,
        max_calls: int = 4,
    ) -> CodeFindings:
        self._code_entered.set()
        await asyncio.wait_for(self._log_entered.wait(), timeout=2.0)
        await asyncio.wait_for(self._runbook_entered.wait(), timeout=2.0)
        return CodeFindings(
            mcp_enabled=True,
            searched_targets=["OrderReportService"],
            tool_calls_made=["grep_search(OrderReportService)"],
            code_evidence=["OrderReportService.java:24 - @Transactional"],
            summary="code summary",
            llm_usage=TokenUsage(prompt_tokens=300, completion_tokens=40, cached_tokens=150),
        )

    async def consult_runbooks(
        self,
        incident_summary: str,
        triage: TriageResult,
        retrieved_runbooks: list[RetrievedChunk],
        retrieved_memories: list[RetrievedChunk],
        *,
        queries_used: list[str],
        rewritten: bool,
    ) -> RunbookFindings:
        self._runbook_entered.set()
        await asyncio.wait_for(self._log_entered.wait(), timeout=2.0)
        await asyncio.wait_for(self._code_entered.wait(), timeout=2.0)
        return RunbookFindings(
            rag_enabled=True,
            queries_used=queries_used,
            rewritten=rewritten,
            citations=[c.citation for c in retrieved_runbooks],
            guidance_summary="runbook summary",
            llm_usage=TokenUsage(prompt_tokens=150, completion_tokens=10, cached_tokens=50),
        )

    async def critic_review(
        self,
        incident_summary: str,
        triage: TriageResult,
        log_findings: LogFindings,
        code_findings: CodeFindings,
        *,
        runbook_findings: RunbookFindings | None = None,
        history_context: str = "",
    ) -> DiagnosisResult:
        return DiagnosisResult(
            suspected_root_cause="并行汇总结论",
            evidence=[*log_findings.key_errors, *code_findings.code_evidence],
            remediation_plan="观察即可",
            risk_level="low",
            proposed_action="observe_only",
            verification_status="corroborated",
            critic_notes="三节点交叉印证完成",
            citations=list(runbook_findings.citations) if runbook_findings else [],
            llm_usage=TokenUsage(prompt_tokens=400, completion_tokens=50, cached_tokens=200),
        )

    async def aclose(self) -> None:
        return None


async def test_parallel_fanout_fanin_and_usage_reducer(tmp_path: Path) -> None:
    probe = _ParallelProbeAnalyzer()
    kb = RunbookKnowledgeBase(runbooks_dir=Path("samples/runbooks"))
    await kb.initialize()
    async with AsyncSqliteSaver.from_conn_string(str(tmp_path / "ckpt_parallel.db")) as saver:
        graph = build_incident_graph(probe, saver, runbook_kb=kb)
        config = make_thread_config("sess_parallel")

        res1 = await graph.ainvoke(
            {
                "incident_summary": "并行测试第1轮",
                "raw_logs": "ERROR test",
                "run_token_usage": {
                    "__reset__": 1,
                    "prompt_tokens": 0,
                    "completion_tokens": 0,
                    "cached_tokens": 0,
                },
            },
            config,
        )
        assert probe.all_three_ran_concurrently is True
        # prompt: 100+200+300+150+400=1150, completion: 150, cached: 550
        assert res1["run_token_usage"] == {
            "prompt_tokens": 1150,
            "completion_tokens": 150,
            "cached_tokens": 550,
        }
        assert res1["verification_status"] == "corroborated"

        # 第 2 轮显式传 __reset__=1，必须清零上一轮 Token 统计而不是叠加翻倍
        res2 = await graph.ainvoke(
            {
                "incident_summary": "并行测试第2轮",
                "raw_logs": "ERROR test",
                "run_token_usage": {
                    "__reset__": 1,
                    "prompt_tokens": 0,
                    "completion_tokens": 0,
                    "cached_tokens": 0,
                },
            },
            config,
        )
        assert res2["run_token_usage"] == {
            "prompt_tokens": 1150,
            "completion_tokens": 150,
            "cached_tokens": 550,
        }


async def test_real_cross_repo_stdio_mcp_integration(tmp_path: Path) -> None:
    sample_log = resolve_project_path(Path("samples/hikari_pool_exhausted.log")).read_text(
        encoding="utf-8"
    )
    settings = _make_settings(
        tmp_path,
        CODE_MCP_ENABLED=True,
        CODE_MCP_SERVER_DIR=Path("../mini-research-agent"),
        CODE_MCP_WORKSPACE=Path("samples/demo_order_repo"),
        CODE_MCP_TIMEOUT_SECONDS=15.0,
        CODE_MCP_MAX_CALLS=4,
    )
    app = create_app(settings=settings, analyzer=RuleBasedMockAnalyzer())

    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            health = (await client.get("/health")).json()
            assert health["code_mcp_enabled"] is True

            sess = (
                await client.post(
                    "/api/v1/sessions",
                    headers={"X-User-Id": "alice"},
                    json={"title": "跨仓库真实 Code MCP 核验"},
                )
            ).json()
            sid = sess["session_id"]

            run_resp = await client.post(
                f"/api/v1/sessions/{sid}/runs/stream",
                headers={"X-User-Id": "alice"},
                json={
                    "incident_summary": "订单接口连接池耗尽 503",
                    "raw_logs": sample_log,
                },
            )
            assert run_resp.status_code == 200
            events = _parse_sse_frames(run_resp.text)
            node_names = {e["node"] for e in events if e["type"] == "node_finished"}
            expected = {"supervisor_node", "log_agent_node", "code_agent_node", "critic_node"}
            assert expected <= node_names
            assert events[-1]["status"] == "awaiting_approval"

            # 校验 code_agent_node 确实发起了跨进程 MCP 工具调用并命中 OrderReportService.java
            state_mid = (
                await client.get(f"/api/v1/sessions/{sid}", headers={"X-User-Id": "alice"})
            ).json()
            code_findings = state_mid["state"]["code_findings"]
            assert code_findings["mcp_enabled"] is True
            assert any("grep_search" in c for c in code_findings["tool_calls_made"])
            assert any("read_file" in c for c in code_findings["tool_calls_made"])
            assert any("OrderReportService.java" in item for item in code_findings["code_evidence"])
            assert state_mid["state"]["verification_status"] == "corroborated"

            # 审批通过后生成完整报告
            ap_resp = await client.post(
                f"/api/v1/sessions/{sid}/approve/stream",
                headers={"X-User-Id": "alice"},
                json={"decision": "approved", "comment": "代码和日志已交叉核实，同意止血"},
            )
            assert ap_resp.status_code == 200
            ap_events = _parse_sse_frames(ap_resp.text)
            report = ap_events[-1]["final_report"]
            assert "corroborated" in report
            assert "OrderReportService.java" in report


async def test_graceful_degradation_when_mcp_disabled(tmp_path: Path) -> None:
    app = create_app(
        settings=_make_settings(tmp_path, CODE_MCP_ENABLED=False),
        analyzer=RuleBasedMockAnalyzer(),
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            health = (await client.get("/health")).json()
            assert health["code_mcp_enabled"] is False

            sid = (
                await client.post(
                    "/api/v1/sessions",
                    headers={"X-User-Id": "alice"},
                    json={"title": "关闭 MCP 降级测试"},
                )
            ).json()["session_id"]

            run_resp = await client.post(
                f"/api/v1/sessions/{sid}/runs/stream",
                headers={"X-User-Id": "alice"},
                json={
                    "incident_summary": "订单 503",
                    "raw_logs": "ERROR HikariPool-1 - Connection is not available, timed out",
                },
            )
            assert run_resp.status_code == 200
            state = (
                await client.get(f"/api/v1/sessions/{sid}", headers={"X-User-Id": "alice"})
            ).json()["state"]
            assert state["code_findings"]["mcp_enabled"] is False
            assert state["code_findings"]["tool_calls_made"] == []
            assert state["verification_status"] == "log_only"


@pytest.mark.skipif(sys.platform != "win32", reason="Windows SelectorEventLoop bridge test")
def test_stdio_mcp_works_under_windows_selector_event_loop() -> None:
    server_dir = resolve_project_path(Path("../mini-research-agent"))
    workspace_dir = resolve_project_path(Path("samples/demo_order_repo"))

    async def _run_inside_selector() -> tuple[list[str], str]:
        async with StdioCodeMCPClient(
            server_dir=server_dir,
            workspace_dir=workspace_dir,
            timeout_seconds=15.0,
        ) as client:
            tools = await client.list_tools()
            names = [t["name"] for t in tools]
            grep_res = await client.call_tool("grep_search", {"pattern": "exportDailyOrders"})
            assert grep_res.ok is True
            return names, grep_res.output

    loop = asyncio.SelectorEventLoop()  # type: ignore[attr-defined]
    try:
        tool_names, grep_out = loop.run_until_complete(_run_inside_selector())
    finally:
        loop.close()

    assert set(tool_names) == {"list_dir", "grep_search", "read_file", "file_outline"}
    assert "OrderReportService.java" in grep_out
