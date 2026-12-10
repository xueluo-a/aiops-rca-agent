from __future__ import annotations

import asyncio
import sys
import time
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import Any

import uvicorn
from fastapi import FastAPI, Header, HTTPException, Query, status
from fastapi.responses import FileResponse, StreamingResponse
from langgraph.types import Command

from aiops_agent.checkpointer import configure_windows_event_loop, open_checkpointer
from aiops_agent.config import AppSettings
from aiops_agent.graph import (
    IncidentAnalyzer,
    OpenAIIncidentAnalyzer,
    RuleBasedMockAnalyzer,
    build_incident_graph,
    extract_pending_interrupt,
    make_thread_config,
)
from aiops_agent.locks import LockLease, open_lock_backend
from aiops_agent.mcp_client import CodeInspector, open_code_inspector
from aiops_agent.memory import IncidentMemoryStore, open_memory_store
from aiops_agent.rag import RunbookKnowledgeBase, open_runbook_kb
from aiops_agent.sandbox import LogSandbox, open_log_sandbox
from aiops_agent.schemas import (
    ApprovalRequest,
    ApprovalRequiredEvent,
    CreateSessionRequest,
    IncidentMemoryRecord,
    NodeFinishedEvent,
    RunErrorEvent,
    RunFinishedEvent,
    RunIncidentRequest,
    RunStartedEvent,
    SessionInfo,
    SessionStateResponse,
    TokenUsage,
)
from aiops_agent.sessions import (
    SessionBusyError,
    SessionForbiddenError,
    SessionManager,
    SessionNotFoundError,
    SessionStateError,
    open_session_manager,
)
from aiops_agent.streams import (
    RunStreamStore,
    StreamRecord,
    open_stream_store,
    validate_stream_seq,
)

STATIC_INDEX = Path(__file__).resolve().parent / "static" / "index.html"

_SSE_HEADERS = {
    "Cache-Control": "no-cache",
    "Connection": "keep-alive",
    "X-Accel-Buffering": "no",
}


def _format_sse_record(record: StreamRecord) -> str:
    return f"id: {record.seq}\nevent: {record.event_type}\ndata: {record.data_json}\n\n"


def _get_user_id(x_user_id: str = Header(default="demo-user", alias="X-User-Id")) -> str:
    cleaned = x_user_id.strip()
    return cleaned or "demo-user"


def _sanitize_state(values: dict[str, Any]) -> dict[str, Any]:
    """将 LangGraph state 中不可直接 JSON 化的 LangChain Message 转为轻量字典。"""
    sanitized: dict[str, Any] = {}
    for key, val in values.items():
        if key == "messages" and isinstance(val, list):
            sanitized["messages"] = [
                {
                    "type": getattr(msg, "type", "message"),
                    "content": getattr(msg, "content", str(msg)),
                }
                for msg in val
            ]
        else:
            sanitized[key] = val
    return sanitized


def _summarize_node_output(node_name: str, payload: dict[str, Any]) -> str:
    if node_name in {"supervisor_node", "triage_node"}:
        trunc_note = "（日志已智能截取）" if payload.get("log_truncated") else ""
        targets = payload.get("search_targets") or []
        target_note = f"，检索目标={targets}" if targets else ""
        return (
            f"指挥分诊完成：{payload.get('severity', '')} - "
            f"{payload.get('category', '')}{trunc_note}{target_note}"
        )
    if node_name == "log_agent_node":
        lf = payload.get("log_findings") or {}
        stats = lf.get("sandbox_stats") or {}
        sbx_note = f"（沙箱统计 {stats.get('total_lines', 0)} 行）" if stats else ""
        return f"Log Agent 取证完成{sbx_note}：{lf.get('hypothesis', '')}"
    if node_name == "code_agent_node":
        cf = payload.get("code_findings") or {}
        calls = cf.get("tool_calls_made") or []
        return f"Code Agent 核验完成（MCP 调用 {len(calls)} 次）：{cf.get('summary', '')}"
    if node_name == "runbook_agent_node":
        rf = payload.get("runbook_findings") or {}
        cites = rf.get("citations") or []
        rw = "（触发查询改写）" if rf.get("rewritten") else ""
        summary = rf.get("guidance_summary", "")
        return f"Runbook Agent 检索完成{rw}（引用 {len(cites)} 条）：{summary}"
    if node_name in {"critic_node", "diagnose_node"}:
        return (
            f"Critic 交叉验证完成：status={payload.get('verification_status', '')}，"
            f"风险定级={payload.get('risk_level', '')}"
        )
    if node_name == "approval_node":
        return f"人工审批结果：{payload.get('approval_decision', '')}"
    if node_name == "report_node":
        return "最终故障报告已生成"
    return f"{node_name} 执行完成"


def _map_session_error(exc: Exception) -> HTTPException:
    if isinstance(exc, SessionNotFoundError):
        return HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))
    if isinstance(exc, SessionForbiddenError):
        return HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc))
    if isinstance(exc, (SessionBusyError, SessionStateError)):
        return HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc))
    return HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(exc))


def create_app(
    settings: AppSettings | None = None,
    analyzer: IncidentAnalyzer | None = None,
    code_inspector: CodeInspector | None = None,
    runbook_kb: RunbookKnowledgeBase | None = None,
    memory_store: IncidentMemoryStore | None = None,
    log_sandbox: LogSandbox | None = None,
) -> FastAPI:
    """FastAPI 应用工厂（支持注入测试配置、Mock 分析器、Code MCP、RAG、长期记忆与安全沙箱）。"""
    resolved_settings = settings or AppSettings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        active_analyzer: IncidentAnalyzer
        owns_analyzer = analyzer is None
        if analyzer is not None:
            active_analyzer = analyzer
        elif resolved_settings.use_mock_llm:
            active_analyzer = RuleBasedMockAnalyzer()
        else:
            active_analyzer = OpenAIIncidentAnalyzer(resolved_settings)

        @asynccontextmanager
        async def _inspector_ctx():
            if code_inspector is not None:
                yield code_inspector
            else:
                async with open_code_inspector(resolved_settings) as opened:
                    yield opened

        @asynccontextmanager
        async def _rag_ctx():
            if runbook_kb is not None:
                yield runbook_kb
            else:
                async with open_runbook_kb(resolved_settings) as opened_kb:
                    yield opened_kb

        @asynccontextmanager
        async def _memory_ctx():
            if memory_store is not None:
                yield memory_store
            else:
                async with open_memory_store(resolved_settings) as opened_mem:
                    yield opened_mem

        @asynccontextmanager
        async def _sandbox_ctx():
            if log_sandbox is not None:
                yield log_sandbox
            else:
                async with open_log_sandbox(resolved_settings) as opened_sbx:
                    yield opened_sbx

        try:
            async with (
                open_lock_backend(resolved_settings) as lock_backend,
                open_stream_store(resolved_settings) as stream_store,
                open_session_manager(resolved_settings, lock_backend) as session_mgr,
                open_checkpointer(resolved_settings) as checkpointer,
                _inspector_ctx() as active_inspector,
                _rag_ctx() as active_kb,
                _memory_ctx() as active_memory,
                _sandbox_ctx() as active_sandbox,
            ):
                graph = build_incident_graph(
                    active_analyzer,
                    checkpointer,
                    code_inspector=active_inspector,
                    runbook_kb=active_kb,
                    memory_store=active_memory,
                    log_sandbox=active_sandbox,
                    log_budget_chars=resolved_settings.llm_log_budget_chars,
                    log_error_context_lines=resolved_settings.log_error_context_lines,
                    max_history_rounds=resolved_settings.max_history_rounds,
                    code_mcp_max_calls=resolved_settings.code_mcp_max_calls,
                    rag_top_k=resolved_settings.rag_top_k,
                    rag_rewrite_threshold=resolved_settings.rag_rewrite_threshold,
                )
                app.state.settings = resolved_settings
                app.state.locks = lock_backend
                app.state.streams = stream_store
                app.state.sessions = session_mgr
                app.state.analyzer = active_analyzer
                app.state.code_inspector = active_inspector
                app.state.runbook_kb = active_kb
                app.state.memory_store = active_memory
                app.state.log_sandbox = active_sandbox
                app.state.graph = graph
                app.state.bg_tasks = set()
                try:
                    yield
                finally:
                    pending_tasks = list(app.state.bg_tasks)
                    for task in pending_tasks:
                        task.cancel()
                    if pending_tasks:
                        await asyncio.gather(*pending_tasks, return_exceptions=True)
        finally:
            if owns_analyzer:
                await active_analyzer.aclose()

    app = FastAPI(
        title="AIOps Multi-Agent RCA Platform (Phase 3B)",
        version="0.5.0",
        lifespan=lifespan,
    )

    async def _run_graph_producer(
        *,
        session_id: str,
        run_id: str,
        graph_input: Any,
        mode: str,
        lease: LockLease,
    ) -> None:
        """后台独立运行的图执行生产者：将节点事件写入流存储，与 HTTP SSE 消费者彻底解耦。"""
        sessions: SessionManager = app.state.sessions
        streams: RunStreamStore = app.state.streams
        graph = app.state.graph
        config = make_thread_config(session_id)
        start_ts = time.perf_counter()
        completed_cleanly = False
        lease_released = False

        async def _release_once() -> None:
            nonlocal lease_released
            if not lease_released:
                lease_released = True
                await sessions.release_lock(lease)

        try:
            await streams.publish(
                run_id,
                RunStartedEvent(
                    session_id=session_id,
                    run_id=run_id,
                    mode="resume" if mode == "resume" else "start",
                ),
            )

            async for update in graph.astream(graph_input, config, stream_mode="updates"):
                if not isinstance(update, dict):
                    continue
                for node_name, node_payload in update.items():
                    if node_name == "__interrupt__":
                        continue
                    safe_payload = _sanitize_state(
                        node_payload if isinstance(node_payload, dict) else {"value": node_payload}
                    )
                    await streams.publish(
                        run_id,
                        NodeFinishedEvent(
                            node=str(node_name),
                            summary=_summarize_node_output(str(node_name), safe_payload),
                            payload=safe_payload,
                        ),
                    )

            snapshot = await graph.aget_state(config)
            duration_ms = round((time.perf_counter() - start_ts) * 1000, 1)
            pending = extract_pending_interrupt(snapshot)
            raw_usage = snapshot.values.get("run_token_usage") if snapshot.values else None
            usage_obj = TokenUsage(**raw_usage) if isinstance(raw_usage, dict) else None

            if pending is not None:
                # 先更新状态并释放锁，再发终结事件，消除客户端收到结束帧后立刻重发触发 409 的竞态
                await sessions.update_status(session_id, "awaiting_approval")
                await _release_once()
                completed_cleanly = True
                await streams.publish(
                    run_id,
                    ApprovalRequiredEvent(
                        session_id=session_id,
                        proposed_action=str(pending.get("proposed_action", "")),
                        risk_level=pending.get("risk_level", "high"),
                        remediation_plan=str(pending.get("remediation_plan", "")),
                        suspected_root_cause=str(pending.get("suspected_root_cause", "")),
                    ),
                )
                await streams.publish(
                    run_id,
                    RunFinishedEvent(
                        session_id=session_id,
                        status="awaiting_approval",
                        final_report=None,
                        duration_ms=duration_ms,
                        usage=usage_obj,
                    ),
                    is_terminal=True,
                )
                return

            final_report = str(snapshot.values.get("final_report", ""))
            await sessions.update_status(session_id, "completed")
            await _release_once()
            completed_cleanly = True
            await streams.publish(
                run_id,
                RunFinishedEvent(
                    session_id=session_id,
                    status="completed",
                    final_report=final_report,
                    duration_ms=duration_ms,
                    usage=usage_obj,
                ),
                is_terminal=True,
            )

        except Exception as exc:
            await sessions.update_status(session_id, "failed")
            await _release_once()
            completed_cleanly = True
            await streams.publish(
                run_id,
                RunErrorEvent(session_id=session_id, error=f"{type(exc).__name__}: {exc}"),
                is_terminal=True,
            )
        finally:
            if not completed_cleanly:
                fallback_status = "awaiting_approval" if mode == "resume" else "failed"
                with suppress(Exception):
                    await asyncio.shield(sessions.update_status(session_id, fallback_status))
            if not lease_released:
                with suppress(Exception):
                    await asyncio.shield(_release_once())

    async def _consume_run_stream(
        run_id: str,
        *,
        after_seq: str = "0-0",
    ) -> AsyncGenerator[str, None]:
        """SSE 消费者：按游标订阅事件流，支持历史补帧与断线重连。"""
        streams: RunStreamStore = app.state.streams
        async for record in streams.read_events(run_id, after_seq=after_seq):
            if record is None:
                yield ": keepalive\n\n"
            else:
                yield _format_sse_record(record)

    @app.get("/")
    async def index() -> FileResponse:
        return FileResponse(STATIC_INDEX)

    @app.get("/health")
    async def health() -> dict[str, Any]:
        cfg: AppSettings = app.state.settings
        kb: RunbookKnowledgeBase | None = app.state.runbook_kb
        return {
            "status": "ok",
            "checkpoint_backend": cfg.checkpoint_backend,
            "session_backend": cfg.session_backend,
            "lock_backend": cfg.lock_backend,
            "stream_backend": cfg.stream_backend,
            "code_mcp_enabled": bool(app.state.code_inspector.enabled),
            "code_mcp_workspace": str(cfg.code_mcp_workspace)
            if app.state.code_inspector.enabled
            else None,
            "rag_enabled": bool(kb is not None),
            "rag_chunks": kb.chunk_count if kb is not None else 0,
            "memory_backend": cfg.memory_backend,
            "log_sandbox_backend": app.state.log_sandbox.backend_name,
            "model": cfg.llm_model,
            "mock_mode": cfg.use_mock_llm or isinstance(app.state.analyzer, RuleBasedMockAnalyzer),
        }

    @app.get("/api/v1/memories", response_model=list[IncidentMemoryRecord])
    async def list_memories(
        limit: int = Query(default=20, ge=1, le=100),
        x_user_id: str = Header(default="demo-user", alias="X-User-Id"),
    ) -> list[IncidentMemoryRecord]:
        memories: IncidentMemoryStore = app.state.memory_store
        return await memories.list_memories(_get_user_id(x_user_id), limit=limit)

    @app.post("/api/v1/sessions", response_model=SessionInfo, status_code=status.HTTP_201_CREATED)
    async def create_session(
        body: CreateSessionRequest,
        x_user_id: str = Header(default="demo-user", alias="X-User-Id"),
    ) -> SessionInfo:
        sessions: SessionManager = app.state.sessions
        return await sessions.create_session(owner_id=_get_user_id(x_user_id), title=body.title)

    @app.get("/api/v1/sessions", response_model=list[SessionInfo])
    async def list_sessions(
        x_user_id: str = Header(default="demo-user", alias="X-User-Id"),
    ) -> list[SessionInfo]:
        sessions: SessionManager = app.state.sessions
        return await sessions.list_sessions(owner_id=_get_user_id(x_user_id))

    @app.get("/api/v1/sessions/{session_id}", response_model=SessionStateResponse)
    async def get_session_state(
        session_id: str,
        x_user_id: str = Header(default="demo-user", alias="X-User-Id"),
    ) -> SessionStateResponse:
        sessions: SessionManager = app.state.sessions
        graph = app.state.graph
        try:
            info = await sessions.get_owned_session(session_id, _get_user_id(x_user_id))
        except (SessionNotFoundError, SessionForbiddenError) as exc:
            raise _map_session_error(exc) from exc

        snapshot = await graph.aget_state(make_thread_config(session_id))
        values = _sanitize_state(snapshot.values) if snapshot.values else {}
        pending = extract_pending_interrupt(snapshot)
        return SessionStateResponse(session=info, state=values, pending_approval=pending)

    @app.post("/api/v1/sessions/{session_id}/runs/stream")
    async def run_incident_stream(
        session_id: str,
        body: RunIncidentRequest,
        x_user_id: str = Header(default="demo-user", alias="X-User-Id"),
    ) -> StreamingResponse:
        sessions: SessionManager = app.state.sessions
        streams: RunStreamStore = app.state.streams
        cfg: AppSettings = app.state.settings
        owner_id = _get_user_id(x_user_id)

        try:
            info = await sessions.get_owned_session(session_id, owner_id)
        except (SessionNotFoundError, SessionForbiddenError) as exc:
            raise _map_session_error(exc) from exc

        if info.status == "awaiting_approval":
            raise _map_session_error(
                SessionStateError(
                    "Session is awaiting human approval. Call /approve/stream first."
                )
            )

        is_mock = cfg.use_mock_llm or isinstance(app.state.analyzer, RuleBasedMockAnalyzer)
        if not is_mock and not cfg.llm_api_key.get_secret_value():
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Missing LLM_API_KEY in .env (or set USE_MOCK_LLM=true for local demo).",
            )

        if len(body.raw_logs) > cfg.max_input_log_chars:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=(
                    f"raw_logs length ({len(body.raw_logs)}) exceeds "
                    f"MAX_INPUT_LOG_CHARS ({cfg.max_input_log_chars})."
                ),
            )

        try:
            lease = await sessions.try_acquire_lock(session_id)
        except SessionBusyError as exc:
            raise _map_session_error(exc) from exc

        task_started = False
        try:
            # 抢锁后二次复核会话状态（Double-Check），防极小窗口 TOCTOU 竞态
            latest = await sessions.get_owned_session(session_id, owner_id)
            if latest.status == "awaiting_approval":
                raise SessionStateError(
                    "Session is awaiting human approval. Call /approve/stream first."
                )

            existing_snapshot = await app.state.graph.aget_state(make_thread_config(session_id))
            existing_values = existing_snapshot.values or {}
            if body.raw_logs.strip():
                effective_logs = body.raw_logs
            elif existing_values.get("raw_logs"):
                # 同一会话第 2 轮起允许只填追问摘要，自动沿用上一轮日志上下文
                effective_logs = str(existing_values["raw_logs"])
            else:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="First run in a session requires non-empty raw_logs.",
                )

            run_id = f"run_{uuid.uuid4().hex[:12]}"
            await streams.set_meta(run_id, session_id=session_id, owner_id=owner_id)
            await sessions.update_status(session_id, "running", last_run_id=run_id)

            # 新一轮启动时显式清零上轮审批、Multi-Agent 中间态与报告，保留 run_history / messages
            graph_input = {
                "owner_id": owner_id,
                "incident_summary": body.incident_summary,
                "raw_logs": effective_logs,
                "investigation_plan": "",
                "search_targets": [],
                "log_findings": {},
                "code_findings": {},
                "runbook_findings": {},
                "verification_status": "",
                "critic_notes": "",
                "citations": [],
                "approval_decision": "",
                "approval_comment": "",
                "execution_result": "",
                "final_report": "",
                "saved_memory_id": "",
                "log_truncated": False,
                "run_token_usage": {
                    "__reset__": 1,
                    "prompt_tokens": 0,
                    "completion_tokens": 0,
                    "cached_tokens": 0,
                },
            }

            task = asyncio.create_task(
                _run_graph_producer(
                    session_id=session_id,
                    run_id=run_id,
                    graph_input=graph_input,
                    mode="start",
                    lease=lease,
                ),
                name=f"producer-{run_id}",
            )
            task_started = True
            app.state.bg_tasks.add(task)
            task.add_done_callback(app.state.bg_tasks.discard)

            return StreamingResponse(
                _consume_run_stream(run_id, after_seq="0-0"),
                media_type="text/event-stream",
                headers={**_SSE_HEADERS, "X-Run-Id": run_id},
            )
        except (SessionNotFoundError, SessionForbiddenError, SessionStateError) as exc:
            if not task_started:
                await sessions.release_lock(lease)
            raise _map_session_error(exc) from exc
        except BaseException:
            if not task_started:
                await sessions.release_lock(lease)
            raise

    @app.post("/api/v1/sessions/{session_id}/approve/stream")
    async def approve_incident_stream(
        session_id: str,
        body: ApprovalRequest,
        x_user_id: str = Header(default="demo-user", alias="X-User-Id"),
    ) -> StreamingResponse:
        sessions: SessionManager = app.state.sessions
        streams: RunStreamStore = app.state.streams
        graph = app.state.graph
        owner_id = _get_user_id(x_user_id)

        try:
            info = await sessions.get_owned_session(session_id, owner_id)
        except (SessionNotFoundError, SessionForbiddenError) as exc:
            raise _map_session_error(exc) from exc

        if info.status != "awaiting_approval":
            raise _map_session_error(
                SessionStateError(
                    f"Session status is '{info.status}', not 'awaiting_approval'."
                )
            )

        try:
            lease = await sessions.try_acquire_lock(session_id)
        except SessionBusyError as exc:
            raise _map_session_error(exc) from exc

        task_started = False
        try:
            latest = await sessions.get_owned_session(session_id, owner_id)
            if latest.status != "awaiting_approval":
                raise SessionStateError(
                    f"Session status is '{latest.status}', not 'awaiting_approval'."
                )

            snapshot = await graph.aget_state(make_thread_config(session_id))
            if extract_pending_interrupt(snapshot) is None:
                raise SessionStateError(
                    "No pending interrupt checkpoint found for this session."
                )

            run_id = f"run_{uuid.uuid4().hex[:12]}"
            await streams.set_meta(run_id, session_id=session_id, owner_id=owner_id)
            await sessions.update_status(session_id, "running", last_run_id=run_id)

            task = asyncio.create_task(
                _run_graph_producer(
                    session_id=session_id,
                    run_id=run_id,
                    graph_input=Command(
                        resume={"decision": body.decision, "comment": body.comment}
                    ),
                    mode="resume",
                    lease=lease,
                ),
                name=f"producer-{run_id}",
            )
            task_started = True
            app.state.bg_tasks.add(task)
            task.add_done_callback(app.state.bg_tasks.discard)

            return StreamingResponse(
                _consume_run_stream(run_id, after_seq="0-0"),
                media_type="text/event-stream",
                headers={**_SSE_HEADERS, "X-Run-Id": run_id},
            )
        except (SessionNotFoundError, SessionForbiddenError, SessionStateError) as exc:
            if not task_started:
                await sessions.release_lock(lease)
            raise _map_session_error(exc) from exc
        except Exception:
            if not task_started:
                await sessions.release_lock(lease)
            raise

    @app.get("/api/v1/sessions/{session_id}/runs/{run_id}/events")
    async def resume_run_events(
        session_id: str,
        run_id: str,
        after_seq: str | None = Query(default=None),
        last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
        x_user_id: str = Header(default="demo-user", alias="X-User-Id"),
    ) -> StreamingResponse:
        sessions: SessionManager = app.state.sessions
        streams: RunStreamStore = app.state.streams
        owner_id = _get_user_id(x_user_id)

        raw_cursor = (
            after_seq
            if after_seq is not None
            else (last_event_id if last_event_id is not None else "0-0")
        )
        try:
            cursor = validate_stream_seq(raw_cursor)
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc

        try:
            await sessions.get_owned_session(session_id, owner_id)
        except (SessionNotFoundError, SessionForbiddenError) as exc:
            raise _map_session_error(exc) from exc

        meta = await streams.get_meta(run_id)
        if (
            meta is None
            or meta.get("session_id") != session_id
            or meta.get("owner_id") != owner_id
        ):
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Run '{run_id}' not found for session '{session_id}'.",
            )

        return StreamingResponse(
            _consume_run_stream(run_id, after_seq=cursor),
            media_type="text/event-stream",
            headers={**_SSE_HEADERS, "X-Run-Id": run_id},
        )

    return app


app = create_app()


def main() -> None:
    settings = AppSettings()
    needs_selector = (
        settings.checkpoint_backend == "postgres"
        or settings.session_backend == "postgres"
        or settings.memory_backend == "postgres"
    )
    if needs_selector:
        configure_windows_event_loop()
    loop_setting: Any = (
        "aiops_agent.checkpointer:make_selector_event_loop"
        if (sys.platform == "win32" and needs_selector)
        else "asyncio"
    )
    uvicorn.run(
        "aiops_agent.api:app",
        host=settings.app_host,
        port=settings.app_port,
        reload=False,
        loop=loop_setting,
    )


if __name__ == "__main__":
    main()
