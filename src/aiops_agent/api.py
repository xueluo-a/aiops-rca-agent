from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import uvicorn
from fastapi import FastAPI, Header, HTTPException, status
from fastapi.responses import FileResponse, StreamingResponse
from langgraph.types import Command

from aiops_agent.checkpointer import open_checkpointer
from aiops_agent.config import AppSettings
from aiops_agent.graph import (
    IncidentAnalyzer,
    OpenAIIncidentAnalyzer,
    RuleBasedMockAnalyzer,
    build_incident_graph,
    extract_pending_interrupt,
    make_thread_config,
)
from aiops_agent.schemas import (
    ApprovalRequest,
    ApprovalRequiredEvent,
    CreateSessionRequest,
    NodeFinishedEvent,
    RunErrorEvent,
    RunFinishedEvent,
    RunIncidentRequest,
    RunStartedEvent,
    SessionInfo,
    SessionStateResponse,
    SSEEvent,
)
from aiops_agent.sessions import (
    SessionBusyError,
    SessionForbiddenError,
    SessionManager,
    SessionNotFoundError,
)

STATIC_INDEX = Path(__file__).resolve().parent / "static" / "index.html"


def _format_sse(event: SSEEvent) -> str:
    return f"event: {event.type}\ndata: {event.model_dump_json()}\n\n"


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
    if node_name == "triage_node":
        return f"分诊完成：{payload.get('severity', '')} - {payload.get('category', '')}"
    if node_name == "diagnose_node":
        return f"根因分析完成：风险定级 {payload.get('risk_level', '')}"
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
    if isinstance(exc, SessionBusyError):
        return HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc))
    return HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(exc))


def create_app(
    settings: AppSettings | None = None,
    analyzer: IncidentAnalyzer | None = None,
) -> FastAPI:
    """FastAPI 应用工厂（支持注入测试配置和 Mock 分析器，等价 Spring Boot 测试上下文）。"""
    resolved_settings = settings or AppSettings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        session_mgr = SessionManager(resolved_settings.session_db_path)
        await session_mgr.initialize()

        active_analyzer: IncidentAnalyzer
        owns_analyzer = analyzer is None
        if analyzer is not None:
            active_analyzer = analyzer
        elif resolved_settings.use_mock_llm:
            active_analyzer = RuleBasedMockAnalyzer()
        else:
            active_analyzer = OpenAIIncidentAnalyzer(resolved_settings)

        async with open_checkpointer(resolved_settings) as checkpointer:
            graph = build_incident_graph(active_analyzer, checkpointer)
            app.state.settings = resolved_settings
            app.state.sessions = session_mgr
            app.state.analyzer = active_analyzer
            app.state.graph = graph
            try:
                yield
            finally:
                if owns_analyzer:
                    await active_analyzer.aclose()
                await session_mgr.close()

    app = FastAPI(
        title="AIOps Multi-Agent RCA Platform (Phase 1)",
        version="0.1.0",
        lifespan=lifespan,
    )

    async def _stream_graph_execution(
        *,
        session_id: str,
        graph_input: Any,
        mode: str,
    ) -> AsyncGenerator[str, None]:
        """在后台单会话锁保护下运行 LangGraph，并实时输出 SSE 事件流。"""
        sessions: SessionManager = app.state.sessions
        graph = app.state.graph
        config = make_thread_config(session_id)
        run_id = uuid.uuid4().hex[:10]
        start_ts = time.perf_counter()
        completed_cleanly = False

        try:
            yield _format_sse(
                RunStartedEvent(
                    session_id=session_id,
                    run_id=run_id,
                    mode="resume" if mode == "resume" else "start",
                )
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
                    yield _format_sse(
                        NodeFinishedEvent(
                            node=str(node_name),
                            summary=_summarize_node_output(str(node_name), safe_payload),
                            payload=safe_payload,
                        )
                    )

            snapshot = await graph.aget_state(config)
            duration_ms = round((time.perf_counter() - start_ts) * 1000, 1)
            pending = extract_pending_interrupt(snapshot)

            if pending is not None:
                await sessions.update_status(session_id, "awaiting_approval")
                completed_cleanly = True
                yield _format_sse(
                    ApprovalRequiredEvent(
                        session_id=session_id,
                        proposed_action=str(pending.get("proposed_action", "")),
                        risk_level=pending.get("risk_level", "high"),
                        remediation_plan=str(pending.get("remediation_plan", "")),
                        suspected_root_cause=str(pending.get("suspected_root_cause", "")),
                    )
                )
                yield _format_sse(
                    RunFinishedEvent(
                        session_id=session_id,
                        status="awaiting_approval",
                        final_report=None,
                        duration_ms=duration_ms,
                    )
                )
                return

            final_report = str(snapshot.values.get("final_report", ""))
            await sessions.update_status(session_id, "completed")
            completed_cleanly = True
            yield _format_sse(
                RunFinishedEvent(
                    session_id=session_id,
                    status="completed",
                    final_report=final_report,
                    duration_ms=duration_ms,
                )
            )

        except Exception as exc:
            await sessions.update_status(session_id, "failed")
            completed_cleanly = True
            yield _format_sse(
                RunErrorEvent(session_id=session_id, error=f"{type(exc).__name__}: {exc}")
            )
        finally:
            if not completed_cleanly:
                # 若流被客户端取消或异常提前结束，避免会话卡死在 'running' 状态
                fallback_status = "awaiting_approval" if mode == "resume" else "failed"
                try:
                    await asyncio.shield(sessions.update_status(session_id, fallback_status))
                except Exception:
                    pass
            sessions.release_lock(session_id)

    @app.get("/")
    async def index() -> FileResponse:
        return FileResponse(STATIC_INDEX)

    @app.get("/health")
    async def health() -> dict[str, Any]:
        cfg: AppSettings = app.state.settings
        return {
            "status": "ok",
            "checkpoint_backend": cfg.checkpoint_backend,
            "model": cfg.llm_model,
            "mock_mode": cfg.use_mock_llm or isinstance(app.state.analyzer, RuleBasedMockAnalyzer),
        }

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
        cfg: AppSettings = app.state.settings
        owner_id = _get_user_id(x_user_id)

        try:
            info = await sessions.get_owned_session(session_id, owner_id)
        except (SessionNotFoundError, SessionForbiddenError) as exc:
            raise _map_session_error(exc) from exc

        if info.status == "awaiting_approval":
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Session is awaiting human approval. Call /approve/stream first.",
            )

        is_mock = cfg.use_mock_llm or isinstance(app.state.analyzer, RuleBasedMockAnalyzer)
        if not is_mock and not cfg.llm_api_key.get_secret_value():
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Missing LLM_API_KEY in .env (or set USE_MOCK_LLM=true for local demo).",
            )

        try:
            await sessions.try_acquire_lock(session_id)
        except SessionBusyError as exc:
            raise _map_session_error(exc) from exc

        try:
            await sessions.update_status(session_id, "running")
            stream = _stream_graph_execution(
                session_id=session_id,
                graph_input={
                    "incident_summary": body.incident_summary,
                    "raw_logs": body.raw_logs,
                },
                mode="start",
            )
            return StreamingResponse(
                stream,
                media_type="text/event-stream",
                headers={
                    "Cache-Control": "no-cache",
                    "Connection": "keep-alive",
                    "X-Accel-Buffering": "no",
                },
            )
        except Exception:
            sessions.release_lock(session_id)
            raise

    @app.post("/api/v1/sessions/{session_id}/approve/stream")
    async def approve_incident_stream(
        session_id: str,
        body: ApprovalRequest,
        x_user_id: str = Header(default="demo-user", alias="X-User-Id"),
    ) -> StreamingResponse:
        sessions: SessionManager = app.state.sessions
        graph = app.state.graph
        owner_id = _get_user_id(x_user_id)

        try:
            info = await sessions.get_owned_session(session_id, owner_id)
        except (SessionNotFoundError, SessionForbiddenError) as exc:
            raise _map_session_error(exc) from exc

        if info.status != "awaiting_approval":
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Session status is '{info.status}', not 'awaiting_approval'.",
            )

        try:
            await sessions.try_acquire_lock(session_id)
        except SessionBusyError as exc:
            raise _map_session_error(exc) from exc

        try:
            snapshot = await graph.aget_state(make_thread_config(session_id))
            if extract_pending_interrupt(snapshot) is None:
                sessions.release_lock(session_id)
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="No pending interrupt checkpoint found for this session.",
                )

            await sessions.update_status(session_id, "running")
            stream = _stream_graph_execution(
                session_id=session_id,
                graph_input=Command(
                    resume={"decision": body.decision, "comment": body.comment}
                ),
                mode="resume",
            )
            return StreamingResponse(
                stream,
                media_type="text/event-stream",
                headers={
                    "Cache-Control": "no-cache",
                    "Connection": "keep-alive",
                    "X-Accel-Buffering": "no",
                },
            )
        except HTTPException:
            raise
        except Exception:
            sessions.release_lock(session_id)
            raise

    return app


app = create_app()


def main() -> None:
    settings = AppSettings()
    uvicorn.run(
        "aiops_agent.api:app",
        host=settings.app_host,
        port=settings.app_port,
        reload=False,
    )


if __name__ == "__main__":
    main()
