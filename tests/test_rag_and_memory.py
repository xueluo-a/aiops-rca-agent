from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx

from aiops_agent.agents import RuleBasedMockAnalyzer
from aiops_agent.api import create_app
from aiops_agent.config import AppSettings
from aiops_agent.rag import RunbookKnowledgeBase, chunk_markdown_document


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
        RAG_ENABLED=True,
        RAG_RUNBOOKS_DIR=Path("samples/runbooks"),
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


def test_markdown_chunking_and_line_citations() -> None:
    sample_md = (
        "# Hikari SOP\n\n"
        "## 1. 现象\n"
        "HikariPool-1 timeout\n\n"
        "## 2. 根治方案\n"
        "Remove @Transactional\n"
    )
    chunks = chunk_markdown_document("hikari_sop.md", sample_md, max_chunk_chars=200)
    assert len(chunks) == 3
    assert chunks[0].citation == "runbook:hikari_sop.md#L1-L2"
    assert chunks[1].citation == "runbook:hikari_sop.md#L3-L5"
    assert chunks[1].section_title == "1. 现象"
    assert chunks[2].citation == "runbook:hikari_sop.md#L6-L7"
    assert chunks[2].section_title == "2. 根治方案"


async def test_hybrid_bm25_vector_rrf_and_rerank_ranking() -> None:
    kb = RunbookKnowledgeBase(runbooks_dir=Path("samples/runbooks"))
    await kb.initialize()
    assert kb.chunk_count >= 10

    hits = await kb.search(
        "HikariPool-1 Connection is not available exportDailyOrders t_order_detail",
        top_k=3,
    )
    assert hits
    assert hits[0].doc_name == "hikari_pool_exhausted_sop.md"
    assert hits[0].citation.startswith("runbook:hikari_pool_exhausted_sop.md#L")
    assert hits[0].bm25_score > 0
    assert hits[0].rrf_score > 0
    assert hits[0].rerank_score >= 0.45

    oom_hits = await kb.search("OutOfMemoryError Java heap space Full GC jmap", top_k=2)
    assert oom_hits
    assert oom_hits[0].doc_name == "jvm_oom_heap_sop.md"


async def test_agentic_rag_query_rewrite_recovers_from_vague_query() -> None:
    kb = RunbookKnowledgeBase(runbooks_dir=Path("samples/runbooks"))
    await kb.initialize()

    # 第 1 轮是非常模糊的表述，刻意低于 threshold，触发 Agentic Query Rewrite
    hits, queries_used, rewritten = await kb.search_with_rewrite(
        "下单突然全部卡住异常报警",
        ["HikariPool-1", "exportDailyOrders", "t_order_detail", "503"],
        top_k=3,
        rewrite_threshold=0.35,
    )
    assert rewritten is True
    assert len(queries_used) == 2
    assert "HikariPool-1" in queries_used[1]
    assert hits
    assert hits[0].doc_name == "hikari_pool_exhausted_sop.md"


async def test_long_term_memory_writeback_cross_session_recall_and_tenant_isolation(
    tmp_path: Path,
) -> None:
    app = create_app(
        settings=_make_settings(tmp_path),
        analyzer=RuleBasedMockAnalyzer(),
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            health = (await client.get("/health")).json()
            assert health["rag_enabled"] is True
            assert health["rag_chunks"] >= 10
            assert health["memory_backend"] == "sqlite"

            # 1. alice 在会话 1 跑高危 HikariCP 故障并批准 -> 写回长期记忆
            s1 = (
                await client.post(
                    "/api/v1/sessions",
                    headers={"X-User-Id": "alice"},
                    json={"title": "第一次 Hikari 故障"},
                )
            ).json()["session_id"]

            r1 = await client.post(
                f"/api/v1/sessions/{s1}/runs/stream",
                headers={"X-User-Id": "alice"},
                json={
                    "incident_summary": "下单全部失败报 503",
                    "raw_logs": (
                        "ERROR HikariPool-1 - Connection is not available, timed out\n"
                        "at com.order.service.OrderReportService.exportDailyOrders"
                        "(OrderReportService.java:25)\n"
                        "Slow query SELECT * FROM t_order_detail"
                    ),
                },
            )
            assert r1.status_code == 200
            ev1 = _parse_sse_frames(r1.text)
            assert "runbook_agent_node" in {
                e["node"] for e in ev1 if e["type"] == "node_finished"
            }

            ap1 = await client.post(
                f"/api/v1/sessions/{s1}/approve/stream",
                headers={"X-User-Id": "alice"},
                json={"decision": "approved", "comment": "确认限流并杀慢SQL"},
            )
            assert ap1.status_code == 200
            report1 = _parse_sse_frames(ap1.text)[-1]["final_report"]
            assert "hikari_pool_exhausted_sop.md" in report1
            assert "memory:" in report1

            alice_mems = (
                await client.get("/api/v1/memories", headers={"X-User-Id": "alice"})
            ).json()
            assert len(alice_mems) == 1
            mem_id = alice_mems[0]["memory_id"]
            assert alice_mems[0]["hit_count"] == 1

            # 2. 多租户隔离：bob 看不到 alice 的长期记忆
            bob_mems = (
                await client.get("/api/v1/memories", headers={"X-User-Id": "bob"})
            ).json()
            assert bob_mems == []

            # 3. alice 新建会话 2 再遇到同类故障 -> 跨会话召回 memory:<id>，且批准后 hit_count=2
            s2 = (
                await client.post(
                    "/api/v1/sessions",
                    headers={"X-User-Id": "alice"},
                    json={"title": "一周后复发 Hikari 故障"},
                )
            ).json()["session_id"]

            await client.post(
                f"/api/v1/sessions/{s2}/runs/stream",
                headers={"X-User-Id": "alice"},
                json={
                    "incident_summary": "结账接口又出现 HikariPool-1 连接打满 503",
                    "raw_logs": "ERROR HikariPool-1 - Connection is not available, timed out",
                },
            )
            state2 = (
                await client.get(f"/api/v1/sessions/{s2}", headers={"X-User-Id": "alice"})
            ).json()["state"]
            assert f"memory:{mem_id}" in state2["runbook_findings"]["citations"]
            assert f"memory:{mem_id}" in state2["citations"]

            await client.post(
                f"/api/v1/sessions/{s2}/approve/stream",
                headers={"X-User-Id": "alice"},
                json={"decision": "approved", "comment": "再次验证有效"},
            )
            alice_mems_after = (
                await client.get("/api/v1/memories", headers={"X-User-Id": "alice"})
            ).json()
            assert len(alice_mems_after) == 1
            assert alice_mems_after[0]["hit_count"] == 2


async def test_rejected_approval_does_not_pollute_long_term_memory(tmp_path: Path) -> None:
    app = create_app(
        settings=_make_settings(tmp_path),
        analyzer=RuleBasedMockAnalyzer(),
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            sid = (
                await client.post(
                    "/api/v1/sessions",
                    headers={"X-User-Id": "alice"},
                    json={"title": "被拒绝方案不得入库测试"},
                )
            ).json()["session_id"]

            await client.post(
                f"/api/v1/sessions/{sid}/runs/stream",
                headers={"X-User-Id": "alice"},
                json={
                    "incident_summary": "OOM 告警",
                    "raw_logs": "ERROR OutOfMemoryError: Java heap space",
                },
            )
            ap = await client.post(
                f"/api/v1/sessions/{sid}/approve/stream",
                headers={"X-User-Id": "alice"},
                json={"decision": "rejected", "comment": "方案不合适，拒绝执行"},
            )
            assert ap.status_code == 200
            report = _parse_sse_frames(ap.text)[-1]["final_report"]
            assert "已回流至长期故障记忆库" not in report

            mems = (
                await client.get("/api/v1/memories", headers={"X-User-Id": "alice"})
            ).json()
            assert mems == []
