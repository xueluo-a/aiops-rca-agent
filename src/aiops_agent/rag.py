from __future__ import annotations

import hashlib
import math
import re
from collections import Counter
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, Protocol

from openai import AsyncOpenAI

from aiops_agent.config import AppSettings
from aiops_agent.mcp_client import resolve_project_path
from aiops_agent.schemas import RetrievedChunk

_ASCII_WORD_RE = re.compile(r"[A-Za-z0-9_]+")
_CAMEL_SPLIT_RE = re.compile(r"(?<=[a-z0-9])(?=[A-Z])")
_CJK_RUN_RE = re.compile(r"[\u4e00-\u9fff]+")
_HEADING_RE = re.compile(r"^(#{1,3})\s+(.+?)\s*$")
_RRF_K = 60
_MAX_RRF = 2.0 / (_RRF_K + 1)


def tokenize_bilingual(text: str) -> list[str]:
    """中英混合分词器：拆分驼峰/下划线英文标识符，并提取中文双字与单字。"""
    tokens: list[str] = []

    for word in _ASCII_WORD_RE.findall(text):
        lowered = word.lower()
        if len(lowered) >= 2:
            tokens.append(lowered)
        for part in word.split("_"):
            if not part:
                continue
            for sub in _CAMEL_SPLIT_RE.sub(" ", part).split():
                sub_l = sub.lower()
                if len(sub_l) >= 2 and sub_l != lowered:
                    tokens.append(sub_l)

    for run in _CJK_RUN_RE.findall(text):
        if len(run) == 1:
            tokens.append(run)
        else:
            for idx in range(len(run) - 1):
                tokens.append(run[idx : idx + 2])

    return tokens


def cosine_similarity(vec_a: Sequence[float], vec_b: Sequence[float]) -> float:
    if not vec_a or not vec_b or len(vec_a) != len(vec_b):
        return 0.0
    dot = sum(a * b for a, b in zip(vec_a, vec_b, strict=True))
    return max(0.0, min(1.0, dot))


class EmbeddingProvider(Protocol):
    """向量化提供者接口（等价 Java interface，支持本地 Hash 向量与百炼/OpenAI 向量切换）。"""

    async def embed_texts(self, texts: list[str]) -> list[list[float]]: ...

    async def aclose(self) -> None: ...


class LocalHashEmbeddingProvider:
    """零依赖确定性本地特征哈希向量化器（支持离线单测与无 Embedding Key 演示）。"""

    def __init__(self, dim: int = 256) -> None:
        self._dim = dim

    def embed_sync(self, text: str) -> list[float]:
        vec = [0.0] * self._dim
        tokens = tokenize_bilingual(text)
        compact = re.sub(r"\s+", " ", text.lower()).strip()
        trigrams = [compact[i : i + 3] for i in range(max(0, len(compact) - 2))]

        for feature in (*tokens, *trigrams):
            digest = hashlib.blake2b(feature.encode("utf-8"), digest_size=8).digest()
            raw_int = int.from_bytes(digest, "little")
            bucket = raw_int % self._dim
            sign = 1.0 if ((raw_int >> 16) & 1) == 0 else -1.0
            vec[bucket] += sign

        norm = math.sqrt(sum(v * v for v in vec))
        if norm == 0.0:
            return vec
        return [v / norm for v in vec]

    async def embed_texts(self, texts: list[str]) -> list[list[float]]:
        return [self.embed_sync(item) for item in texts]

    async def aclose(self) -> None:
        return None


class OpenAIEmbeddingProvider:
    """基于 AsyncOpenAI Embeddings 接口的真实语义向量化器。"""

    def __init__(self, settings: AppSettings) -> None:
        self._model = settings.rag_embedding_model
        self._client = AsyncOpenAI(
            api_key=settings.llm_api_key.get_secret_value() or "missing-api-key",
            base_url=settings.llm_base_url,
            timeout=settings.llm_timeout_seconds,
            max_retries=2,
        )

    async def embed_texts(self, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        resp = await self._client.embeddings.create(model=self._model, input=texts)
        vectors: list[list[float]] = []
        for item in resp.data:
            raw = [float(v) for v in item.embedding]
            norm = math.sqrt(sum(v * v for v in raw))
            vectors.append([v / norm for v in raw] if norm > 0 else raw)
        return vectors

    async def aclose(self) -> None:
        await self._client.close()


@dataclass(frozen=True, slots=True)
class HybridDocument:
    """参与混合检索（BM25 + Vector + RRF + Rerank）的统一文档条目。"""

    citation: str
    source_type: Literal["runbook", "memory"]
    doc_name: str
    section_title: str
    text: str
    tokens: list[str]
    token_counts: Counter[str]
    embedding: list[float]


def _split_long_section(
    *,
    doc_name: str,
    section_title: str,
    lines: list[str],
    section_start: int,
    max_chunk_chars: int,
) -> list[tuple[str, int, int, str]]:
    """超长章节按行切分，确保每个分块严格带有精确 1-based 起止行号。"""
    chunks: list[tuple[str, int, int, str]] = []
    buf: list[str] = []
    buf_chars = 0
    cur_start = section_start

    for offset, line in enumerate(lines):
        line_no = section_start + offset
        cost = len(line) + 1
        if buf and buf_chars + cost > max_chunk_chars:
            chunks.append((section_title, cur_start, line_no - 1, "\n".join(buf).strip()))
            buf = [line]
            buf_chars = cost
            cur_start = line_no
        else:
            buf.append(line)
            buf_chars += cost

    if buf:
        last_line = section_start + len(lines) - 1
        body = "\n".join(buf).strip()
        if body:
            chunks.append((section_title, cur_start, last_line, body))
    return chunks


@dataclass(frozen=True, slots=True)
class RunbookSection:
    citation: str
    doc_name: str
    section_title: str
    start_line: int
    end_line: int
    text: str


def chunk_markdown_document(
    doc_name: str,
    raw_text: str,
    *,
    max_chunk_chars: int = 900,
) -> list[RunbookSection]:
    """按 Markdown 标题（#/##/###）分块，并记录精确 1-based 行号以生成 Citation。"""
    lines = raw_text.splitlines()
    if not lines:
        return []

    raw_sections: list[tuple[str, int, list[str]]] = []
    cur_title = doc_name
    cur_start = 1
    cur_lines: list[str] = []

    for line_no, line in enumerate(lines, start=1):
        match = _HEADING_RE.match(line)
        if match and cur_lines:
            if any(item.strip() for item in cur_lines):
                raw_sections.append((cur_title, cur_start, cur_lines))
            cur_title = match.group(2).strip()
            cur_start = line_no
            cur_lines = [line]
        else:
            if match and not cur_lines:
                cur_title = match.group(2).strip()
                cur_start = line_no
            cur_lines.append(line)

    if cur_lines and any(item.strip() for item in cur_lines):
        raw_sections.append((cur_title, cur_start, cur_lines))

    sections: list[RunbookSection] = []
    for title, sec_start, sec_lines in raw_sections:
        parts = _split_long_section(
            doc_name=doc_name,
            section_title=title,
            lines=sec_lines,
            section_start=sec_start,
            max_chunk_chars=max_chunk_chars,
        )
        for p_title, p_start, p_end, p_body in parts:
            sections.append(
                RunbookSection(
                    citation=f"runbook:{doc_name}#L{p_start}-L{p_end}",
                    doc_name=doc_name,
                    section_title=p_title,
                    start_line=p_start,
                    end_line=p_end,
                    text=p_body,
                )
            )
    return sections


def rank_hybrid_candidates(
    docs: list[HybridDocument],
    query: str,
    query_embedding: list[float],
    *,
    top_k: int = 3,
) -> list[RetrievedChunk]:
    """统一混合检索引擎：Okapi BM25 + 余弦向量 -> RRF 倒数秩融合 -> 二阶段精排。"""
    if not docs or not query.strip():
        return []

    q_tokens = tokenize_bilingual(query)
    q_unique = set(q_tokens)
    n_docs = len(docs)
    avg_dl = sum(len(d.tokens) for d in docs) / max(1, n_docs)

    df: Counter[str] = Counter()
    for doc in docs:
        for term in set(doc.tokens):
            df[term] += 1

    k1 = 1.5
    b = 0.75
    bm25_scores: list[float] = []
    vec_scores: list[float] = []

    for doc in docs:
        dl = max(1, len(doc.tokens))
        bm25 = 0.0
        for term in q_tokens:
            tf = doc.token_counts.get(term, 0)
            if tf == 0:
                continue
            doc_freq = df.get(term, 0)
            idf = math.log(1.0 + (n_docs - doc_freq + 0.5) / (doc_freq + 0.5))
            denom = tf + k1 * (1.0 - b + b * dl / max(1.0, avg_dl))
            bm25 += idf * (tf * (k1 + 1.0)) / max(1e-9, denom)

        bm25_scores.append(bm25)
        vec_scores.append(cosine_similarity(query_embedding, doc.embedding))

    # 仅让真正有信号的结果进入排名池，防止全 0 分靠数组下标混到 RRF 高分
    bm25_order = sorted(
        (idx for idx, score in enumerate(bm25_scores) if score > 0.0),
        key=lambda idx: bm25_scores[idx],
        reverse=True,
    )
    vec_order = sorted(
        (idx for idx, score in enumerate(vec_scores) if score > 0.08),
        key=lambda idx: vec_scores[idx],
        reverse=True,
    )

    bm25_ranks = {idx: rank for rank, idx in enumerate(bm25_order)}
    vec_ranks = {idx: rank for rank, idx in enumerate(vec_order)}
    candidate_indices = set(bm25_order[: max(10, top_k * 4)]) | set(
        vec_order[: max(10, top_k * 4)]
    )

    ranked: list[RetrievedChunk] = []
    for idx in candidate_indices:
        doc = docs[idx]
        rrf = 0.0
        if idx in bm25_ranks:
            rrf += 1.0 / (_RRF_K + bm25_ranks[idx] + 1)
        if idx in vec_ranks:
            rrf += 1.0 / (_RRF_K + vec_ranks[idx] + 1)

        rrf_norm = min(1.0, rrf / _MAX_RRF)
        doc_vocab = set(doc.tokens)
        coverage = (len(q_unique & doc_vocab) / len(q_unique)) if q_unique else 0.0
        title_vocab = set(tokenize_bilingual(f"{doc.doc_name} {doc.section_title}"))
        title_overlap = (len(q_unique & title_vocab) / len(q_unique)) if q_unique else 0.0

        # 二阶段精排分数：用相关性门控缩放 RRF，防止模糊词仅靠第 1 名排位虚高跳过改写
        signal = max(coverage, min(1.0, vec_scores[idx]))
        rerank_score = min(
            1.0,
            0.30 * rrf_norm * signal + 0.50 * coverage + 0.20 * title_overlap,
        )

        ranked.append(
            RetrievedChunk(
                citation=doc.citation,
                source_type=doc.source_type,
                doc_name=doc.doc_name,
                section_title=doc.section_title,
                snippet=doc.text[:480],
                bm25_score=round(bm25_scores[idx], 4),
                vector_score=round(vec_scores[idx], 4),
                rrf_score=round(rrf, 5),
                rerank_score=round(rerank_score, 4),
            )
        )

    ranked.sort(key=lambda item: (item.rerank_score, item.rrf_score), reverse=True)
    return ranked[:top_k]


class RunbookKnowledgeBase:
    """运维 Runbook 混合知识库（BM25 + Vector + RRF + Rerank + Agentic Query Rewrite）。"""

    def __init__(
        self,
        *,
        runbooks_dir: Path,
        embedding_provider: EmbeddingProvider | None = None,
    ) -> None:
        self._runbooks_dir = resolve_project_path(runbooks_dir)
        self._embedder: EmbeddingProvider = embedding_provider or LocalHashEmbeddingProvider()
        self._docs: list[HybridDocument] = []

    @property
    def chunk_count(self) -> int:
        return len(self._docs)

    async def initialize(self) -> None:
        if not self._runbooks_dir.exists():
            self._docs = []
            return

        sections: list[RunbookSection] = []
        for md_path in sorted(self._runbooks_dir.glob("*.md")):
            raw = md_path.read_text(encoding="utf-8", errors="replace")
            sections.extend(chunk_markdown_document(md_path.name, raw))

        if not sections:
            self._docs = []
            return

        embeddings = await self._embedder.embed_texts(
            [f"{sec.doc_name} {sec.section_title}\n{sec.text}" for sec in sections]
        )
        docs: list[HybridDocument] = []
        for sec, emb in zip(sections, embeddings, strict=True):
            tokens = tokenize_bilingual(f"{sec.doc_name} {sec.section_title} {sec.text}")
            docs.append(
                HybridDocument(
                    citation=sec.citation,
                    source_type="runbook",
                    doc_name=sec.doc_name,
                    section_title=sec.section_title,
                    text=sec.text,
                    tokens=tokens,
                    token_counts=Counter(tokens),
                    embedding=emb,
                )
            )
        self._docs = docs

    async def aclose(self) -> None:
        await self._embedder.aclose()

    async def search(self, query: str, *, top_k: int = 3) -> list[RetrievedChunk]:
        if not self._docs or not query.strip():
            return []
        [query_emb] = await self._embedder.embed_texts([query])
        return rank_hybrid_candidates(self._docs, query, query_emb, top_k=top_k)

    async def search_with_rewrite(
        self,
        primary_query: str,
        fallback_terms: list[str],
        *,
        top_k: int = 3,
        rewrite_threshold: float = 0.35,
    ) -> tuple[list[RetrievedChunk], list[str], bool]:
        """Agentic RAG 核心：首轮分数不足时自动用报错词/类目/搜索目标改写二次检索。"""
        first_hits = await self.search(primary_query, top_k=top_k)
        queries_used = [primary_query]
        best_first = first_hits[0].rerank_score if first_hits else 0.0

        clean_terms: list[str] = []
        for term in fallback_terms:
            t = term.strip()
            if t and t not in clean_terms:
                clean_terms.append(t)

        rewritten_query = " ".join(clean_terms).strip()
        if (
            best_first >= rewrite_threshold
            or not rewritten_query
            or rewritten_query == primary_query
        ):
            return first_hits, queries_used, False

        second_hits = await self.search(rewritten_query, top_k=top_k)
        queries_used.append(rewritten_query)

        merged: dict[str, RetrievedChunk] = {}
        for chunk in (*first_hits, *second_hits):
            prev = merged.get(chunk.citation)
            if prev is None or chunk.rerank_score > prev.rerank_score:
                merged[chunk.citation] = chunk

        final_hits = sorted(
            merged.values(),
            key=lambda item: (item.rerank_score, item.rrf_score),
            reverse=True,
        )[:top_k]
        return final_hits, queries_used, True


@asynccontextmanager
async def open_runbook_kb(settings: AppSettings) -> AsyncIterator[RunbookKnowledgeBase | None]:
    """根据配置打开 Runbook 知识库；RAG_ENABLED=false 时返回 None。"""
    if not settings.rag_enabled:
        yield None
        return

    embedder: EmbeddingProvider
    if settings.rag_embedding_provider == "openai" and not settings.use_mock_llm:
        embedder = OpenAIEmbeddingProvider(settings)
    else:
        embedder = LocalHashEmbeddingProvider()

    kb = RunbookKnowledgeBase(
        runbooks_dir=settings.rag_runbooks_dir,
        embedding_provider=embedder,
    )
    await kb.initialize()
    try:
        yield kb
    finally:
        await kb.aclose()


def build_hybrid_doc_for_memory(
    *,
    memory_id: str,
    title: str,
    body_text: str,
    embedder: LocalHashEmbeddingProvider,
) -> HybridDocument:
    """为长期记忆条目构建 HybridDocument，供 IncidentMemoryStore 复用同一套混合检索逻辑。"""
    full_text = f"{title}\n{body_text}"
    tokens = tokenize_bilingual(full_text)
    return HybridDocument(
        citation=f"memory:{memory_id}",
        source_type="memory",
        doc_name=memory_id,
        section_title=title,
        text=body_text,
        tokens=tokens,
        token_counts=Counter(tokens),
        embedding=embedder.embed_sync(full_text),
    )


def format_chunks_for_prompt(chunks: list[RetrievedChunk]) -> str:
    if not chunks:
        return "(无)"
    lines: list[str] = []
    for item in chunks:
        lines.append(
            f"- [{item.citation}] ({item.section_title}, rerank={item.rerank_score}):\n"
            f"  {item.snippet}"
        )
    return "\n".join(lines)


def describe_rag_dir(path: Path) -> str:
    resolved = resolve_project_path(path)
    return str(resolved)
