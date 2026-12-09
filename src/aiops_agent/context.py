from __future__ import annotations

import re
from typing import Any

_SIGNAL_LINE_RE = re.compile(
    r"(?:ERROR|FATAL|CRITICAL|WARN|Exception|Error:|Caused by|Traceback|"
    r"^\s+at\s|timed out|timeout|deadlock|OutOfMemory|\bOOM\b|HTTP 5\d\d|\b50[0234]\b)",
    re.IGNORECASE,
)


def _clip_line(line: str, max_line_chars: int) -> str:
    if len(line) <= max_line_chars:
        return line
    if max_line_chars <= 20:
        return line[:max_line_chars]
    return line[: max_line_chars - 17] + "... [line clipped]"


def _hard_head_tail(raw_logs: str, max_chars: int) -> str:
    """单行超长或预算极紧时的硬兜底截取，确保结果严格 <= max_chars。"""
    if len(raw_logs) <= max_chars:
        return raw_logs
    if max_chars <= 80:
        return raw_logs[:max_chars]

    head_budget = max(20, int(max_chars * 0.35))
    tail_budget = max(20, int(max_chars * 0.50))
    omitted = max(0, len(raw_logs) - head_budget - tail_budget)
    marker = f"\n... [省略中间 {omitted} 字符] ...\n"

    available = max_chars - len(marker)
    if available < 20:
        return raw_logs[:max_chars]
    if head_budget + tail_budget > available:
        head_budget = available // 3
        tail_budget = available - head_budget

    return raw_logs[:head_budget] + marker + raw_logs[-tail_budget:]


def smart_truncate_logs(
    raw_logs: str,
    max_chars: int,
    *,
    context_lines: int = 2,
) -> tuple[str, bool]:
    """三段式智能截取超长日志，并严格保证输出长度 <= max_chars。

    为什么不能简单写 `raw_logs[:8000]`：
    Java / 后端线上日志的真实报错和异常堆栈往往出现在文件末尾或中间某段请求里，
    单纯切开头会把最核心的故障证据直接切掉。
    策略：开头背景 (~20%) + 中间高信号异常窗口 (~45%) + 末尾最新堆栈 (~35%)。
    """
    if len(raw_logs) <= max_chars:
        return raw_logs, False

    lines = raw_logs.splitlines()
    if len(lines) <= 4:
        return _hard_head_tail(raw_logs, max_chars), True

    line_cap = max(200, max_chars // 6)
    head_budget = max(120, int(max_chars * 0.18))
    tail_budget = max(160, int(max_chars * 0.33))
    mid_budget = max(120, max_chars - head_budget - tail_budget - 160)

    # 1. 收集开头（保留应用启动与上下文环境）
    head_lines: list[str] = []
    head_chars = 0
    head_end_idx = 0
    for idx, raw_line in enumerate(lines):
        clipped = _clip_line(raw_line, line_cap)
        cost = len(clipped) + 1
        if head_lines and head_chars + cost > head_budget:
            break
        if not head_lines and cost > head_budget:
            return _hard_head_tail(raw_logs, max_chars), True
        head_lines.append(clipped)
        head_chars += cost
        head_end_idx = idx + 1

    # 2. 反向收集末尾（保留最后崩溃时刻的完整堆栈）
    tail_rev: list[str] = []
    tail_chars = 0
    tail_start_idx = len(lines)
    for idx in range(len(lines) - 1, head_end_idx - 1, -1):
        clipped = _clip_line(lines[idx], line_cap)
        cost = len(clipped) + 1
        if tail_rev and tail_chars + cost > tail_budget:
            break
        if not tail_rev and cost > tail_budget:
            return _hard_head_tail(raw_logs, max_chars), True
        tail_rev.append(clipped)
        tail_chars += cost
        tail_start_idx = idx
    tail_lines = list(reversed(tail_rev))

    # 3. 扫描中间区域，提取命中高信号关键词的异常窗口（带前后 context_lines 行）
    merged_windows: list[tuple[int, int]] = []
    if head_end_idx < tail_start_idx:
        for idx in range(head_end_idx, tail_start_idx):
            if not _SIGNAL_LINE_RE.search(lines[idx]):
                continue
            win_start = max(head_end_idx, idx - context_lines)
            win_end = min(tail_start_idx - 1, idx + context_lines)
            if merged_windows and win_start <= merged_windows[-1][1] + 1:
                prev_start, prev_end = merged_windows[-1]
                merged_windows[-1] = (prev_start, max(prev_end, win_end))
            else:
                merged_windows.append((win_start, win_end))

    mid_blocks: list[str] = []
    mid_chars = 0
    last_included_idx = head_end_idx - 1
    for win_start, win_end in merged_windows:
        snippet_lines = [
            f"L{i + 1}: {_clip_line(lines[i], line_cap)}"
            for i in range(win_start, win_end + 1)
        ]
        gap = win_start - last_included_idx - 1
        gap_note = f"... [省略 {gap} 行无关日志] ...\n" if gap > 0 else ""
        block = gap_note + "\n".join(snippet_lines)
        if mid_chars + len(block) + 1 > mid_budget:
            break
        mid_blocks.append(block)
        mid_chars += len(block) + 1
        last_included_idx = win_end

    # 4. 组装三段并严格卡死总字符数 <= max_chars
    sections: list[str] = ["\n".join(head_lines)]
    if mid_blocks:
        sections.append("\n".join(mid_blocks))
        trailing_gap = tail_start_idx - last_included_idx - 1
        if trailing_gap > 0:
            sections.append(f"... [省略 {trailing_gap} 行无关日志] ...")
    else:
        omitted_lines = max(0, tail_start_idx - head_end_idx)
        if omitted_lines > 0:
            sections.append(f"... [省略中间 {omitted_lines} 行日志] ...")
    if tail_lines:
        sections.append("\n".join(tail_lines))

    assembled = "\n".join(sections)
    if len(assembled) > max_chars:
        assembled = _hard_head_tail(assembled, max_chars)
    return assembled, True


def format_history_context(run_history: list[dict[str, Any]], max_rounds: int) -> str:
    """将同会话最近 N 轮结构化排查结论格式化为精简上下文（不含旧原始日志）。"""
    if max_rounds <= 0 or not run_history:
        return ""

    recent = run_history[-max_rounds:]
    blocks: list[str] = ["【同会话历史排查记录（供连续追问参考，请勿照抄旧结论覆盖当前新问题）】"]
    for item in recent:
        idx = item.get("round_index", "?")
        summary = item.get("incident_summary", "")
        severity = item.get("severity", "")
        category = item.get("category", "")
        root_cause = item.get("suspected_root_cause", "")
        decision = item.get("approval_decision", "")
        exec_res = item.get("execution_result", "")
        blocks.append(
            f"- 第 {idx} 轮｜摘要：{summary}\n"
            f"  定级分类：{severity} / {category}\n"
            f"  根因结论：{root_cause}\n"
            f"  审批与处置：{decision or '无'}｜{exec_res}"
        )
    return "\n".join(blocks)


def extract_openai_usage(raw_usage: Any) -> dict[str, int]:
    """提取 Token 用量，同时兼容 OpenAI 标准缓存字段与 DeepSeek 早期缓存字段。"""
    if raw_usage is None:
        return {"prompt_tokens": 0, "completion_tokens": 0, "cached_tokens": 0}

    prompt_tokens = int(getattr(raw_usage, "prompt_tokens", 0) or 0)
    completion_tokens = int(getattr(raw_usage, "completion_tokens", 0) or 0)

    cached_tokens = 0
    prompt_details = getattr(raw_usage, "prompt_tokens_details", None)
    if prompt_details is not None:
        cached_tokens = int(getattr(prompt_details, "cached_tokens", 0) or 0)
    if cached_tokens == 0:
        cached_tokens = int(getattr(raw_usage, "prompt_cache_hit_tokens", 0) or 0)

    return {
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
        "cached_tokens": cached_tokens,
    }


def add_usage_dicts(left: dict[str, int] | None, right: dict[str, int] | None) -> dict[str, int]:
    base = left or {}
    delta = right or {}
    return {
        "prompt_tokens": int(base.get("prompt_tokens", 0)) + int(delta.get("prompt_tokens", 0)),
        "completion_tokens": (
            int(base.get("completion_tokens", 0)) + int(delta.get("completion_tokens", 0))
        ),
        "cached_tokens": int(base.get("cached_tokens", 0)) + int(delta.get("cached_tokens", 0)),
    }


def reduce_usage_dicts(left: dict[str, int] | None, right: dict[str, int] | None) -> dict[str, int]:
    """LangGraph 并发安全 Reducer：并行上报 Token 时累加，新轮次传 __reset__ 清零。"""
    if right and right.get("__reset__"):
        return {
            "prompt_tokens": int(right.get("prompt_tokens", 0)),
            "completion_tokens": int(right.get("completion_tokens", 0)),
            "cached_tokens": int(right.get("cached_tokens", 0)),
        }
    return add_usage_dicts(left, right)
