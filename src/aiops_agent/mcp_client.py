from __future__ import annotations

import asyncio
import concurrent.futures
import sys
import threading
from collections.abc import AsyncIterator, Callable, Coroutine
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
from typing import Any, Protocol, TypeVar

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from pydantic import BaseModel, Field

from aiops_agent.config import AppSettings

_T = TypeVar("_T")


def resolve_project_path(raw: Path) -> Path:
    """解析相对路径：优先匹配当前工作目录，否则回退到 aiops-rca-agent 项目根目录。"""
    expanded = raw.expanduser()
    if expanded.is_absolute():
        return expanded.resolve()
    if expanded.exists():
        return expanded.resolve()
    project_root = Path(__file__).resolve().parents[2]
    return (project_root / expanded).resolve()


def _resolve_server_python(server_dir: Path, explicit: str | None) -> tuple[str, list[str]]:
    if explicit:
        return explicit, ["-m", "mini_agent.mcp_server"]
    win_py = server_dir / ".venv" / "Scripts" / "python.exe"
    if win_py.exists():
        return str(win_py), ["-m", "mini_agent.mcp_server"]
    posix_py = server_dir / ".venv" / "bin" / "python"
    if posix_py.exists():
        return str(posix_py), ["-m", "mini_agent.mcp_server"]
    return (
        "uv",
        [
            "run",
            "--offline",
            "--directory",
            str(server_dir),
            "python",
            "-m",
            "mini_agent.mcp_server",
        ],
    )


class CodeToolResult(BaseModel):
    tool_name: str
    arguments: dict[str, Any] = Field(default_factory=dict)
    ok: bool
    output: str


class CodeInspector(Protocol):
    """代码核验客户端接口（等价 Java interface，便于挂载真实 MCP Server 或空降级实现）。"""

    @property
    def enabled(self) -> bool: ...

    async def list_tools(self) -> list[dict[str, Any]]: ...

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> CodeToolResult: ...


class NullCodeInspector:
    """未开启 Code MCP 时的优雅降级空实现（零子进程开销）。"""

    @property
    def enabled(self) -> bool:
        return False

    async def list_tools(self) -> list[dict[str, Any]]:
        return []

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> CodeToolResult:
        return CodeToolResult(
            tool_name=name,
            arguments=arguments,
            ok=False,
            output="Code MCP is disabled (CODE_MCP_ENABLED=false).",
        )


class _ThreadedProactorRunner:
    """Windows SelectorEventLoop 专用桥接器。

    为什么需要它：
    Windows 上 psycopg 异步连接池强制使用 SelectorEventLoop，但 SelectorEventLoop
    不支持 asyncio.create_subprocess_exec（调用会抛 NotImplementedError）。
    把 MCP stdio 子进程放在独立的 ProactorEventLoop 后台线程里运行，两者就能共存。
    """

    def __init__(self) -> None:
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._ready = threading.Event()

    def start(self) -> None:
        def _target() -> None:
            loop = asyncio.ProactorEventLoop()  # type: ignore[attr-defined]
            asyncio.set_event_loop(loop)
            self._loop = loop
            self._ready.set()
            loop.run_forever()
            loop.close()

        self._thread = threading.Thread(
            target=_target,
            name="mcp-proactor-bridge",
            daemon=True,
        )
        self._thread.start()
        self._ready.wait(timeout=5.0)
        if self._loop is None:
            raise RuntimeError("Failed to start Windows ProactorEventLoop bridge for MCP stdio.")

    def submit(self, coro: Coroutine[Any, Any, _T]) -> concurrent.futures.Future[_T]:
        if self._loop is None:
            raise RuntimeError("Proactor bridge loop is not running.")
        return asyncio.run_coroutine_threadsafe(coro, self._loop)

    def call_soon(self, callback: Callable[..., Any], *args: Any) -> None:
        if self._loop is not None and not self._loop.is_closed():
            self._loop.call_soon_threadsafe(callback, *args)

    async def run(self, coro: Coroutine[Any, Any, _T]) -> _T:
        return await asyncio.wrap_future(self.submit(coro))

    def stop(self) -> None:
        if self._loop is not None and not self._loop.is_closed():
            self._loop.call_soon_threadsafe(self._loop.stop)
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=3.0)


class StdioCodeMCPClient:
    """通过标准 MCP stdio 协议拉起 mini-research-agent 并执行只读代码检索。"""

    def __init__(
        self,
        *,
        server_dir: Path,
        workspace_dir: Path,
        timeout_seconds: float = 15.0,
        python_executable: str | None = None,
    ) -> None:
        self._server_dir = server_dir
        self._workspace_dir = workspace_dir
        self._timeout_seconds = timeout_seconds
        self._python_executable = python_executable

        self._exit_stack: AsyncExitStack | None = None
        self._session: ClientSession | None = None
        self._lock: asyncio.Lock | None = None
        self._bridge: _ThreadedProactorRunner | None = None
        self._worker_fut: concurrent.futures.Future[None] | None = None
        self._stop_event: asyncio.Event | None = None

    @property
    def enabled(self) -> bool:
        return True

    def _build_server_params(self) -> StdioServerParameters:
        cmd, base_args = _resolve_server_python(self._server_dir, self._python_executable)
        return StdioServerParameters(
            command=cmd,
            args=[*base_args, "--workspace", str(self._workspace_dir)],
            cwd=str(self._server_dir),
        )

    async def _open_session(self) -> None:
        # 注意：anyio CancelScope 必须在同一个 asyncio.Task 中 enter 和 exit，
        # 因此不可用 asyncio.wait_for() 包裹 enter_async_context(stdio_client(...))。
        params = self._build_server_params()
        stack = AsyncExitStack()
        try:
            read_stream, write_stream = await stack.enter_async_context(stdio_client(params))
            session = await stack.enter_async_context(ClientSession(read_stream, write_stream))
            await asyncio.wait_for(session.initialize(), timeout=self._timeout_seconds)
            self._exit_stack = stack
            self._session = session
            self._lock = asyncio.Lock()
        except Exception:
            await stack.aclose()
            raise

    async def _close_session(self) -> None:
        if self._exit_stack is not None:
            await self._exit_stack.aclose()
            self._exit_stack = None
            self._session = None
            self._lock = None

    async def _run_bridged_session(
        self,
        ready_fut: concurrent.futures.Future[None],
        stop_box: list[asyncio.Event],
    ) -> None:
        """在桥接线程中用同一个 Task 持有整个 MCP stdio 会话生命周期，满足 anyio 亲和性。"""
        params = self._build_server_params()
        stop_event = asyncio.Event()
        stop_box.append(stop_event)
        try:
            async with (
                stdio_client(params) as (read_stream, write_stream),
                ClientSession(read_stream, write_stream) as session,
            ):
                await asyncio.wait_for(session.initialize(), timeout=self._timeout_seconds)
                self._session = session
                self._lock = asyncio.Lock()
                if not ready_fut.done():
                    ready_fut.set_result(None)
                await stop_event.wait()
        except Exception as exc:
            if not ready_fut.done():
                ready_fut.set_exception(exc)
            else:
                raise
        finally:
            self._session = None
            self._lock = None

    async def _list_tools_direct(self) -> list[dict[str, Any]]:
        if self._session is None or self._lock is None:
            raise RuntimeError("StdioCodeMCPClient is not connected.")
        async with self._lock:
            resp = await asyncio.wait_for(
                self._session.list_tools(),
                timeout=self._timeout_seconds,
            )
        return [
            {
                "name": tool.name,
                "description": tool.description or "",
                "input_schema": tool.input_schema or {"type": "object", "properties": {}},
            }
            for tool in resp.tools
        ]

    async def _call_tool_direct(self, name: str, arguments: dict[str, Any]) -> CodeToolResult:
        if self._session is None or self._lock is None:
            raise RuntimeError("StdioCodeMCPClient is not connected.")
        async with self._lock:
            try:
                result = await asyncio.wait_for(
                    self._session.call_tool(name, arguments),
                    timeout=self._timeout_seconds,
                )
            except TimeoutError:
                return CodeToolResult(
                    tool_name=name,
                    arguments=arguments,
                    ok=False,
                    output=f"MCP tool '{name}' timed out after {self._timeout_seconds:.1f}s.",
                )
            except Exception as exc:
                return CodeToolResult(
                    tool_name=name,
                    arguments=arguments,
                    ok=False,
                    output=f"MCP tool '{name}' failed ({type(exc).__name__}): {exc}",
                )

        chunks: list[str] = []
        for block in getattr(result, "content", []) or []:
            text = getattr(block, "text", None)
            if isinstance(text, str):
                chunks.append(text)
        return CodeToolResult(
            tool_name=name,
            arguments=arguments,
            ok=not bool(getattr(result, "is_error", False)),
            output="\n".join(chunks),
        )

    async def __aenter__(self) -> StdioCodeMCPClient:
        if not self._server_dir.exists():
            raise FileNotFoundError(f"Code MCP server dir not found: {self._server_dir}")
        if not self._workspace_dir.exists():
            raise FileNotFoundError(f"Code MCP workspace dir not found: {self._workspace_dir}")

        selector_cls = getattr(asyncio, "SelectorEventLoop", None)
        needs_bridge = (
            sys.platform == "win32"
            and selector_cls is not None
            and isinstance(asyncio.get_running_loop(), selector_cls)
        )
        if needs_bridge:
            bridge = _ThreadedProactorRunner()
            bridge.start()
            self._bridge = bridge
            ready_fut: concurrent.futures.Future[None] = concurrent.futures.Future()
            stop_box: list[asyncio.Event] = []
            worker_fut = bridge.submit(self._run_bridged_session(ready_fut, stop_box))
            self._worker_fut = worker_fut
            try:
                await asyncio.wait_for(
                    asyncio.wrap_future(ready_fut),
                    timeout=self._timeout_seconds + 5.0,
                )
                self._stop_event = stop_box[0] if stop_box else None
            except Exception:
                if stop_box:
                    bridge.call_soon(stop_box[0].set)
                else:
                    worker_fut.cancel()
                bridge.stop()
                self._bridge = None
                self._worker_fut = None
                self._stop_event = None
                raise
        else:
            await self._open_session()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if self._bridge is not None:
            try:
                if self._stop_event is not None:
                    self._bridge.call_soon(self._stop_event.set)
                if self._worker_fut is not None:
                    await asyncio.wait_for(
                        asyncio.wrap_future(self._worker_fut),
                        timeout=self._timeout_seconds + 5.0,
                    )
            finally:
                self._bridge.stop()
                self._bridge = None
                self._worker_fut = None
                self._stop_event = None
        else:
            await self._close_session()

    async def list_tools(self) -> list[dict[str, Any]]:
        if self._bridge is not None:
            return await self._bridge.run(self._list_tools_direct())
        return await self._list_tools_direct()

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> CodeToolResult:
        if self._bridge is not None:
            return await self._bridge.run(self._call_tool_direct(name, arguments))
        return await self._call_tool_direct(name, arguments)


@asynccontextmanager
async def open_code_inspector(settings: AppSettings) -> AsyncIterator[CodeInspector]:
    """根据配置打开 Code MCP Client；未启用时返回 NullCodeInspector 优雅降级。"""
    if not settings.code_mcp_enabled:
        yield NullCodeInspector()
        return

    server_dir = resolve_project_path(settings.code_mcp_server_dir)
    workspace_dir = resolve_project_path(settings.code_mcp_workspace)
    async with StdioCodeMCPClient(
        server_dir=server_dir,
        workspace_dir=workspace_dir,
        timeout_seconds=settings.code_mcp_timeout_seconds,
    ) as client:
        yield client
