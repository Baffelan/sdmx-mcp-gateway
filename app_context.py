"""
Application Context and Lifespan Management for SDMX MCP Gateway.

The MCP 2026-07-28 protocol has no sessions, and the SDK v2 enters the
server lifespan once per process. All state therefore lives in one
process-wide `GatewayState`: a pool of SDMX clients keyed by endpoint, a
registry of dataflows seen per endpoint (for mismatch hints), and the
probe_data_url result cache. Everything cached here is derived from public
statistics, so sharing it across callers is safe.

Usage:
    mcp = MCPServer("SDMX Gateway", lifespan=app_lifespan)

    @mcp.tool()
    async def my_tool(ctx: Context) -> str:
        app_ctx = ctx.request_context.lifespan_context
        client = await app_ctx.get_client()
        ...

Note: Logging is intentionally minimal in this module to avoid
interfering with STDIO transport JSON-RPC communication.
"""

from __future__ import annotations

import asyncio
import logging
import os
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from code_mode import CodeModeRunner, code_mode_enabled
from sdmx_progressive_client import SDMXProgressiveClient
from tools.probing_tools import ProbeCache, new_probe_cache

if TYPE_CHECKING:
    from mcp.server.mcpserver import MCPServer

logger = logging.getLogger(__name__)


@dataclass
class GatewayState:
    """
    Process-wide gateway state.

    Holds a pool of SDMX clients keyed by endpoint (lazily created on first
    use), the default endpoint pointer, the dataflow registry and the probe
    cache.

    Thread safety:
        known_dataflows and probe_cache mutations go through `lock`, which
        makes register_dataflow's setdefault+add and probe-cache put/get
        race-free under real thread concurrency. Client-pool operations
        (clients / pending) are serialised by the async-only asyncio.Task
        dance in get_or_create_client.
    """

    default_endpoint_key: str
    clients: dict[str, SDMXProgressiveClient] = field(default_factory=dict)
    pending: dict[str, asyncio.Task[SDMXProgressiveClient]] = field(default_factory=dict)
    known_dataflows: dict[str, set[str]] = field(default_factory=dict)
    # probe_data_url result cache. Process-wide: probes only read public
    # statistics, so one caller's cached result is valid for every caller.
    probe_cache: ProbeCache = field(default_factory=new_probe_cache)
    # Guards concurrent mutations of known_dataflows and probe_cache.
    lock: threading.Lock = field(default_factory=threading.Lock, repr=False, compare=False)

    async def get_or_create_client(self, endpoint_key: str) -> SDMXProgressiveClient:
        """
        Return the pool client for endpoint_key, creating one if needed.

        Safe under concurrent callers: the first one starts creation,
        subsequent concurrent callers await the same Task.
        """
        if endpoint_key in self.clients:
            return self.clients[endpoint_key]
        if endpoint_key in self.pending:
            return await self.pending[endpoint_key]

        from config import SDMX_ENDPOINTS

        cfg = SDMX_ENDPOINTS[endpoint_key]

        async def _build() -> SDMXProgressiveClient:
            return SDMXProgressiveClient(
                base_url=cfg["base_url"],
                agency_id=cfg["agency_id"],
                endpoint_key=endpoint_key,
            )

        task = asyncio.create_task(_build())
        self.pending[endpoint_key] = task
        try:
            client = await task
            self.clients[endpoint_key] = client
            return client
        finally:
            self.pending.pop(endpoint_key, None)

    def register_dataflow(self, endpoint_key: str, dataflow_id: str) -> None:
        """Record that dataflow_id is known to exist on endpoint_key.

        setdefault+add has a yield window between the two steps, so two
        concurrent calls for a missing endpoint_key could each create a
        fresh set and one loses its addition. The lock serialises both.
        """
        with self.lock:
            self.known_dataflows.setdefault(endpoint_key, set()).add(dataflow_id)

    def snapshot_known_dataflows(self) -> dict[str, frozenset[str]]:
        """Return a shallow copy of known_dataflows with frozen values.

        Readers iterating to build mismatch hints use this rather than
        `known_dataflows.items()` to avoid `RuntimeError: dictionary changed
        size during iteration` when a concurrent register_dataflow lands.
        """
        with self.lock:
            return {ep: frozenset(flows) for ep, flows in self.known_dataflows.items()}

    async def close(self) -> None:
        """Close every client whose HTTP session was opened."""
        targets = [c for c in self.clients.values() if c.session is not None]
        if targets:
            results = await asyncio.gather(
                *(c.close() for c in targets),
                return_exceptions=True,
            )
            for r in results:
                if isinstance(r, BaseException):
                    logger.warning("client.close() failed: %s", r)
        self.clients.clear()


@dataclass
class AppContext:
    """
    Application context holding shared resources.

    Created once per process by `app_lifespan` and reachable from every
    handler via `ctx.request_context.lifespan_context`.

    Attributes:
        state: Process-wide client pool, dataflow registry and probe cache
        global_config: Server-wide configuration settings
        code_mode: Sandbox runner for run_sdmx_script; None unless SDMX_CODE_MODE=1
    """

    state: GatewayState
    global_config: dict[str, Any] = field(default_factory=dict)
    code_mode: CodeModeRunner | None = None

    async def get_client(self, endpoint_key: str | None = None) -> SDMXProgressiveClient:
        """Return a pooled SDMX client (process default endpoint when None)."""
        return await self.state.get_or_create_client(
            endpoint_key or self.state.default_endpoint_key
        )

    def get_endpoint_info(self) -> dict[str, Any]:
        """Details of the process default endpoint."""
        from config import SDMX_ENDPOINTS

        key = self.state.default_endpoint_key
        cfg = SDMX_ENDPOINTS[key]
        return {
            "key": key,
            "name": cfg["name"],
            "base_url": cfg["base_url"],
            "agency_id": cfg["agency_id"],
            "description": cfg.get("description", ""),
        }


@asynccontextmanager
async def app_lifespan(server: MCPServer) -> AsyncIterator[AppContext]:
    """
    Build the process-wide AppContext and close pooled clients on shutdown.

    The default endpoint comes from SDMX_ENDPOINT (default "SPC") and is
    validated here so a bad value fails at startup, not on first tool call.
    """
    _ = server  # required by the lifespan protocol

    from config import SDMX_ENDPOINTS

    default_endpoint = os.getenv("SDMX_ENDPOINT", "SPC")
    if default_endpoint not in SDMX_ENDPOINTS:
        raise ValueError(
            f"Unknown endpoint: {default_endpoint}. Available: {', '.join(SDMX_ENDPOINTS)}"
        )

    state = GatewayState(default_endpoint_key=default_endpoint)
    context = AppContext(
        state=state,
        global_config={
            "default_endpoint": default_endpoint,
            "server_name": "SDMX Data Gateway",
        },
    )

    if code_mode_enabled():
        context.code_mode = CodeModeRunner()
        await context.code_mode.start()

    try:
        yield context
    finally:
        # No logging here to avoid STDIO interference.
        if context.code_mode is not None:
            await context.code_mode.close()
        await state.close()
