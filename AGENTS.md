# Repository Guidelines

## Project Overview

An MCP server (`mcp.server.fastmcp.FastMCP`, `mcp[cli]>=1.26`) that lets LLM clients explore SDMX 2.1 statistical APIs step by step: dataflows, then structure, codes, availability, query building, and probing. It fetches only what each step needs, instead of pulling `references=all`. It exposes 20 tools, 4 resources (`sdmx://…`) and 4 prompts.

A separate service, `monitor/`, is a FastAPI health monitor. It checks the deployed gateway over MCP and checks each provider directly. It never imports gateway code.

Both are deployed on Railway. The hosted gateway is `https://sdmx-mcp-gateway-production.up.railway.app/mcp`.

## Architecture & Data Flow

```
MCP call → @mcp.tool wrapper (main_server.py)
  → _resolve_client(ctx, endpoint)              main_server.py:201
  → AppContext.get_session(ctx) → SessionState  app_context.py / session_manager.py
  → SessionState.get_or_create_client(key)      one SDMXProgressiveClient per endpoint per session
  → tools/*.py impl (returns dict)              lazily imported inside the wrapper
  → SDMXProgressiveClient (httpx.AsyncClient)   sdmx_progressive_client.py
  → SDMX-ML parsed with xml.etree + utils.SDMX_NAMESPACES
  → wrapper converts dict → Pydantic model      models/schemas.py
```

- **Two-layer tools.** Every `@mcp.tool()`, `@mcp.resource()` and `@mcp.prompt()` is registered in `main_server.py`. A wrapper resolves the client, imports its impl inside the function body (`from tools.sdmx_tools import list_dataflows as list_dataflows_impl`), then maps the returned dict onto a schema. Some tools have no impl module; their logic is inline in `main_server.py`:
  - `get_code_usage`, `check_time_availability`, `find_code_usage_across_dataflows`, `compare_dataflow_dimensions`
  - `get_structure_diagram`, `compare_structures`, and the endpoint tools
- **Impl modules:**
  - `tools/sdmx_tools.py`: listing, structure, codes, availability, validation, key/URL building.
  - `tools/probing_tools.py`: `probe_data_url`, `suggest_nonempty_queries`.
  - `tools/reference_metadata.py`: reference metadata.
  - `tools/developer_tools.py` is unreferenced. It is dead code.
- **Endpoints.** `config.py:SDMX_ENDPOINTS` is the provider registry: SPC (default), FBOS, SBS, ECB, UNICEF, IMF, OECD, ESTAT, ILO, ABS, BIS, STATSNZ, BAFFELAN. Each entry also holds the provider's quirks (`constraints.single_flow/bulk`, `references_support`, `auth`, `default_query_params`, `data_formats`, `metadata`, `dataflow_agency`). Put new provider behaviour in this config, not in `if ep == "X"` branches. Endpoints cannot be switched at runtime:
  - `SDMX_ENDPOINT` sets the session default once, at startup.
  - A single call can target another provider by passing `endpoint="ECB"`.
- **Sessions.**
  - `SessionManager` keys sessions by `Mcp-Session-Id`; STDIO uses `"default"`.
  - Each `SessionState` holds a client pool, `known_dataflows` (used for endpoint-mismatch hints, `_maybe_mismatch_hint`), and a `probe_cache`. All are guarded by `threading.Lock`.
  - `cleanup_expired_sessions()` has no production caller.
- **Caches.**
  - The dataflow-listing cache is module-level and shared across sessions: `_dataflow_cache` in `sdmx_progressive_client.py`, 32 entries, TTL `DATAFLOW_CACHE_TTL_S` (default 900), per-key asyncio locks. `fresh=True` bypasses it.
  - `version_cache` and `_cache` are per client.
  - `tools/probing_tools._probe_cache` is a module-level fallback, used only when no session cache is passed.
- **Monitor (`monitor/`).**
  - `main.py` holds the `create_app()` FastAPI app and the APScheduler job. `cycle.py:run_cycle` runs one round of checks:
    - `checks_gateway.py` calls the gateway over MCP: `list_dataflows(fresh=True)`, `probe_data_url`, `list_available_endpoints`.
    - `checks_direct.py` calls the providers directly.
    - `contracts*.py` holds behavioural assertions.
  - `derive.py:derive_status` computes each provider's status. `storage.py:Store` is SQLite in WAL mode.
  - Schema changes must go through `Store._migrate`.
  - `monitor/endpoints_config.py` duplicates the gateway's endpoint list on purpose, so drift between the two can be detected.

## Key Directories

- `/` (repo root): gateway modules live flat at the root and import each other by top-level name (`from config import …`). There is no package. Run everything from the repo root.
- `tools/`: tool implementations, which return plain dicts.
- `models/`: `schemas.py` holds the Pydantic tool outputs; `sdmx_types.py` holds internal TypedDicts.
- `prompts/`, `resources/`: plain-string content wrapped by `main_server.py`.
- `tests/unit`, `tests/integration`: offline tests. `tests/e2e`: live network tests. `tests/scripts`: manual print-driven scripts with no assertions; they are not real tests.
- `monitor/`: a separate uv project, with its own `pyproject.toml`, `uv.lock`, `tests/`, `Dockerfile` and `railway.json`.
- `docs/monitor/`: `incidents.md` and `triage-state.json`, written by the `.claude/skills/monitor-triage` scheduled agent. Commits prefixed `ALERT:` or `monitor triage:` come from that agent.

## Development Commands

```bash
uv sync --extra dev                                   # dev tools are an extra, not a dependency group
uv run python main_server.py                          # STDIO (default)
uv run python main_server.py --transport streamable-http --port 8000 [--stateless] [--json-response] [--debug]
uv run mcp dev ./main_server.py                       # MCP Inspector

uv run pytest tests/unit tests/integration            # offline suite (~365 tests, a few seconds)
uv run pytest tests/unit/test_probing.py::test_name   # single test
uv run pytest tests/e2e                               # live providers
uv run ruff check <changed files>                     # the repo baseline is not lint-clean (mostly tests/scripts)

cd monitor && uv sync --extra dev && uv run pytest    # monitor suite, must run with monitor/ as cwd
cd monitor && uv run uvicorn main:app                 # run the monitor locally
```

Bare `uv run pytest` from the root runs `tests/` (`testpaths`) minus `tests/scripts` (`--ignore` in `addopts`), so it includes the live `tests/e2e`. Never point one pytest run at both `tests/` and `monitor/tests`: both are packages named `tests`.

## Code Conventions & Common Patterns

- Python ≥3.12 syntax (`X | None`, built-in generics). Ruff: line length 100, rules `E,F,I,W`. No type checker or formatter is configured.
- **Tool signatures.** Keep the exact parameter list of a tool (`list_dataflows` shown here):

  ```python
  @mcp.tool()
  async def list_dataflows(..., endpoint: str | None = None, fresh: bool = False,
                           ctx: Context[Any, Any, Any] | None = None) -> DataflowListResult:
  ```

  - `ctx` comes last and is optional. `endpoint` is the per-call override.
  - The return type is a schema from `models/schemas.py`. `get_codelist` still returns a `dict`.
  - The tool docstring is what the LLM reads as the tool description, so keep its `Args:` and `Returns:` sections accurate and instructive.
- **Errors are returned as data, not raised.**
  - Impl dicts carry an `"error"` key. Wrappers turn it into a result with `next_step="Error: …"`.
  - `Error:`-prefixed notes separate an unknown ID from an empty result.
  - Only `_resolve_client` raises `ValueError`: for an unknown endpoint, or for an explicit `endpoint` passed when there is no AppContext.
  - `ErrorResult` exists in `models/schemas.py` but nothing uses it.
- **Keep these semantics distinct:**
  - Probe and availability results separate `inconclusive` (HTTP 204, an HTML error page, a timeout) from `empty`.
  - `declared_empty` is separate from "missing".
  - `next_step` states the cache age.
- **Async throughout.** Use `ctx.info(...)` and `ctx.report_progress(...)` for progress.
- **Logging.** Use `logging` to stderr only. Never `print` or write to stdout in server code, because it corrupts the STDIO transport.
- **Environment.** Settings are read from the environment at import time (`config.py`, `sdmx_progressive_client.py`). Nothing loads `.env` automatically.
  - `SDMX_BASE_URL` only affects the fallback path when there is no AppContext.
  - `SDMX_STATSNZ_KEY` is sent as the `Ocp-Apim-Subscription-Key` header.
  - HTTP mode builds its DNS-rebinding allowlist from `MCP_ALLOWED_HOSTS` and `RAILWAY_*_DOMAIN`.

## Important Files

- `main_server.py`: entry point (`main()` near the end), FastMCP instance (~L119), `_resolve_client`, and every registration. It is about 200 KB, so read it in ranges or grep for `@mcp.tool`.
- `config.py`: `SDMX_ENDPOINTS`, `get_dataflow_agency`, and the environment overrides.
- `sdmx_progressive_client.py`: the HTTP client, auth headers, dataflow cache, and `clear_dataflow_cache()`.
- `session_manager.py`, `app_context.py`: per-session state and the lifespan.
- `utils.py`: `SDMX_NAMESPACES` and shared helpers.
- `pyproject.toml`: the single pytest config (`[tool.pytest.ini_options]`); do not add a `pytest.ini`, it would shadow it. `Dockerfile` runs streamable-http on `${PORT:-8000}`.
- `git stash list`: `shelved: BAFFELAN training endpoint …` holds a removed temporary training endpoint and an OECD probe-retry patch whose quirk no longer reproduces. Leave it unless asked.

## Runtime/Tooling Preferences

- Use uv, with `uv.lock` committed and `uv run …` for every command. Python is 3.12 (`.python-version`).
- `mcp` is capped `<2` in `pyproject.toml`, `requirements.txt` and `monitor/pyproject.toml`: SDK v2 removes `mcp.server.fastmcp`. Lift the cap only as part of the v2 migration.
- `requirements.txt` is a hand-maintained mirror of the core dependencies. Update it whenever `pyproject.toml` dependencies change.
- The Docker image uses `uv sync --frozen --no-dev`. Keep `uv.lock` in sync (`uv lock`) after any dependency change.
- There is no CI and no pre-commit. Run the checks yourself.

## Testing & QA

- Root stack: pytest 9, pytest-asyncio 1.3, respx, pytest-cov.
- Config lives only in `pyproject.toml`: `asyncio_mode = "auto"` (no `@pytest.mark.asyncio` needed, though existing tests carry it), `--strict-markers`, and `tests/scripts` ignored. Markers (`unit`, `integration`, `e2e`, `slow`) are registered in `tests/conftest.py`. The monitor suite has its own equivalent config in `monitor/pyproject.toml`.
- `tests/conftest.py` has an autouse fixture that clears the module-level dataflow cache. The probe tests clear `tools.probing_tools._probe_cache`. New tests that touch cached paths must stay isolated the same way.
- Mocking patterns:
  - Unit tests: `patch.object(client, "_get_session")` with `AsyncMock`.
  - Integration tests: `MagicMock(spec=SDMXProgressiveClient)`; patch names in the module where they are looked up (`patch("tools.sdmx_tools.get_dataflow_structure")`, `patch("main_server._fetch_constraint_info")`).
  - HTTP: `@respx.mock` with `respx.get(url).respond(...)`. Build the client inside the mock.
- To call tool wrappers with `endpoint=` in-process, build `SessionManager(default_endpoint_key="SPC")` + `AppContext` and a `_FakeCtx`. See `tests/integration/test_cross_endpoint_tools.py`.
- Live tests:
  - `tests/e2e/test_multiendpoint_smoke*.py` skips itself when SPC or ECB is unreachable.
  - `tests/e2e/test_live_api.py` has no such guard.
  - Never add live-network tests to `unit/` or `integration/`.
- Test names describe behaviour (`test_a_204_is_inconclusive_not_absence`). Regression tests explain the bug in their docstring.
- There is no coverage threshold. Run `uv run pytest tests/unit tests/integration --cov=. --cov-report=html` when coverage is wanted.
