# Repository Guidelines

## Project Overview

An MCP server (`mcp.server.mcpserver.MCPServer`, MCP Python SDK v2, `mcp[cli]>=2.3,<3`) that lets LLM clients explore SDMX 2.1 statistical APIs step by step: dataflows, then structure, codes, availability, query building, and probing. It fetches only what each step needs, instead of pulling `references=all`. It exposes 21 read-only tools (plus `more_tools` in the short listing, see Tool listings, and the experimental `run_sdmx_script`, see Code mode), 4 resources (`sdmx://…`) and 4 prompts. It serves both 2025-era clients (handshake) and 2026-07-28 stateless clients; the monitor and SDMx Surfer still use 2025-era clients. Production runs `--stateless` (Dockerfile): no session IDs, so a redeploy cannot strand a client with "Session not found"; keep it that way, since no tool relies on per-session state.

A separate service, `monitor/`, is a FastAPI health monitor. It checks the deployed gateway over MCP and checks each provider directly. It never imports gateway code.

Both are deployed on Railway. The hosted gateway is `https://sdmx-mcp-gateway-production.up.railway.app/mcp`.

- **Gateway deploys** come from pushes to `main` on `Baffelan/sdmx-mcp-gateway`, built with the root `Dockerfile`. The service's Watch Paths limit them to files that go into the image: `/*.py`, `/tools/**`, `/models/**`, `/prompts/**`, `/resources/**`, `/pyproject.toml`, `/uv.lock`, `/requirements.txt`, `/Dockerfile`, `/.dockerignore`, `/.python-version`. A new runtime file or directory must be added there, and must not be excluded by `.dockerignore` (which keeps `docs/`, `monitor/`, `tests/` and `.claude/` out of the image).
- **The monitor service is not connected to the repo**: it is deployed by `railway up` from `monitor/`, so pushes never redeploy it.

## Architecture & Data Flow

```
MCP call → @mcp.tool wrapper (main_server.py)
  → _resolve_client(ctx, endpoint)              main_server.py
  → AppContext.state → GatewayState             app_context.py (one per process)
  → GatewayState.get_or_create_client(key)      one SDMXProgressiveClient per endpoint per process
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
  - `tools/probing_tools.py`: `probe_data_url`, `suggest_nonempty_queries` (probes `SUGGEST_AT_ONCE` alternatives at a time within `SUGGEST_TIME_LIMIT_S`; one the provider did not answer for is named in the notes, never passed off as empty).
  - `tools/find_data.py`: `find_data`, `describe_data`, plus reading names in filters (`read_filters`) and explaining empty queries (`explain_empty`) for `get_observations`.
  - `tools/observations.py`: `get_observations`, the only tool meant to supply figures for an answer.
  - `tools/reference_metadata.py`: reference metadata.
  - `tools/developer_tools.py` is unreferenced. It is dead code.
- **Endpoints.** `config.py:SDMX_ENDPOINTS` is the provider registry: SPC (default), FBOS, SBS, ECB, UNICEF, IMF, OECD, ESTAT, ILO, ABS, BIS, STATSNZ, FSO, STATEC, NBB. Each entry also holds the provider's quirks (`constraints.single_flow/bulk`, `references_support`, `auth`, `default_query_params`, `data_formats`, `metadata`, `dataflow_agency`). Put new provider behaviour in this config, not in `if ep == "X"` branches. Endpoints cannot be switched at runtime:
  - Only production dissemination services that serve data belong here: no development, QA or pre-production instances, and no registries that hold structures only. A new endpoint also needs a monitor entry (`monitor/endpoints_config.py`, `monitor/contracts_config.py`) or the drift guard flags it.
  - `SDMX_ENDPOINT` sets the server default once, at startup (`app_lifespan` rejects unknown keys).
  - A single call can target another provider by passing `endpoint="ECB"`.
- **State is process-wide, not per session.** MCP 2026-07-28 has no sessions and SDK v2 enters the lifespan once per process, so there is no session layer.
  - `GatewayState` (`app_context.py`) holds the client pool, `known_dataflows` (endpoint-mismatch hints, `_maybe_mismatch_hint`) and `probe_cache`, guarded by `GatewayState.lock`.
  - Do not reintroduce per-session state keyed by `Mcp-Session-Id`; cross-call state, if ever needed, should be a server-minted handle passed as a tool argument (SEP-2567).
- **Caches.** Every cache of provider answers is a `TtlCache` (`ttl_cache.py`): bounded, and expiring after `SDMX_CACHE_TTL_S` (default 900). Stale metadata misleads silently (a relabelled code, a new DSD version, a query that has since received data), so never add a cache without expiry.
  - The dataflow-listing cache is module-level and shared across sessions: `_dataflow_cache` in `sdmx_progressive_client.py`, 32 entries, per-key asyncio locks. `fresh=True` bypasses it.
  - `version_cache` and `_cache` are per client (512 entries each).
  - `tools/probing_tools._probe_cache` is a module-level fallback, used only when no explicit cache is passed; the server passes `GatewayState.probe_cache`. Both come from `new_probe_cache()` (1000 entries).
  - Tests move cache time with `monkeypatch.setattr(ttl_cache, "_clock", ...)`, never by patching `time.monotonic`, which the event loop also reads.
- **Code mode (experimental, `code_mode.py`).** `run_sdmx_script(code)` runs an LLM-written script in a Monty sandbox (pydantic-monty worker subprocess: no filesystem, network or env). The query tools are host functions in an importable `sdmx` module (`await sdmx.list_dataflows(...)`, `asyncio.gather` for parallel calls); the script's last expression is the result.
  - Off by default. `SDMX_CODE_MODE=1` adds the tool; `SDMX_CODE_MODE=only` lists only it (the query tools stay callable inside the sandbox). Needs the `codemode` extra.
  - `CODE_MODE_TOOLS` in `main_server.py` lists the exposed tools; `tests/integration/test_code_mode_tools.py` fails when a new tool is missing from it.
  - `CodeModeRunner` limits per script: 25 host calls, 4 in flight, 60 s wall clock, 128 MiB heap, 16 KiB print output. Host exceptions surface in the script as catchable `RuntimeError("sdmx.<name> failed: …")`.
  - `render_api()` generates the tool description from the bound tools' signatures and docstrings, so tool docstrings feed code mode too.
- **Tool listings (`tool_list_middleware.py`).** Clients re-send the tool list to the model on every step, so its size dominates cost.
  - `full` (`/mcp?tools=full`) lists every tool except the `CORE_ONLY` ones.
  - `core`, the default, lists four entry points (`CORE_TOOLS`): `find_data`, `describe_data`, `get_observations`, and `more_tools`, which describes and runs the rest. It has its own server instructions (`_CORE_INSTRUCTIONS`). `CORE_ONLY` tools are absent from the full list and from code mode. `SDMX_TOOL_PROFILE` changes the default.
  - `surfer` (`/mcp?tools=surfer`, `SURFER_TOOLS`) lists what SDMx Surfer uses, copied from the gateway contract in `sdmx-surfer-core`; its code looks a tool up in the listing before calling it, so a tool missing there breaks a Surfer page. It leaves out `get_observations` (Surfer's panels fetch the figures) and `more_tools`: a hint naming either is dropped for a client whose list lacks it (`_is_listed`). `?tools=` and `SDMX_TOOL_PROFILE` also take tool names, `/mcp?tools=find_data,probe_data_url`, for an application that needs its own short list. Only the listing differs, and nothing is kept per session.
  - `find_data` is the short version: it attaches dimensions, codes with data and period to the best matches, within `DETAIL_CHARS`. `describe_data` is the longer one. A code list is given whole or replaced by its count, never cut without saying so, and weak matches are counted. A match on the topic's rarest word always stays listed: cutting it once hid newer data.
  - `search_details` in `config.py` limits how many matches are detailed for a provider that rate-limits (OECD: 1).
  - The middleware also strips generated titles and null alternatives from input schemas. `tests/integration/test_tool_list.py` caps the size of the list.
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
- `benchmarks/`: the cost and accuracy benchmark modelled on the ABS cost test (`run.py`, `report.py`, `score.py`; see `benchmarks/README.md`). It spends model usage; it is not part of the tests or the image.
- `docs/monitor/`: `incidents.md` and `triage-state.json`, written by the `.claude/skills/monitor-triage` scheduled agent. Commits prefixed `ALERT:` or `monitor triage:` come from that agent.

## Development Commands

```bash
uv sync --extra dev                                   # dev tools are an extra, not a dependency group
uv run python main_server.py                          # STDIO (default)
uv run python main_server.py --transport streamable-http --port 8000 [--stateless] [--json-response] [--debug]
uv run mcp dev ./main_server.py                       # MCP Inspector

uv run pytest tests/unit tests/integration            # offline suite (~500 tests, about 10 s)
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
                           ctx: Context[Any, Any] | None = None) -> DataflowListResult:
  ```

  - `ctx` comes last and is optional. `endpoint` is the per-call override.
  - The return type is a schema from `models/schemas.py`. `get_codelist` still returns a `dict`.
  - The tool docstring is what the LLM reads as the tool description, and every client pays for it on every model step. Keep its `Args:` and `Returns:` accurate and as short as they can be; put background in comments.
- **Errors are returned as data, not raised.**
  - Impl dicts carry an `"error"` key. Wrappers turn it into a result with `next_step="Error: …"`.
  - `Error:`-prefixed notes separate an unknown ID from an empty result.
  - Only `_resolve_client` raises `ValueError`: for an unknown endpoint, or for an explicit `endpoint` passed when there is no AppContext.
  - `ErrorResult` exists in `models/schemas.py` but nothing uses it.
- **Keep these semantics distinct:**
  - Probe and availability results separate `inconclusive` (HTTP 204, an HTML error page, a timeout) from `empty`.
  - `declared_empty` is separate from "missing".
  - `next_step` states the cache age.
- **Async throughout.** `ctx.info(...)` (deprecated MCP logging; emits `MCPDeprecationWarning` and is dropped for 2026-era clients that did not opt in) and `ctx.report_progress(...)` are the progress channels.
- **Tool annotations.** Every query tool uses `@mcp.tool(annotations=_READ_ONLY_QUERY)` (`readOnlyHint`, `idempotentHint`, `openWorldHint`), which lets clients run them in parallel and auto-approve them. Keep it on new read-only tools.
- **Hints name only tools the client can see.** A `?tools=` listing may leave out a tool that a result's `next` or `next_steps`, or another tool's description, points to; SDMx Surfer's has no `get_observations`. Results check `_is_listed(ctx, name)` in `main_server.py`; descriptions go through `WITHOUT_OBSERVATIONS` in `tool_list_middleware.py`.
- **Every tools/call goes through `ToolCallMiddleware`** (`tool_call_middleware.py`, registered via `MCPServer(middleware=[...])`):
  - It re-serialises JSON text content compactly and drops null object fields. The SDK hard-codes `indent=2`, and LLM clients feed that text to the model, so this saves ~30% of result tokens. `structuredContent` is untouched.
  - It logs one JSON line per call on the `sdmx.usage` logger: tool, endpoint, dataflow_id, client name, ms, bytes, outcome. When the client name is unknown (a 2025-era client on the stateless transport sends it only with `initialize`), the line carries `user_agent` instead. A tool run through `more_tools` appears as `runs`. Never add other argument values (keywords, filters) to that line.
- **Model steps are the real cost for LLM clients.** Each step re-sends the client's prompt and tool definitions. Prefer tool options that let one call answer what used to need two dependent calls:
  - `probe_data_url(dataflow_id, filters)` builds the URL with `build_data_url` and returns it as `data_url`.
  - `get_dataflow_structure(include_availability=True)` attaches availability.
  - Keep the MCPServer `instructions` describing this shortest path.
- **Figures come with provenance.** `get_observations` never returns values without `citation` (which carries the link), period and unit, and warns about mixed units, unfiltered dimensions, differing latest periods and truncation. Do not add an option that drops them, and do not point models at probe samples for figures. A name in a filter is read only when it is exact, and the reading is reported; anything else lists near matches instead of guessing.
- **OECD applies `firstNObservations`/`lastNObservations` to the whole series before the period.** Combined with `startPeriod` (first) or `endPeriod` (last) it answers 404 for data that exists. `probe_data_url` samples the last observation (callers read the sample as the current value) and repeats an empty probe with an end period without that limit; `get_observations` trims to `last_n` itself when there is an end period.
- **Fetched URLs must stay on the endpoint's origin.** `_data_url_refusal` in `main_server.py` guards every tool that takes a caller-supplied URL (`probe_data_url`, `suggest_nonempty_queries`), with a prefix match on `scheme://host/` of the endpoint's `base_url`. Any new tool that fetches a caller-supplied URL must call it: the public gateway would otherwise fetch arbitrary hosts (SSRF), including from code-mode scripts.
- **Logging.** Use `logging`, never `print` or direct writes to stdout: in STDIO mode stdout carries JSON-RPC, and every log goes to stderr. In HTTP mode `main()` (`_configure_http_logging`) sends INFO and below, usage lines included, to stdout and WARNING and above to stderr, one plain line per record, because Railway labels every stderr line an error.
- **Environment.** Settings are read from the environment at import time (`config.py`, `sdmx_progressive_client.py`). Nothing loads `.env` automatically.
  - `SDMX_BASE_URL` only affects the fallback path when there is no AppContext.
  - `SDMX_STATSNZ_KEY` is sent as the `Ocp-Apim-Subscription-Key` header.
  - HTTP mode builds its DNS-rebinding allowlist from `MCP_ALLOWED_HOSTS` and `RAILWAY_*_DOMAIN`.

## Important Files

- `main_server.py`: entry point (`main()` near the end), the `MCPServer` instance with its `instructions`, `_READ_ONLY_QUERY`, `_resolve_client`, every registration, and the code-mode block (`CODE_MODE_TOOLS`, `run_sdmx_script`). Transport security and HTTP options are passed to `mcp.run(...)` in `main()`, not the constructor. It is about 200 KB, so read it in ranges or grep for `@mcp.tool`.
- `config.py`: `SDMX_ENDPOINTS`, `get_dataflow_agency`, and the environment overrides.
- `sdmx_progressive_client.py`: the HTTP client, auth headers, dataflow cache, and `clear_dataflow_cache()`.
- `app_context.py`: `GatewayState`, `AppContext` and `app_lifespan` (also starts and stops the code-mode runner).
- `code_mode.py`: `CodeModeRunner`, `bind_tool`, `render_api`, `code_mode_enabled` / `code_mode_only`.
- `tool_call_middleware.py`: `ToolCallMiddleware` (compact results and `sdmx.usage` log lines).
- `utils.py`: `SDMX_NAMESPACES` and shared helpers.
- `pyproject.toml`: the single pytest config (`[tool.pytest.ini_options]`); do not add a `pytest.ini`, it would shadow it. `Dockerfile` runs streamable-http on `${PORT:-8000}`.

## Runtime/Tooling Preferences

- Use uv, with `uv.lock` committed and `uv run …` for every command. Python is 3.12 (`.python-version`).
- MCP SDK is v2 (`mcp[cli]>=2.3,<3`). The SDK v2 docs (https://py.sdk.modelcontextprotocol.io/) are the reference, not v1 FastMCP examples. `monitor/` stays on SDK v1 (`mcp<2`) with its own lockfile; it doubles as a 2025-era client compatibility check.
- Optional extras: `dev` (tests, ruff) and `codemode` (`pydantic-monty`). Use `uv sync --extra dev --extra codemode` locally. The Docker image installs neither, so `SDMX_CODE_MODE` must stay unset there unless the Dockerfile adds `--extra codemode`.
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
- To call tool wrappers with `endpoint=` in-process, build `AppContext(state=GatewayState(default_endpoint_key="SPC"))` and a `_FakeCtx`. See `tests/integration/test_cross_endpoint_tools.py`.
- Live tests:
  - `tests/e2e/test_multiendpoint_smoke*.py` skips itself when SPC or ECB is unreachable.
  - `tests/e2e/test_live_api.py` has no such guard.
  - Never add live-network tests to `unit/` or `integration/`.
- Test names describe behaviour (`test_a_204_is_inconclusive_not_absence`). Regression tests explain the bug in their docstring.
- There is no coverage threshold. Run `uv run pytest tests/unit tests/integration --cov=. --cov-report=html` when coverage is wanted.
