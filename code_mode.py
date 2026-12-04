"""Code mode: run LLM-written Python scripts against the gateway's tools in a sandbox.

A script runs in a Monty worker subprocess (pydantic-monty): a Python subset with
no filesystem, network or environment access. The gateway's tools are exposed to
it as async host functions in an importable module named ``sdmx``, so one script
can chain and parallelise many tool calls and return only the distilled answer:

    import asyncio
    import sdmx
    flows = await sdmx.list_dataflows(keywords=["GDP"], endpoint="ECB")
    structs = await asyncio.gather(
        *(sdmx.get_dataflow_structure(f["id"], endpoint="ECB") for f in flows["dataflows"][:3])
    )
    [s["structure"]["id"] for s in structs]

Every run gets a fresh session (nothing persists between scripts) and is bounded
by a host-call budget, a concurrency cap, a wall-clock budget, a heap limit and a
cap on captured print output. ``pydantic_monty`` is imported lazily in
``CodeModeRunner.start`` so this module imports without the extra installed.
"""

from __future__ import annotations

import asyncio
import datetime
import functools
import inspect
import json
import logging
import math
import os
import time
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

from pydantic import BaseModel

from models.schemas import CodeModeCall, CodeModeResult

logger = logging.getLogger(__name__)

HostFunction = Callable[..., Awaitable[Any]]
"""An async callable the sandbox can await; it returns JSON-able values."""

MODULE_NAME = "sdmx"

_MiB = 1024 * 1024
_ARG_REPR_MAX = 80
_ARGS_SUMMARY_MAX = 300


def code_mode_enabled() -> bool:
    """True when ``SDMX_CODE_MODE`` is ``"1"`` (add run_sdmx_script) or ``"only"``."""
    return os.environ.get("SDMX_CODE_MODE") in ("1", "only")


def code_mode_only() -> bool:
    """True when ``SDMX_CODE_MODE`` is ``"only"``: run_sdmx_script is the sole listed tool."""
    return os.environ.get("SDMX_CODE_MODE") == "only"


def bind_tool(tool: Callable[..., Awaitable[Any]], ctx: Any) -> HostFunction:
    """Bind an MCP tool wrapper to a request ``ctx`` as a sandbox host function.

    The bound function keeps the tool's signature and docstring (for
    ``render_api``) and returns plain JSON data: a Pydantic result is dumped
    with ``model_dump(mode="json")``.
    """

    @functools.wraps(tool)
    async def call(*args: Any, **kwargs: Any) -> Any:
        result = await tool(*args, **kwargs, ctx=ctx)
        return result.model_dump(mode="json") if isinstance(result, BaseModel) else result

    return call


class CodeModeRunner:
    """Owns one Monty worker pool and runs scripts against host functions.

    Call ``start()`` once (e.g. in the server lifespan) and ``close()`` on
    shutdown; ``run()`` may be called concurrently.
    """

    def __init__(
        self,
        *,
        max_calls: int = 25,
        timeout_s: float = 60.0,
        max_concurrency: int = 4,
        max_memory_bytes: int = 128 * _MiB,
        max_output_bytes: int = 16 * 1024,
    ) -> None:
        self.max_calls = max_calls
        self.timeout_s = timeout_s
        self.max_concurrency = max_concurrency
        self.max_memory_bytes = max_memory_bytes
        self.max_output_bytes = max_output_bytes
        self._pool: Any = None
        self._monty: Any = None

    async def start(self) -> None:
        """Spawn the worker pool."""
        import pydantic_monty

        self._monty = pydantic_monty
        # request_timeout backstops the sandbox limits: a worker that ignores
        # its own feed time limit is killed rather than left running.
        pool = pydantic_monty.AsyncMonty(request_timeout=self.timeout_s + 5.0)
        await pool.__aenter__()
        self._pool = pool

    async def close(self) -> None:
        """Shut the worker pool down."""
        pool, self._pool = self._pool, None
        if pool is not None:
            await pool.__aexit__(None, None, None)

    async def __aenter__(self) -> CodeModeRunner:
        await self.start()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    async def run(self, code: str, functions: Mapping[str, HostFunction]) -> CodeModeResult:
        """Run ``code`` in a fresh sandbox session with ``functions`` as module ``sdmx``."""
        if self._pool is None:
            raise RuntimeError("CodeModeRunner.run() called before start()")
        monty = self._monty
        calls = _CallTracker(self.max_calls, self.max_concurrency)
        module = monty.ExternalModule(
            {name: calls.wrap(name, fn) for name, fn in functions.items()}
        )
        output = _CappedOutput(self.max_output_bytes)
        limits = {
            "max_memory": self.max_memory_bytes,
            # Counts sandbox execution only, not time suspended on host calls;
            # the wall-clock budget below covers those.
            "max_feed_duration_secs": self.timeout_s,
        }
        status = "ok"
        result: Any = None
        error: str | None = None
        started = time.perf_counter()
        try:
            async with asyncio.timeout(self.timeout_s):
                async with self._pool.checkout(
                    limits=limits, external_modules={MODULE_NAME: module}
                ) as session:
                    value = await session.feed_run(code, print_callback=output)
            result = to_json(value)
        except TimeoutError:
            status = "timeout"
            error = f"TimeoutError: script exceeded the {self.timeout_s:g}s wall-clock budget"
        except monty.MontyError as exc:
            status, error = _classify(monty, exc)
        finally:
            calls.cancel_pending("the script ended before the call returned")
        if calls.refused and status in ("ok", "error"):
            status = "limit_exceeded"
        duration_ms = (time.perf_counter() - started) * 1000
        return CodeModeResult(
            status=status,
            result=result,
            stdout=output.text(),
            stdout_truncated=output.truncated,
            error=error,
            calls=[record.model() for record in calls.records],
            call_count=len(calls.records),
            refused_calls=calls.refused,
            duration_ms=round(duration_ms, 2),
            next_step=self._next_step(status, calls),
        )

    def _next_step(self, status: str, calls: _CallTracker) -> str:
        failed = sum(1 for record in calls.records if not record.ok)
        failed_note = f" {failed} host call(s) failed; see `calls`." if failed else ""
        if status == "ok":
            return (
                f"Script finished after {len(calls.records)} host call(s).{failed_note} "
                "Use `result`; run another script to drill further."
            )
        if status == "timeout":
            return (
                f"Error: the script ran out of time ({self.timeout_s:g}s budget) after "
                f"{len(calls.records)} host call(s).{failed_note} Do less per script: narrow "
                "queries, use smaller limits, or split the work across several runs."
            )
        if status == "limit_exceeded":
            if calls.refused:
                return (
                    f"Error: the script hit the budget of {self.max_calls} host calls per run "
                    f"({calls.refused} call(s) refused).{failed_note} Narrow the work or split "
                    "it across several runs."
                )
            return (
                "Error: the script exceeded the sandbox memory limit "
                f"({self.max_memory_bytes // _MiB} MiB). Keep fewer or smaller results in memory."
            )
        return (
            f"Error: the script failed; see `error` for the traceback.{failed_note} "
            "Fix the script and run it again."
        )


class _Call:
    """Mutable log entry for one host call, frozen into a CodeModeCall at the end."""

    __slots__ = ("name", "args", "began", "duration_ms", "ok", "error", "done")

    def __init__(self, name: str, args: str) -> None:
        self.name = name
        self.args = args
        self.began: float | None = None
        self.duration_ms = 0.0
        self.ok = False
        self.error: str | None = None
        self.done = False

    def finish(self, error: str | None = None) -> None:
        if self.done:
            return
        self.done = True
        self.ok = error is None
        self.error = error
        if self.began is not None:
            self.duration_ms = round((time.perf_counter() - self.began) * 1000, 2)

    def model(self) -> CodeModeCall:
        return CodeModeCall(
            name=self.name,
            args=self.args,
            duration_ms=self.duration_ms,
            ok=self.ok,
            error=self.error,
        )


class _CallTracker:
    """Wraps host functions for one run: budget, concurrency cap and call log."""

    def __init__(self, max_calls: int, max_concurrency: int) -> None:
        self.max_calls = max_calls
        self.records: list[_Call] = []
        self.refused = 0
        self._semaphore = asyncio.Semaphore(max_concurrency)
        self._pending: dict[asyncio.Task[Any], _Call] = {}

    def wrap(self, name: str, fn: HostFunction) -> HostFunction:
        async def call(*args: Any, **kwargs: Any) -> Any:
            if len(self.records) >= self.max_calls:
                self.refused += 1
                raise RuntimeError(
                    f"{MODULE_NAME}.{name} refused: the budget of {self.max_calls} host calls "
                    "per script is spent"
                )
            record = _Call(name, _summarize_args(args, kwargs))
            self.records.append(record)
            # Monty runs each coroutine host call in its own task.
            task = asyncio.current_task()
            assert task is not None
            self._pending[task] = record
            try:
                async with self._semaphore:
                    record.began = time.perf_counter()
                    value = await fn(*args, **kwargs)
            except asyncio.CancelledError:
                record.finish("cancelled: the script ended before the call returned")
                raise
            except Exception as exc:
                record.finish(f"{type(exc).__name__}: {exc}")
                raise RuntimeError(f"{MODULE_NAME}.{name} failed: {record.error}") from None
            finally:
                self._pending.pop(task, None)
            record.finish()
            return value

        return call

    def cancel_pending(self, reason: str) -> None:
        """Cancel host calls still running; Monty leaves them orphaned when a run ends early."""
        for task, record in self._pending.items():
            record.finish(f"cancelled: {reason}")
            task.cancel()
        self._pending.clear()


class _CappedOutput:
    """print() sink keeping at most ``max_bytes`` of UTF-8 text."""

    def __init__(self, max_bytes: int) -> None:
        self._remaining = max_bytes
        self._parts: list[str] = []
        self.truncated = False

    def __call__(self, stream: str, text: str) -> None:
        if self.truncated:
            return
        data = text.encode()
        if len(data) <= self._remaining:
            self._parts.append(text)
            self._remaining -= len(data)
            return
        self._parts.append(data[: self._remaining].decode(errors="ignore"))
        self._remaining = 0
        self.truncated = True

    def text(self) -> str:
        return "".join(self._parts)


def _classify(monty: Any, exc: Exception) -> tuple[str, str]:
    """Map a Monty failure to a result status and an error text."""
    if isinstance(exc, monty.MontyCrashedError):
        status = "timeout" if exc.timed_out else "error"
        return status, f"{type(exc).__name__}: {exc}"
    error = exc.display() if hasattr(exc, "display") else f"{type(exc).__name__}: {exc}"
    inner = exc.exception()
    if isinstance(inner, TimeoutError):
        return "timeout", error
    if isinstance(inner, MemoryError):
        return "limit_exceeded", error
    return "error", error


def _short_repr(value: Any) -> str:
    text = repr(value)
    return text if len(text) <= _ARG_REPR_MAX else text[: _ARG_REPR_MAX - 3] + "..."


def _summarize_args(args: tuple[Any, ...], kwargs: dict[str, Any]) -> str:
    parts = [_short_repr(arg) for arg in args]
    parts.extend(f"{key}={_short_repr(value)}" for key, value in kwargs.items())
    text = ", ".join(parts)
    return text if len(text) <= _ARGS_SUMMARY_MAX else text[: _ARGS_SUMMARY_MAX - 3] + "..."


def to_json(value: Any) -> Any:
    """Convert a value returned from the sandbox to plain JSON types.

    Tuples and sets become lists (sets sorted for stable output), named tuples
    and sandbox class instances become dicts, dates become ISO strings, bytes
    are decoded as UTF-8, non-finite floats become ``None`` and anything else
    becomes its ``repr``.
    """
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {key if isinstance(key, str) else str(key): to_json(v) for key, v in value.items()}
    if isinstance(value, tuple) and hasattr(value, "_asdict"):
        return {key: to_json(v) for key, v in value._asdict().items()}
    if isinstance(value, (list, tuple)):
        return [to_json(v) for v in value]
    if isinstance(value, (set, frozenset)):
        return sorted((to_json(v) for v in value), key=lambda v: json.dumps(v, sort_keys=True))
    if isinstance(value, (bytes, bytearray)):
        return value.decode(errors="replace")
    if isinstance(value, (datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, datetime.timedelta):
        return value.total_seconds()
    attributes = getattr(value, "attributes", None)  # MontyClassProxy (dataclass instances)
    if isinstance(attributes, dict):
        return to_json(attributes)
    return repr(value)


_API_HEADER = '''\
"""SDMX gateway API for code mode (run_sdmx_script).

Usage:
- `import sdmx`, then call the functions below on it. Every function is async:
  `r = await sdmx.list_dataflows(keywords=["GDP"])`.
- Run independent calls in parallel: `import asyncio`, then
  `a, b = await asyncio.gather(sdmx.f(...), sdmx.g(...))`.
- Functions return plain JSON data (dicts, lists, str, numbers, bool, None);
  index results with ["key"], not attributes.
- The value of the script's last expression is returned as `result`; keep it
  small (pick fields, count, summarise). print() output is returned as `stdout`.
- A failed call raises RuntimeError("sdmx.<name> failed: <Type>: <message>");
  catch it with try/except to carry on.
- Sandbox: a Python subset with no files, network, environment or third-party
  packages. Each run starts fresh; nothing persists between scripts.

Limits per script: {max_calls} host calls (further calls raise RuntimeError),
{max_concurrency} calls in flight at once (extra gathered calls queue),
{timeout_s:g}s wall clock, {memory_mib} MiB memory, {output_kib} KiB of print output.
"""
'''


def render_api(functions: Mapping[str, HostFunction], runner: CodeModeRunner | None = None) -> str:
    """Render the sandbox API as Python stub text: usage header plus one stub per function.

    Signatures come from ``inspect.signature`` (so host callables should carry
    the tool's signature, e.g. via ``bind_tool`` or ``functools.wraps``); a
    ``ctx`` parameter is omitted. The header states ``runner``'s limits, or
    the defaults when no runner is given.
    """
    limits = runner or CodeModeRunner()
    header = _API_HEADER.format(
        max_calls=limits.max_calls,
        max_concurrency=limits.max_concurrency,
        timeout_s=limits.timeout_s,
        memory_mib=limits.max_memory_bytes // _MiB,
        output_kib=limits.max_output_bytes // 1024,
    )
    stubs = [_render_function(name, fn) for name, fn in functions.items()]
    return "\n\n".join([header.rstrip("\n"), *stubs]) + "\n"


def _format_annotation(annotation: Any) -> str:
    if isinstance(annotation, str):
        return annotation
    return inspect.formatannotation(annotation).replace("typing.", "")


def _render_function(name: str, fn: HostFunction) -> str:
    try:
        signature = inspect.signature(fn, eval_str=True)
    except (NameError, AttributeError, SyntaxError, TypeError):
        signature = inspect.signature(fn)

    params: list[str] = []
    keyword_only_marked = False
    for param in signature.parameters.values():
        if param.name == "ctx":
            continue
        if param.kind is param.KEYWORD_ONLY and not keyword_only_marked:
            params.append("*")
            keyword_only_marked = True
        prefix = {param.VAR_POSITIONAL: "*", param.VAR_KEYWORD: "**"}.get(param.kind, "")
        if param.kind is param.VAR_POSITIONAL:
            keyword_only_marked = True
        text = prefix + param.name
        if param.annotation is not param.empty:
            text += f": {_format_annotation(param.annotation)}"
        if param.default is not param.empty:
            text += f" = {param.default!r}"
        params.append(text)

    doc_lines: list[str] = []
    target = fn.func if isinstance(fn, functools.partial) else fn
    doc = inspect.getdoc(inspect.unwrap(target))
    if doc:
        doc_lines.append(" ".join(doc.split("\n\n", 1)[0].split()))

    returns = signature.return_annotation
    if isinstance(returns, type) and issubclass(returns, BaseModel):
        doc_lines.append(f"Returns {returns.__name__} as a dict with keys: "
                         + ", ".join(returns.model_fields) + ".")
        returns_text = "dict"
    elif returns is signature.empty:
        returns_text = "Any"
    else:
        returns_text = _format_annotation(returns)

    lines = [f"async def {name}({', '.join(params)}) -> {returns_text}:"]
    if doc_lines:
        body = "\n\n    ".join(doc_lines).replace('"""', r"\"\"\"")
        lines.append(f'    """{body}"""')
    else:
        lines.append("    ...")
    return "\n".join(lines)
