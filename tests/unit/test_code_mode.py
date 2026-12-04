"""Unit tests for code_mode: the sandboxed script runner and its API stub."""

import asyncio
import time
from typing import Any

import pytest
from pydantic import BaseModel

from code_mode import CodeModeRunner, bind_tool, code_mode_enabled, code_mode_only, render_api

pytestmark = pytest.mark.unit


@pytest.fixture
async def make_runner():
    runners: list[CodeModeRunner] = []

    async def factory(**kwargs: Any) -> CodeModeRunner:
        runner = CodeModeRunner(**kwargs)
        await runner.start()
        runners.append(runner)
        return runner

    yield factory
    for runner in runners:
        await runner.close()


class _Timeline:
    """Fake async host function that records when each call starts and ends."""

    def __init__(self, delay: float) -> None:
        self.delay = delay
        self.spans: list[tuple[float, float]] = []
        self.in_flight = 0
        self.peak = 0

    async def __call__(self, tag: str) -> dict:
        start = time.perf_counter()
        self.in_flight += 1
        self.peak = max(self.peak, self.in_flight)
        await asyncio.sleep(self.delay)
        self.in_flight -= 1
        self.spans.append((start, time.perf_counter()))
        return {"tag": tag}


async def test_gathered_host_calls_run_concurrently(make_runner):
    runner = await make_runner(max_concurrency=4)
    fetch = _Timeline(delay=0.3)
    code = (
        "import asyncio\nimport sdmx\n"
        "rs = await asyncio.gather(sdmx.fetch('a'), sdmx.fetch('b'), sdmx.fetch('c'))\n"
        "[r['tag'] for r in rs]"
    )

    result = await runner.run(code, {"fetch": fetch})

    assert result.status == "ok", result.error
    assert result.result == ["a", "b", "c"]
    assert fetch.peak == 3
    latest_start = max(start for start, _ in fetch.spans)
    earliest_end = min(end for _, end in fetch.spans)
    assert latest_start < earliest_end, "gathered calls ran one after another"
    assert result.duration_ms < 800


async def test_concurrency_cap_queues_extra_gathered_calls(make_runner):
    runner = await make_runner(max_concurrency=2)
    fetch = _Timeline(delay=0.1)
    code = (
        "import asyncio\nimport sdmx\n"
        "len(await asyncio.gather(*(sdmx.fetch(str(i)) for i in range(6))))"
    )

    result = await runner.run(code, {"fetch": fetch})

    assert result.status == "ok", result.error
    assert result.result == 6
    assert fetch.peak == 2
    assert result.call_count == 6


async def test_calls_beyond_the_budget_are_refused_and_reported(make_runner):
    runner = await make_runner(max_calls=3)

    async def ping() -> int:
        return 1

    result = await runner.run("import sdmx\nfor _ in range(5):\n    await sdmx.ping()", {"ping": ping})

    assert result.status == "limit_exceeded"
    assert result.call_count == 3
    assert result.refused_calls == 1
    assert "budget of 3 host calls" in result.error
    assert "3 host calls" in result.next_step


async def test_caught_budget_refusal_still_reports_limit_with_result(make_runner):
    runner = await make_runner(max_calls=2)

    async def ping() -> int:
        return 1

    code = (
        "import sdmx\ntotal = 0\n"
        "for _ in range(4):\n"
        "    try:\n        total += await sdmx.ping()\n"
        "    except RuntimeError:\n        pass\n"
        "total"
    )
    result = await runner.run(code, {"ping": ping})

    assert result.status == "limit_exceeded"
    assert result.result == 2
    assert result.refused_calls == 2


async def test_timeout_returns_partial_call_log_and_cancels_host_calls(make_runner):
    runner = await make_runner(timeout_s=1.0)
    cancelled = asyncio.Event()

    async def quick() -> str:
        return "done"

    async def stuck() -> str:
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            cancelled.set()
            raise
        return "never"

    started = time.perf_counter()
    result = await runner.run(
        "import sdmx\nfirst = await sdmx.quick()\nawait sdmx.stuck()",
        {"quick": quick, "stuck": stuck},
    )

    assert time.perf_counter() - started < 5
    assert result.status == "timeout"
    assert [c.name for c in result.calls] == ["quick", "stuck"]
    assert result.calls[0].ok
    assert not result.calls[1].ok
    assert result.calls[1].error.startswith("cancelled")
    await asyncio.wait_for(cancelled.wait(), 2)


async def test_host_exception_is_catchable_in_script_and_logged(make_runner):
    runner = await make_runner()

    class ProviderDown(Exception):
        pass

    async def flaky(endpoint: str) -> dict:
        raise ProviderDown(f"{endpoint} returned 503")

    code = (
        "import sdmx\n"
        "try:\n    await sdmx.flaky('ECB')\n    outcome = 'no error'\n"
        "except Exception as exc:\n    outcome = str(exc)\n"
        "outcome"
    )
    result = await runner.run(code, {"flaky": flaky})

    assert result.status == "ok", result.error
    assert "ECB returned 503" in result.result
    assert "ProviderDown" in result.result
    [call] = result.calls
    assert call.name == "flaky"
    assert call.args == "'ECB'"
    assert not call.ok
    assert call.error == "ProviderDown: ECB returned 503"


async def test_uncaught_host_exception_fails_the_script_with_its_message(make_runner):
    runner = await make_runner()

    async def broken() -> dict:
        raise ValueError("unknown endpoint 'XYZ'")

    result = await runner.run("import sdmx\nawait sdmx.broken()", {"broken": broken})

    assert result.status == "error"
    assert "unknown endpoint 'XYZ'" in result.error
    assert result.next_step.startswith("Error:")


async def test_script_cannot_read_files_or_environment(make_runner, tmp_path, monkeypatch):
    runner = await make_runner()
    secret = tmp_path / "secret.txt"
    secret.write_text("s3cr3t")
    monkeypatch.setenv("CODE_MODE_TEST_SECRET", "s3cr3t")

    file_result = await runner.run(f"open({str(secret)!r}).read()", {})
    env_result = await runner.run("import os\nos.environ['CODE_MODE_TEST_SECRET']", {})

    assert file_result.status == "error"
    assert "s3cr3t" not in str(file_result.model_dump())
    assert env_result.status == "error"
    assert "s3cr3t" not in str(env_result.model_dump())


async def test_infinite_loop_is_stopped(make_runner):
    runner = await make_runner(timeout_s=1.0)

    started = time.perf_counter()
    result = await runner.run("while True:\n    pass", {})

    assert time.perf_counter() - started < 5
    assert result.status == "timeout"


async def test_memory_limit_is_enforced(make_runner):
    runner = await make_runner(max_memory_bytes=16 * 1024 * 1024)

    result = await runner.run("xs = []\nwhile True:\n    xs.append('x' * 10000)", {})

    assert result.status == "limit_exceeded"
    assert "MemoryError" in result.error


async def test_print_output_is_capped_without_failing_the_script(make_runner):
    runner = await make_runner(max_output_bytes=100)

    result = await runner.run("for i in range(1000):\n    print('line', i)\n'finished'", {})

    assert result.status == "ok", result.error
    assert result.result == "finished"
    assert result.stdout.startswith("line 0\n")
    assert len(result.stdout.encode()) <= 100
    assert result.stdout_truncated


async def test_nested_sandbox_values_are_converted_to_json(make_runner):
    runner = await make_runner()

    async def fetch() -> dict:
        return {"series": [{"key": "A.B", "obs": [1.5, None]}]}

    code = (
        "import datetime\nimport sdmx\n"
        "data = await sdmx.fetch()\n"
        "{'pair': (1, [2, {3, 1}]), 7: b'raw', 'when': datetime.date(2024, 1, 31),"
        " 'nested': data['series'][0], 'nan': float('nan')}"
    )
    result = await runner.run(code, {"fetch": fetch})

    assert result.status == "ok", result.error
    assert result.result == {
        "pair": [1, [2, [1, 3]]],
        "7": "raw",
        "when": "2024-01-31",
        "nested": {"key": "A.B", "obs": [1.5, None]},
        "nan": None,
    }
    # The whole result must survive JSON serialisation for the MCP response.
    result.model_dump_json()


async def test_runs_do_not_share_state(make_runner):
    runner = await make_runner()

    first = await runner.run("leaked = 42\nleaked", {})
    second = await runner.run("leaked", {})

    assert first.result == 42
    assert second.status == "error"
    assert "NameError" in second.error


async def test_syntax_error_is_reported_as_error(make_runner):
    runner = await make_runner()

    result = await runner.run("def (", {})

    assert result.status == "error"
    assert "SyntaxError" in result.error


class _SampleResult(BaseModel):
    dataflows: list[str]
    next_step: str


async def _sample_tool(
    agency_id: str,
    keywords: list[str] | str | None = None,
    limit: int = 10,
    fresh: bool = False,
    ctx: Any | None = None,
) -> _SampleResult:
    """List sample dataflows for an agency.

    Args:
        agency_id: ignored by render_api, which keeps the first paragraph only.
    """
    return _SampleResult(dataflows=[agency_id, str(ctx)], next_step="go")


def test_render_api_stubs_bound_tool_signature_without_ctx():
    runner = CodeModeRunner(max_calls=7, timeout_s=30, max_concurrency=3)

    text = render_api({"list_samples": bind_tool(_sample_tool, ctx=None)}, runner)

    assert (
        "async def list_samples(agency_id: str, keywords: list[str] | str | None = None, "
        "limit: int = 10, fresh: bool = False) -> dict:\n"
        '    """List sample dataflows for an agency.\n\n'
        "    Returns _SampleResult as a dict with keys: dataflows, next_step.\"\"\""
    ) in text
    assert "ctx" not in text
    assert "ignored by render_api" not in text
    assert "import sdmx" in text
    assert "asyncio.gather" in text
    assert "7 host calls" in text
    assert "3 calls in flight" in text
    assert "30s wall clock" in text
    compile(text, "<api>", "exec")


async def test_bound_tool_passes_ctx_and_returns_plain_json():
    bound = bind_tool(_sample_tool, ctx="request-ctx")

    assert await bound("SPC") == {"dataflows": ["SPC", "request-ctx"], "next_step": "go"}


def test_code_mode_flags_read_env(monkeypatch):
    monkeypatch.setenv("SDMX_CODE_MODE", "1")
    assert code_mode_enabled() and not code_mode_only()
    monkeypatch.setenv("SDMX_CODE_MODE", "only")
    assert code_mode_enabled() and code_mode_only()
    monkeypatch.setenv("SDMX_CODE_MODE", "0")
    assert not code_mode_enabled() and not code_mode_only()
    monkeypatch.delenv("SDMX_CODE_MODE")
    assert not code_mode_enabled() and not code_mode_only()
