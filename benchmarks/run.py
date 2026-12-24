"""Ask the benchmark questions through one or more gateway checkouts.

Usage: python benchmarks/run.py --out DIR --cache DIR --suite oecd \
           --model claude-haiku-5-5 --reps 3 old=/path/to/checkout new=.

Follows the ABS cost test of December 2026: a fresh conversation per question,
no app instructions, no other tools, at most 20 model calls ("trips"). Models
run through the Claude Code CLI, so its login pays. Each run is one JSONL
transcript in DIR; finished ones are skipped. Summarise with report.py.
"""

import argparse
import json
import os
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent


def run(job) -> str:
    args, label, root, extra_env, qid, question, endpoint, rep = job
    out = args.out / ("__".join([args.suite, args.model, label, qid, str(rep)]) + ".jsonl")
    if out.exists():
        return "skip " + out.name
    server = {
        "command": str(root / ".venv/bin/python"),
        "args": [str(HERE / "cached_server.py"), str(root), str(args.cache)],
        "env": {"SDMX_ENDPOINT": endpoint, **extra_env},
    }
    command = [
        "claude", "-p", question, "--model", args.model, "--system-prompt", " ",
        "--tools", "", "--no-chrome", "--setting-sources", "", "--strict-mcp-config",
        "--mcp-config", json.dumps({"mcpServers": {"sdmx": server}}),
        "--allowedTools", "mcp__sdmx", "--max-turns", "20", "--no-session-persistence",
        "--output-format", "stream-json", "--verbose",
    ]  # fmt: skip
    env = {
        **os.environ,
        "ENABLE_TOOL_SEARCH": "false",
        "MAX_MCP_OUTPUT_TOKENS": "200000",
        "MCP_CONNECTION_NONBLOCKING": "0",
        "CLAUDE_CODE_DISABLE_AUTO_MEMORY": "1",
    }
    cwd = args.out / "cwd"
    cwd.mkdir(exist_ok=True)
    partial = out.with_suffix(".partial")
    with partial.open("w") as f:
        subprocess.run(
            command, stdout=f, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
            env=env, cwd=cwd, timeout=900,
        )  # fmt: skip
    partial.rename(out)
    return "done " + out.name


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--cache", type=Path, required=True)
    p.add_argument("--suite", default="oecd")
    p.add_argument("--model", default="claude-haiku-5-5")
    p.add_argument("--reps", type=int, default=3)
    p.add_argument("--jobs", type=int, default=4)
    p.add_argument("--only", help="comma-separated question ids")
    p.add_argument("--env", action="append", default=[], help="NAME=VALUE for the gateway")
    p.add_argument("gateways", nargs="+", help="label=checkout")
    args = p.parse_args()
    args.out, args.cache = args.out.resolve(), args.cache.resolve()
    args.out.mkdir(parents=True, exist_ok=True)
    suite = json.loads((HERE / "questions.json").read_text())[args.suite]
    extra_env = dict(e.split("=", 1) for e in args.env)
    jobs = [
        (args, label, Path(root).resolve(), extra_env, qid, question, suite["endpoint"], rep)
        for rep in range(1, args.reps + 1)
        for qid, question in suite["questions"].items()
        if not args.only or qid in args.only.split(",")
        for label, root in (g.split("=", 1) for g in args.gateways)
    ]
    with ThreadPoolExecutor(args.jobs) as pool:
        for line in pool.map(run, jobs):
            print(line, flush=True)


if __name__ == "__main__":
    main()
