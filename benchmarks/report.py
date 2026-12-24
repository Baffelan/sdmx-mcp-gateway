"""Summarise benchmark transcripts: python benchmarks/report.py DIR [--by-question] [--tools]

Costs use the ABS report's basis: AWS Bedrock Sydney list prices, every trip
billed at the full input price (no prompt caching). "cached" is the same run
with everything already sent read back from the cache.
"""

import argparse
import json
from collections import Counter, defaultdict
from pathlib import Path
from statistics import mean

# USD per million tokens, Australian uplift included: input, output, cache write, cache read.
PRICES = {
    "claude-haiku-5-5": (0.11, 0.55, 0.1375, 0.011),
    "claude-sonnet-5-5": (2.2, 11.0, 2.75, 0.11),
    "claude-opus-5-5": (4.4, 22.0, 5.5, 0.22),
    "claude-opus-5-6": (4.4, 22.0, 5.5, 0.22),
}


def load(path: Path) -> dict:
    suite, model, label, question, rep = path.stem.split("__")
    row = dict(suite=suite, model=model, label=label, question=question, rep=rep)
    trips: dict[str, int] = {}
    tools: Counter[str] = Counter()
    result_chars: Counter[str] = Counter()
    names: dict[str, str] = {}
    row.update(ok=False, input=0, output=0, answer="")
    for line in path.read_text().splitlines():
        if not line.startswith("{"):
            continue
        d = json.loads(line)
        if d["type"] == "assistant":
            u = d["message"]["usage"]
            trips[d["message"]["id"]] = (
                u["input_tokens"]
                + (u.get("cache_creation_input_tokens") or 0)
                + (u.get("cache_read_input_tokens") or 0)
            )
            for block in d["message"]["content"]:
                if block["type"] == "tool_use":
                    names[block["id"]] = block["name"].split("__")[-1]
                    tools[names[block["id"]]] += 1
        elif d["type"] == "user" and isinstance(d["message"]["content"], list):
            for block in d["message"]["content"]:
                if block["type"] == "tool_result":
                    chars = len(json.dumps(block.get("content"), ensure_ascii=False))
                    result_chars[names.get(block["tool_use_id"], "?")] += chars
        elif d["type"] == "result":
            row["ok"] = d["subtype"] == "success" and not d["is_error"]
            row["output"] = d["usage"]["output_tokens"]
            row["answer"] = d.get("result") or ""
    sizes = list(trips.values())
    price_in, price_out, write, read = PRICES[row["model"]]
    row.update(trips=len(sizes), input=sum(sizes), calls=sum(tools.values()), tools=tools)
    row["result_chars"] = result_chars
    row["cost"] = (row["input"] * price_in + row["output"] * price_out) / 1e6
    fresh = max(sizes, default=0) - (sizes[0] if sizes else 0)
    row["cached"] = (
        (row["input"] - fresh) * read + fresh * write + row["output"] * price_out
    ) / 1e6
    return row


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("dirs", type=Path, nargs="+")
    p.add_argument("--by-question", action="store_true")
    p.add_argument("--tools", action="store_true")
    args = p.parse_args()
    groups = defaultdict(list)
    for directory in args.dirs:
        for path in sorted(directory.glob("*.jsonl")):
            r = load(path)
            question = r["question"] if args.by_question else "all"
            groups[(r["suite"], r["model"], question, r["label"])].append(r)
    header = "suite | model | question | gateway | runs | unfinished | trips | calls | input | output"
    print("| " + header + " | $ uncached | $ cached |")
    print("|---" * 12 + "|")
    for key, rows in sorted(groups.items()):
        done = [r for r in rows if r["ok"]]
        # Average within each question first, so unfinished runs do not skew the mix.
        per_question = defaultdict(list)
        for r in done:
            per_question[r["question"]].append(r)

        def avg(field: str, per_question=per_question) -> float:
            return mean(mean(r[field] for r in rs) for rs in per_question.values())

        cells = [*key, len(rows), len(rows) - len(done)]
        if done:
            cells += ["%.1f" % avg("trips"), "%.1f" % avg("calls")]
            cells += ["%d" % avg("input"), "%d" % avg("output")]
            cells += ["%.4f" % avg("cost"), "%.4f" % avg("cached")]
        print("| " + " | ".join(str(c) for c in cells) + " |")
        if args.tools:
            calls, chars = Counter(), Counter()
            for r in rows:
                calls.update(r["tools"])
                chars.update(r["result_chars"])
            for name, n in calls.most_common():
                print("    %-34s %4d calls %8d chars each" % (name, n, chars[name] / n))


if __name__ == "__main__":
    main()
