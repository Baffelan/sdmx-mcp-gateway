"""Print one benchmark transcript: python benchmarks/show.py FILE [chars per item]."""

import json
import sys

limit = int(sys.argv[2]) if len(sys.argv) > 2 else 300
for line in open(sys.argv[1]):
    if not line.startswith("{"):
        print("!!", line[:limit])
        continue
    d = json.loads(line)
    if d["type"] == "system" and d["subtype"] == "init":
        print("tools", len(d["tools"]), d["mcp_servers"])
    elif d["type"] == "assistant":
        u = d["message"]["usage"]
        total = sum(
            u.get(k) or 0
            for k in ("input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens")
        )
        for block in d["message"]["content"]:
            text = block.get("text") or block.get("thinking") or json.dumps(block.get("input"))
            print("[" + d["message"]["id"][-5:], total, block["type"], block.get("name", ""), end="] ")
            print(text[:limit])
    elif d["type"] == "user" and isinstance(d["message"]["content"], list):
        for block in d["message"]["content"]:
            text = json.dumps(block.get("content"))
            print("    ->", len(text), text[:limit])
    elif d["type"] == "result":
        print(d["subtype"], d["num_turns"], d["usage"], d["modelUsage"])
