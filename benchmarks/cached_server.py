"""Run a gateway checkout over STDIO with provider HTTP answers cached on disk.

Usage: python cached_server.py <gateway checkout> <cache dir>

Run it with the interpreter of the checkout under test. Every version then sees
the same provider answers, repeated runs do not hit provider rate limits, and a
finished benchmark can be replayed offline. Server errors and 429s are not
cached. Set BENCH_CACHE_ONLY=1 to refuse anything not already cached.
"""

import asyncio
import hashlib
import json
import os
import runpy
import sys
from pathlib import Path

import httpx

ROOT, CACHE = Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve()
CACHE.mkdir(parents=True, exist_ok=True)
_send = httpx.AsyncClient.send
_locks: dict[str, asyncio.Lock] = {}


async def send(self: httpx.AsyncClient, request: httpx.Request, **kwargs) -> httpx.Response:
    accept = request.headers.get("accept", "")
    key = hashlib.sha256("\n".join([request.method, str(request.url), accept]).encode()).hexdigest()
    body, meta = CACHE / (key + ".body"), CACHE / (key + ".json")
    async with _locks.setdefault(key, asyncio.Lock()):
        if meta.exists():
            info = json.loads(meta.read_text())
            headers = {"content-type": info["content_type"]}
            return httpx.Response(
                info["status"], headers=headers, content=body.read_bytes(), request=request
            )
        if os.environ.get("BENCH_CACHE_ONLY"):
            raise httpx.ConnectError("not in the benchmark cache", request=request)
        for attempt in range(4):
            response = await _send(self, request, **kwargs)
            if response.status_code != 429 or attempt == 3:
                break
            await response.aclose()
            await asyncio.sleep(5 * 2**attempt)
        content = await response.aread()
        if response.status_code < 500 and response.status_code != 429:
            body.write_bytes(content)
            meta.write_text(
                json.dumps(
                    {
                        "url": str(request.url),
                        "accept": accept,
                        "status": response.status_code,
                        "content_type": response.headers.get("content-type", ""),
                    }
                )
            )
        return response


httpx.AsyncClient.send = send
os.chdir(ROOT)
sys.path.insert(0, str(ROOT))
sys.argv = ["main_server.py"]
runpy.run_path(str(ROOT / "main_server.py"), run_name="__main__")
