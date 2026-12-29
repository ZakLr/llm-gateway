"""One-command demo, in process, no Ollama and no open ports.

The primary upstream fails every request with HTTP 500. The gateway falls back to the
backup, streams a reply, then runs the key's budget out.

    python demo.py
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import httpx  # noqa: E402

from bench.fake_upstream import Faults, create_app as fake_app  # noqa: E402
from llm_gateway.app import create_app  # noqa: E402
from llm_gateway.auth import hash_key  # noqa: E402
from llm_gateway.config import GatewayConfig, KeyConfig, ProviderConfig  # noqa: E402

DEMO_KEY = "demo-key-local-only"


def build() -> httpx.AsyncClient:
    cfg = GatewayConfig(
        providers=(
            ProviderConfig(name="primary", kind="openai", base_url="http://primary", model="m",
                           priority=1, input_price_per_1k=1.0, output_price_per_1k=1.0,
                           timeout_s=1.0, breaker_failures=2, breaker_reset_s=30.0),
            ProviderConfig(name="backup", kind="openai", base_url="http://backup", model="m",
                           priority=2, input_price_per_1k=1.0, output_price_per_1k=1.0, timeout_s=1.0),
        ),
        keys=(KeyConfig(name="demo", key_sha256=hash_key(DEMO_KEY), rate_per_s=1000.0, burst=1000, budget_usd=0.30),),
        db_path=":memory:",
        backoff_base_s=0.01,
        backoff_cap_s=0.05,
        cache_ttl_s=0,
    )
    transports = {
        "primary": httpx.ASGITransport(app=fake_app(Faults(error_rate=1.0))),
        "backup": httpx.ASGITransport(app=fake_app(Faults())),
    }
    app = create_app(cfg, transports=transports)
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gateway")


async def main() -> None:
    client = build()
    logging.getLogger("llm_gateway").setLevel(logging.WARNING)  # keep the demo output readable
    headers = {"Authorization": f"Bearer {DEMO_KEY}"}
    url = "/v1/chat/completions"

    r = await client.post(url, json={"messages": [{"role": "user", "content": "Hello"}]}, headers=headers)
    print(f"1. normal request      -> HTTP {r.status_code}, served by {r.headers['X-Gateway-Provider']}")

    r = await client.post(url, json={"stream": True, "messages": [{"role": "user", "content": "Stream please"}]},
                          headers=headers)
    frames = [line for line in r.text.splitlines() if line.startswith("data: ") and "[DONE]" not in line]
    print(f"2. streamed request    -> HTTP {r.status_code}, served by {r.headers['X-Gateway-Provider']}, "
          f"{len(frames)} SSE frames, ends with [DONE]: {r.text.rstrip().endswith('data: [DONE]')}")

    codes: dict[int, int] = {}
    for i in range(20):
        r = await client.post(url, json={"messages": [{"role": "user", "content": f"spend {i} " * 20}],
                                         "max_tokens": 200}, headers=headers)
        codes[r.status_code] = codes.get(r.status_code, 0) + 1
    print(f"3. 20 more requests    -> status counts {json.dumps(codes, sort_keys=True)} (402 = budget used up)")

    metrics = (await client.get("/metrics")).text
    breaker = [line for line in metrics.splitlines() if line.startswith('gateway_breaker_state{provider="primary"}')]
    print(f"4. primary breaker     -> {breaker[0].split()[-1]} (0 closed, 1 half-open, 2 open)")
    await client.aclose()


if __name__ == "__main__":
    asyncio.run(main())
