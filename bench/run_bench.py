"""Benchmark driver. Starts fake upstreams and a gateway as child processes, then writes reports/results.json.

Each part is one command that finishes well under 90 s:
    python -m bench.run_bench overhead
    python -m bench.run_bench flaky
    python -m bench.run_bench outage
    python -m bench.run_bench slow
    python -m bench.run_bench budget

Only the processes this script starts are stopped (by their own Popen handles).
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import httpx

from llm_gateway.auth import hash_key

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "src"
REPORTS = ROOT / "reports" / "results.json"
GENERATED = ROOT / "bench" / ".generated"
GATEWAY_PORT = 8101
PRIMARY_PORT = 8111
BACKUP_PORT = 8112
BENCH_KEY = "bench-key-local-only"
REQUESTS = 200
CONCURRENCY = 8
TIMEOUT_S = 1.0

SCENARIOS: dict[str, dict[str, Any]] = {
    # 20% of primary answers are HTTP 500.
    "flaky": {"primary": ["--error-rate", "0.2"], "backup": []},
    # Primary is fully down.
    "outage": {"primary": ["--outage"], "backup": []},
    # 20% of primary answers take 3 s, longer than the 1 s provider timeout.
    "slow": {"primary": ["--slow-rate", "0.2", "--slow-ms", "3000"], "backup": []},
}


def spawn(args: list[str], config: Path | None = None) -> subprocess.Popen:
    env = {**os.environ, "PYTHONPATH": str(SRC)}
    if config is not None:
        env["LLM_GATEWAY_CONFIG"] = str(config)
    return subprocess.Popen([sys.executable, *args], cwd=ROOT, env=env,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def stop(procs: list[subprocess.Popen]) -> None:
    for p in procs:
        if p.poll() is None:
            p.terminate()
            p.wait(timeout=10)


async def wait_ready(url: str, timeout_s: float = 30.0) -> None:
    deadline = time.monotonic() + timeout_s
    async with httpx.AsyncClient() as c:
        while time.monotonic() < deadline:
            try:
                if (await c.get(url)).status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            await asyncio.sleep(0.2)
    raise RuntimeError(f"not ready: {url}")


def fake_args(port: int, faults: list[str]) -> list[str]:
    return ["-m", "bench.fake_upstream", "--port", str(port), *faults]


def gateway_toml(providers: list[tuple[str, int]], db_path: Path, budget_usd: float | None = None) -> str:
    lines = [
        "[gateway]",
        f'db_path = "{db_path.as_posix()}"',
        'policy = "priority"',
        "request_deadline_s = 5.0",
        "max_attempts = 3",
        "backoff_base_s = 0.02",
        "backoff_cap_s = 0.2",
        "cache_ttl_s = 0",
    ]
    for i, (name, port) in enumerate(providers, start=1):
        lines += [
            "", "[[providers]]", f'name = "{name}"', 'kind = "openai"',
            f'base_url = "http://127.0.0.1:{port}"', 'model = "fake-model"',
            f"priority = {i}", "input_price_per_1k = 1.0", "output_price_per_1k = 1.0",
            f"timeout_s = {TIMEOUT_S}", "breaker_failures = 3", "breaker_reset_s = 2.0",
        ]
    lines += [
        "", "[[api_keys]]", 'name = "bench"', f'key_sha256 = "{hash_key(BENCH_KEY)}"',
        "rate_per_s = 100000.0", "burst = 100000",
    ]
    if budget_usd is not None:
        lines.append(f"budget_usd = {budget_usd}")
    return "\n".join(lines) + "\n"


def write_config(name: str, text: str) -> Path:
    GENERATED.mkdir(parents=True, exist_ok=True)
    path = GENERATED / f"{name}.toml"
    path.write_text(text, encoding="utf-8")
    return path


def body(i: int, tag: str) -> dict[str, Any]:
    return {"model": "any", "messages": [{"role": "user", "content": f"{tag} request {i} about topic {i % 7}"}]}


def pct(values: list[float], q: float) -> float:
    s = sorted(values)
    return s[min(len(s) - 1, round(q * (len(s) - 1)))]


async def drive(url: str, headers: dict[str, str], n: int, conc: int, tag: str, timeout: float) -> dict[str, Any]:
    sem = asyncio.Semaphore(conc)
    async with httpx.AsyncClient(timeout=timeout) as client:
        async def one(i: int) -> tuple[bool, float]:
            async with sem:
                start = time.perf_counter()
                try:
                    r = await client.post(url, json=body(i, tag), headers=headers)
                    ok = r.status_code == 200
                except httpx.HTTPError:
                    ok = False
                return ok, (time.perf_counter() - start) * 1000

        results = await asyncio.gather(*(one(i) for i in range(n)))
    latencies = [ms for _, ms in results]
    return {
        "requests": n,
        "success": sum(ok for ok, _ in results),
        "success_rate": round(sum(ok for ok, _ in results) / n, 4),
        "p50_ms": round(pct(latencies, 0.50), 2),
        "p95_ms": round(pct(latencies, 0.95), 2),
    }


def save(part: str, data: dict[str, Any]) -> None:
    REPORTS.parent.mkdir(parents=True, exist_ok=True)
    all_parts = json.loads(REPORTS.read_text(encoding="utf-8")) if REPORTS.exists() else {}
    all_parts[part] = data
    REPORTS.write_text(json.dumps(all_parts, indent=2) + "\n", encoding="utf-8")


GATEWAY_CMD = ["-m", "uvicorn", "llm_gateway.app:create_app", "--factory",
               "--port", str(GATEWAY_PORT), "--log-level", "warning"]
GW_URL = f"http://127.0.0.1:{GATEWAY_PORT}/v1/chat/completions"
GW_HEADERS = {"Authorization": f"Bearer {BENCH_KEY}"}
DIRECT_URL = f"http://127.0.0.1:{PRIMARY_PORT}/v1/chat/completions"


async def run_overhead() -> dict[str, Any]:
    procs = [spawn(fake_args(PRIMARY_PORT, []))]
    try:
        await wait_ready(f"http://127.0.0.1:{PRIMARY_PORT}/health")
        cfg = write_config("overhead", gateway_toml([("primary", PRIMARY_PORT)], GENERATED / "overhead.db"))
        procs.append(spawn(GATEWAY_CMD, cfg))
        await wait_ready(f"http://127.0.0.1:{GATEWAY_PORT}/health")
        direct = await drive(DIRECT_URL, {}, 300, 1, "direct", 10.0)
        gateway = await drive(GW_URL, GW_HEADERS, 300, 1, "gw", 10.0)
    finally:
        stop(procs)
    return {"direct": direct, "gateway": gateway,
            "added_p50_ms": round(gateway["p50_ms"] - direct["p50_ms"], 2),
            "added_p95_ms": round(gateway["p95_ms"] - direct["p95_ms"], 2),
            "concurrency": 1, "fault_profile": "none"}


async def run_fault_scenario(name: str) -> dict[str, Any]:
    spec = SCENARIOS[name]
    procs = [spawn(fake_args(PRIMARY_PORT, spec["primary"])), spawn(fake_args(BACKUP_PORT, spec["backup"]))]
    try:
        await wait_ready(f"http://127.0.0.1:{PRIMARY_PORT}/health")
        await wait_ready(f"http://127.0.0.1:{BACKUP_PORT}/health")
        direct = await drive(DIRECT_URL, {}, REQUESTS, CONCURRENCY, "direct", TIMEOUT_S)
        cfg = write_config(name, gateway_toml([("primary", PRIMARY_PORT), ("backup", BACKUP_PORT)],
                                              GENERATED / f"{name}.db"))
        procs.append(spawn(GATEWAY_CMD, cfg))
        await wait_ready(f"http://127.0.0.1:{GATEWAY_PORT}/health")
        gateway = await drive(GW_URL, GW_HEADERS, REQUESTS, CONCURRENCY, "gw", 10.0)
    finally:
        stop(procs)
    return {"faults": SCENARIOS[name], "requests": REQUESTS, "concurrency": CONCURRENCY,
            "provider_timeout_s": TIMEOUT_S,
            "without_gateway_success_rate": direct["success_rate"],
            "with_gateway_success_rate": gateway["success_rate"],
            "direct": direct, "gateway": gateway}


async def run_budget() -> dict[str, Any]:
    budget_usd = 2.0
    db = GENERATED / "budget.db"
    db.unlink(missing_ok=True)
    procs = [spawn(fake_args(PRIMARY_PORT, []))]
    try:
        await wait_ready(f"http://127.0.0.1:{PRIMARY_PORT}/health")
        cfg = write_config("budget", gateway_toml([("primary", PRIMARY_PORT)], db, budget_usd=budget_usd))
        procs.append(spawn(GATEWAY_CMD, cfg))
        await wait_ready(f"http://127.0.0.1:{GATEWAY_PORT}/health")
        sent = 200
        async with httpx.AsyncClient(timeout=20.0) as client:
            async def one(i: int) -> int:
                r = await client.post(GW_URL, json=body(i, "budget"), headers=GW_HEADERS)
                return r.status_code
            codes = await asyncio.gather(*(one(i) for i in range(sent)))
    finally:
        stop(procs)
    conn = sqlite3.connect(db)
    limit, spent, reserved = conn.execute(
        "SELECT limit_micro, spent_micro, reserved_micro FROM budgets WHERE key_name = 'bench'").fetchone()
    conn.close()
    return {"requests_sent": sent, "parallel": sent, "budget_usd": budget_usd,
            "served_200": codes.count(200), "refused_402": codes.count(402),
            "other_status": sorted({c for c in codes if c not in (200, 402)}),
            "limit_micro": limit, "spent_micro": spent, "reserved_micro_after": reserved,
            "spent_within_limit": spent <= limit}


def main() -> None:
    part = sys.argv[1] if len(sys.argv) > 1 else ""
    if part == "overhead":
        data = asyncio.run(run_overhead())
    elif part in SCENARIOS:
        data = asyncio.run(run_fault_scenario(part))
    elif part == "budget":
        data = asyncio.run(run_budget())
    else:
        raise SystemExit("usage: python -m bench.run_bench overhead|flaky|outage|slow|budget")
    save(part, data)
    print(json.dumps({part: data}, indent=2))


if __name__ == "__main__":
    main()
