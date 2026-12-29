# llm-gateway

**One API in front of your AI providers. It keeps answering when one of them fails.**

[![ci](https://github.com/ZakLr/llm-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/ZakLr/llm-gateway/actions/workflows/ci.yml) ![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-0f766e) [![MIT license](https://img.shields.io/badge/license-MIT-0f766e)](LICENSE)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/overview-dark.svg">
  <img alt="In a full provider outage 0 of 200 requests succeed directly and 200 of 200 through the gateway" src="docs/images/overview-light.svg">
</picture>

Point your OpenAI client at the gateway and keep your code the same. The gateway takes care of:

- **Failover.** On a timeout, a rate limit or a server error, it tries the next provider. A provider that keeps failing is skipped until it recovers.
- **Budgets.** Each API key has a spend limit. The money is reserved before the call, so parallel requests cannot go over it.
- **Speed limits and caching.** Each key has its own rate limit and its own cache. Identical requests at the same time share one call.
- **Streaming.** Works for normal and streamed answers.
- **Monitoring.** Prometheus metrics and JSON logs. Prompts are never logged.

## Quickstart

```bash
git clone https://github.com/ZakLr/llm-gateway && cd llm-gateway
pip install -e ".[dev]"
python demo.py        # failover and budgets in one process, no network needed
```

Run it with your own providers:

```bash
python -m llm_gateway.auth my-secret-key       # prints the digest to put in the config
LLM_GATEWAY_CONFIG=config/gateway.example.toml \
  uvicorn llm_gateway.app:create_app --factory --port 8101
```

## How it works

```mermaid
flowchart LR
    App[Client app] -->|Bearer key| GW[Gateway]
    GW --> Auth[Key check and token bucket]
    Auth --> Cache[Cache and single-flight, per key]
    Cache --> Budget[Budget reservation in SQLite]
    Budget --> Router[Routing, fallback, retries, deadline]
    Router --> B1[Provider A, with breaker]
    Router --> B2[Provider B, with breaker]
    Router --> B3[Ollama, with breaker]
```

## Results

200 requests per test, with fake providers that fail on purpose.

| Problem with the main provider | Direct | Through the gateway |
|---|---|---|
| Completely down | 0% | **100%** |
| 1 in 5 requests fails | 83.5% | **100%** |
| 1 in 5 answers is too slow | 81.5% | **100%** |

The gateway adds 3.3 ms (median). With 200 parallel requests on one key, spending never went over the budget. [All benchmarks](docs/benchmarks.md)

## Project structure

```text
src/llm_gateway/      app, routing, providers, breaker, budget, cache, metrics
config/               example config
bench/                fake provider and benchmark
reports/              benchmark output, as JSON
docs/                 benchmarks, design notes, images
tests/                38 tests
```

## Good to know

Built for one process: rate limits and breaker state are in memory. It was tested with simulated providers, not with real ones. [Design notes and limits](docs/design.md)

MIT license. Made by [Zakaria Lourghi](https://github.com/ZakLr).
