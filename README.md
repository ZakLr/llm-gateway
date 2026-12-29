<p align="center">
  <img src="docs/images/banner.svg" alt="llm-gateway. An octopus operator moves plugs away from a broken provider">
</p>

<p align="center"><b>One API in front of your AI providers. It keeps answering when one of them fails.</b></p>

<p align="center"><a href="#try-it">Try it</a> &nbsp;·&nbsp; <a href="#how-it-works">How it works</a> &nbsp;·&nbsp; <a href="#does-it-work">Does it work?</a> &nbsp;·&nbsp; <a href="docs/design.md">Design notes</a></p>

<p align="center"><a href="https://github.com/ZakLr/llm-gateway/actions/workflows/ci.yml"><img src="https://github.com/ZakLr/llm-gateway/actions/workflows/ci.yml/badge.svg" alt="ci"></a> <img src="https://img.shields.io/badge/python-3.11%2B-0f766e" alt="Python 3.11+"> <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-0f766e" alt="MIT license"></a></p>

AI providers go down. They get slow, they hit limits, and your app goes down with them.

Put this gateway in the middle and keep your OpenAI client as it is. When one provider stops answering, the next one takes the call.

- **Failover.** Timeout, rate limit or server error? It tries the next provider, and skips the broken one until it recovers.
- **Budgets that hold.** Money is set aside *before* each call, so even 200 requests at once can't overspend.
- **No double work.** Same request twice at the same moment? One call, shared answer. Each key has its own cache.
- **Streaming** works too.
- **You can see inside.** Prometheus metrics and JSON logs, and your prompts are never logged.

<img src="docs/images/demo.svg" alt="Animated terminal showing real output from the project, shortened">

## Try it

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

<img src="docs/images/how-it-works.svg" alt="Requests pass key check, cache and budget, then go to the first provider that works">

## Does it work?

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/results-dark.svg">
  <img alt="In a full provider outage 0 of 200 requests succeed directly and 200 of 200 through the gateway" src="docs/images/results-light.svg">
</picture>

200 requests per test, with fake providers that fail on purpose.

| Problem with the main provider | Direct | Through the gateway |
|---|---|---|
| Completely down | 0% | **100%** |
| 1 in 5 requests fails | 83.5% | **100%** |
| 1 in 5 answers is too slow | 81.5% | **100%** |

The gateway adds 3.3 ms (median). With 200 parallel requests on one key, spending never went over the budget. [All benchmarks](docs/benchmarks.md)

## What's in the box

```text
src/llm_gateway/      app, routing, providers, breaker, budget, cache, metrics
config/               example config
bench/                fake provider and benchmark
reports/              benchmark output, as JSON
docs/                 benchmarks, design notes, images
tests/                38 tests
```

## Good to know

Built for one process: rate limits and breaker state are in memory. It was tested with simulated providers, not with real ones. The full list is in the [design notes](docs/design.md).

Found a bug? [Open an issue](https://github.com/ZakLr/llm-gateway/issues), I'd like to see it.

---

<p align="center">Made by <a href="https://github.com/ZakLr">Zakaria Lourghi</a> · MIT license</p>
