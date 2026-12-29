# Benchmarks

[Back to the README](../README.md)

## Results

All numbers come from `reports/results.json`, written by `bench/run_bench.py`. Run each part
with `PYTHONPATH=src python -m bench.run_bench <part>`. The parts are `overhead`, `flaky`,
`outage`, `slow` and `budget`. Fake upstreams are on 127.0.0.1 ports 8111 and 8112; the gateway is on 8101.

Fault scenarios: 200 requests, concurrency 8, provider timeout 1 s. "Without gateway" sends
every request straight to the primary fake. "With gateway" uses the primary and a healthy
backup, with priority routing.

| Scenario (primary fake) | Success without gateway | Success with gateway |
|---|---|---|
| 20% HTTP 500 | 0.835 | 1.000 |
| Full outage (HTTP 503) | 0.000 | 1.000 |
| 20% answers take 3 s (timeout 1 s) | 0.815 | 1.000 |

Latency through the gateway in those runs (ms, p50 / p95): flaky 29.57 / 74.21,
outage 35.51 / 44.06, slow 41.18 / 49.93. The direct baseline in the same runs was
flaky 15.91 / 20.64 and slow 5.91 / 1015.26. In the slow run, the breaker opens after three
timeouts and later requests skip the slow primary, which is why the gateway p95 is lower than the direct p95.

Overhead with no faults, 300 sequential requests, one provider (ms):

| Path | p50 | p95 |
|---|---|---|
| Direct to fake upstream | 1.92 | 2.57 |
| Through gateway | 5.22 | 7.31 |
| Added by gateway | 3.30 | 4.74 |

Budget race: 200 parallel requests on one key with a budget of $2.00 (2,000,000 micro-USD).
14 were served and 186 were refused with HTTP 402. Final spend was 196,000 micro-USD, with
0 reserved after the run. The spend stayed under the limit.

Weak result: the budget refused 186 of 200 requests. Each reservation assumes the full
`default_max_tokens` (256) at the highest provider price, so during a burst the reserved
money is unavailable to other requests. The reservation is the safe side, but it makes the
budget tighter than the real spend. Lowering `default_max_tokens` or setting `max_tokens`
per request would reduce this. Not tuned here.

Parallel budget result: the counts depend on request timing. Run it again and the served count will change; the no-overspend check does not.
