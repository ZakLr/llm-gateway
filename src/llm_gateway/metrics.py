"""Prometheus metrics for one gateway instance (own registry, so tests can build many)."""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest


class Metrics:
    def __init__(self) -> None:
        self.registry = CollectorRegistry()
        self.requests = Counter(
            "gateway_http_requests_total", "HTTP requests by route and status.",
            ["route", "status"], registry=self.registry,
        )
        self.latency = Histogram(
            "gateway_http_request_seconds", "Time to response headers by route.",
            ["route"], registry=self.registry,
        )
        self.upstream = Counter(
            "gateway_upstream_attempts_total", "Upstream attempts by provider and outcome.",
            ["provider", "outcome"], registry=self.registry,
        )
        self.breaker = Gauge(
            "gateway_breaker_state", "Circuit breaker state: 0 closed, 1 half-open, 2 open.",
            ["provider"], registry=self.registry,
        )
        self.cache = Counter(
            "gateway_cache_events_total", "Cache events: hit, miss, join (single-flight).",
            ["event"], registry=self.registry,
        )
        self.rate_limited = Counter(
            "gateway_rate_limited_total", "Requests refused by a per-key rate limit.",
            registry=self.registry,
        )
        self.budget_rejected = Counter(
            "gateway_budget_rejected_total", "Requests refused because the key budget is used up.",
            registry=self.registry,
        )

    def render(self) -> bytes:
        return generate_latest(self.registry)
