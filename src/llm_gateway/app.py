"""FastAPI app: OpenAI-compatible /v1/chat/completions, /metrics, /health."""

from __future__ import annotations

import os
import random
import time
import uuid
from collections.abc import Callable
from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from prometheus_client import CONTENT_TYPE_LATEST

from .budget import Budget, usd_to_micro
from .cache import ResponseCache
from .config import GatewayConfig, load_config
from .errors import GatewayError
from .events import emit, setup_logging
from .gateway import Gateway
from .metrics import Metrics
from .providers import make_provider
from .ratelimit import RateLimiter
from .router import Router

KNOWN_ROUTES = {"/v1/chat/completions", "/metrics", "/health"}


def create_app(
    config: GatewayConfig | None = None,
    transports: dict[str, httpx.AsyncBaseTransport] | None = None,
    clock: Callable[[], float] = time.monotonic,
    seed: int = 0,
) -> FastAPI:
    setup_logging()
    cfg = config if config is not None else load_config(
        os.environ.get("LLM_GATEWAY_CONFIG", "config/gateway.example.toml")
    )
    metrics = Metrics()
    budget = Budget(cfg.db_path)
    for k in cfg.keys:
        if k.budget_usd is not None:
            budget.set_limit(k.name, usd_to_micro(k.budget_usd))
    providers = [make_provider(p, clock, (transports or {}).get(p.name)) for p in cfg.providers]
    router = Router(providers, cfg, metrics, clock, random.Random(seed))
    gateway = Gateway(
        cfg, providers, router, budget,
        ResponseCache(cfg.cache_ttl_s, cfg.cache_max_entries, clock, metrics),
        RateLimiter(clock), metrics, clock,
    )

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        yield
        for p in providers:
            await p.aclose()
        budget.close()

    app = FastAPI(title="llm-gateway", lifespan=lifespan)

    @app.middleware("http")
    async def observe(request: Request, call_next: Callable[..., Any]) -> Response:
        rid = (request.headers.get("x-request-id") or uuid.uuid4().hex)[:64]
        request.state.request_id = rid
        route = request.url.path if request.url.path in KNOWN_ROUTES else "other"
        start = time.perf_counter()
        response = await call_next(request)
        elapsed = time.perf_counter() - start
        metrics.requests.labels(route, str(response.status_code)).inc()
        metrics.latency.labels(route).observe(elapsed)
        response.headers["X-Request-Id"] = rid
        emit("http_request", request_id=rid, route=route, status=response.status_code,
             latency_ms=round(elapsed * 1000, 2))
        return response

    @app.exception_handler(GatewayError)
    async def gateway_error(request: Request, exc: GatewayError) -> JSONResponse:
        return JSONResponse(
            {"error": {"type": exc.code, "message": exc.message,
                       "request_id": getattr(request.state, "request_id", "")}},
            status_code=exc.status, headers=exc.headers,
        )

    @app.post("/v1/chat/completions")
    async def chat_completions(request: Request):
        rid = request.state.request_id
        key = gateway.authenticate(request.headers.get("authorization"))
        gateway.check_rate(key)
        try:
            raw = await request.json()
        except ValueError:
            raise GatewayError(400, "invalid_json", "request body is not valid JSON") from None
        body = gateway.prepare(raw)
        if body.get("stream"):
            session = await gateway.open_stream(key, body, rid)
            return StreamingResponse(
                gateway.sse(session, rid), media_type="text/event-stream",
                headers={"X-Gateway-Provider": session.provider.name},
            )
        provider_name, result = await gateway.complete(key, body, rid)
        return JSONResponse(result, headers={"X-Gateway-Provider": provider_name})

    @app.get("/metrics")
    async def metrics_endpoint() -> Response:
        return Response(metrics.render(), media_type=CONTENT_TYPE_LATEST)

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    return app
