"""Upstream adapters. Both return OpenAI-shaped objects; streams yield chunk dicts."""

from __future__ import annotations

import json
import os
from collections.abc import AsyncIterator, Callable
from typing import Any

import httpx

from .breaker import CircuitBreaker
from .config import ProviderConfig
from .errors import UpstreamError

Clock = Callable[[], float]


def _parse(text: str) -> dict[str, Any]:
    try:
        value = json.loads(text)
    except ValueError as exc:
        raise UpstreamError("bad_json") from exc
    if not isinstance(value, dict):
        raise UpstreamError("bad_json")
    return value


def _chunk(model: str, content: str, finish: str | None = None, usage: dict | None = None) -> dict:
    chunk: dict[str, Any] = {
        "object": "chat.completion.chunk",
        "model": model,
        "choices": [{"index": 0, "delta": {"content": content} if content else {}, "finish_reason": finish}],
    }
    if usage is not None:
        chunk["usage"] = usage
    return chunk


def _ollama_usage(data: dict[str, Any]) -> dict[str, int]:
    return {
        "prompt_tokens": int(data.get("prompt_eval_count", 0)),
        "completion_tokens": int(data.get("eval_count", 0)),
    }


class Provider:
    def __init__(
        self, cfg: ProviderConfig, clock: Clock, transport: httpx.AsyncBaseTransport | None = None
    ) -> None:
        self.cfg = cfg
        self.name = cfg.name
        self.breaker = CircuitBreaker(cfg.breaker_failures, cfg.breaker_reset_s, clock)
        headers = {}
        token = os.environ.get(cfg.api_key_env) if cfg.api_key_env else None
        if token:
            headers["Authorization"] = f"Bearer {token}"
        self._http = httpx.AsyncClient(
            base_url=cfg.base_url, headers=headers, timeout=cfg.timeout_s, transport=transport
        )

    @property
    def price_per_1k(self) -> float:
        return self.cfg.input_price_per_1k + self.cfg.output_price_per_1k

    async def aclose(self) -> None:
        await self._http.aclose()

    async def _post(self, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        try:
            resp = await self._http.post(path, json=payload)
        except httpx.HTTPError as exc:
            raise UpstreamError(type(exc).__name__) from exc
        if resp.status_code >= 400:
            raise UpstreamError(f"http_{resp.status_code}", resp.status_code)
        return _parse(resp.text)

    async def _lines(self, path: str, payload: dict[str, Any]) -> AsyncIterator[str]:
        try:
            async with self._http.stream("POST", path, json=payload) as resp:
                if resp.status_code >= 400:
                    raise UpstreamError(f"http_{resp.status_code}", resp.status_code)
                async for line in resp.aiter_lines():
                    yield line
        except httpx.HTTPError as exc:
            raise UpstreamError(type(exc).__name__) from exc


class OpenAIProvider(Provider):
    """Any server with POST /v1/chat/completions (OpenAI, vLLM, llama.cpp server, fakes)."""

    PATH = "/v1/chat/completions"

    async def complete(self, body: dict[str, Any]) -> dict[str, Any]:
        return await self._post(self.PATH, {**body, "model": self.cfg.model, "stream": False})

    async def stream(self, body: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
        lines = self._lines(self.PATH, {**body, "model": self.cfg.model, "stream": True})
        done = False
        try:
            async for line in lines:
                if not line.startswith("data:"):
                    continue
                data = line[5:].strip()
                if data == "[DONE]":
                    done = True
                    break
                yield _parse(data)
        finally:
            await lines.aclose()
        if not done:
            raise UpstreamError("stream_truncated")


class OllamaProvider(Provider):
    """Local Ollama native API (POST /api/chat)."""

    PATH = "/api/chat"

    def _payload(self, body: dict[str, Any], stream: bool) -> dict[str, Any]:
        return {
            "model": self.cfg.model,
            "messages": body["messages"],
            "stream": stream,
            "options": {
                "temperature": body.get("temperature", 0),
                "num_predict": body["max_tokens"],
                "num_ctx": 4096,
                "seed": 0,
            },
        }

    async def complete(self, body: dict[str, Any]) -> dict[str, Any]:
        data = await self._post(self.PATH, self._payload(body, stream=False))
        try:
            content = data["message"]["content"]
        except (KeyError, TypeError) as exc:
            raise UpstreamError("bad_shape") from exc
        return {
            "object": "chat.completion",
            "model": self.cfg.model,
            "choices": [{"index": 0, "message": {"role": "assistant", "content": content}, "finish_reason": "stop"}],
            "usage": _ollama_usage(data),
        }

    async def stream(self, body: dict[str, Any]) -> AsyncIterator[dict[str, Any]]:
        lines = self._lines(self.PATH, self._payload(body, stream=True))
        try:
            async for line in lines:
                if not line.strip():
                    continue
                msg = _parse(line)
                if msg.get("done"):
                    yield _chunk(self.cfg.model, "", finish="stop", usage=_ollama_usage(msg))
                    return
                yield _chunk(self.cfg.model, str(msg.get("message", {}).get("content", "")))
        finally:
            await lines.aclose()
        raise UpstreamError("stream_truncated")


def make_provider(
    cfg: ProviderConfig, clock: Clock, transport: httpx.AsyncBaseTransport | None = None
) -> Provider:
    cls = OllamaProvider if cfg.kind == "ollama" else OpenAIProvider
    return cls(cfg, clock, transport)
