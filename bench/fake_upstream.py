"""Fake OpenAI-compatible upstream with injected faults. Used by the benchmark and demo.

Run one per port:  python -m bench.fake_upstream --port 8111 --error-rate 0.2
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass

import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

ANSWER_TOKENS = 8
STREAM_CHUNKS = 8


@dataclass(frozen=True)
class Faults:
    error_rate: float = 0.0      # share of requests answered with error_status
    error_status: int = 500
    slow_rate: float = 0.0       # share of requests delayed by slow_ms
    slow_ms: int = 0
    outage: bool = False         # every request answered 503
    cut_after_chunks: int = 0    # stream aborted after this many chunks (0 = never)
    seed: int = 0


def _prompt_tokens(messages: list) -> int:
    return sum(len(str(m.get("content", "")).split()) for m in messages)


def create_app(faults: Faults) -> FastAPI:
    app = FastAPI()
    rng = random.Random(faults.seed)

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/v1/chat/completions")
    async def chat(request: Request):
        body = await request.json()
        messages = body.get("messages", [])
        if faults.outage:
            return JSONResponse({"error": "outage"}, status_code=503)
        if rng.random() < faults.error_rate:
            return JSONResponse({"error": "injected"}, status_code=faults.error_status)
        if faults.slow_rate and rng.random() < faults.slow_rate:
            await asyncio.sleep(faults.slow_ms / 1000)
        usage = {
            "prompt_tokens": _prompt_tokens(messages),
            "completion_tokens": ANSWER_TOKENS,
        }
        usage["total_tokens"] = usage["prompt_tokens"] + ANSWER_TOKENS
        if body.get("stream"):
            return StreamingResponse(_stream(faults, usage), media_type="text/event-stream")
        return JSONResponse({
            "id": uuid.uuid4().hex,
            "object": "chat.completion",
            "model": body.get("model"),
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "fake answer " * 4},
                         "finish_reason": "stop"}],
            "usage": usage,
        })

    return app


async def _stream(faults: Faults, usage: dict) -> AsyncIterator[str]:
    for i in range(STREAM_CHUNKS):
        if faults.cut_after_chunks and i == faults.cut_after_chunks:
            raise ConnectionResetError("injected mid-stream cut")
        chunk = {"object": "chat.completion.chunk",
                 "choices": [{"index": 0, "delta": {"content": "fake "}, "finish_reason": None}]}
        yield f"data: {json.dumps(chunk)}\n\n"
    final = {"object": "chat.completion.chunk", "usage": usage,
             "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]}
    yield f"data: {json.dumps(final)}\n\n"
    yield "data: [DONE]\n\n"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--error-rate", type=float, default=0.0)
    parser.add_argument("--error-status", type=int, default=500)
    parser.add_argument("--slow-rate", type=float, default=0.0)
    parser.add_argument("--slow-ms", type=int, default=0)
    parser.add_argument("--outage", action="store_true")
    parser.add_argument("--cut-after-chunks", type=int, default=0)
    parser.add_argument("--seed", type=int, default=0)
    a = parser.parse_args()
    faults = Faults(a.error_rate, a.error_status, a.slow_rate, a.slow_ms, a.outage,
                    a.cut_after_chunks, a.seed)
    uvicorn.run(create_app(faults), host="127.0.0.1", port=a.port, log_level="warning")


if __name__ == "__main__":
    main()
