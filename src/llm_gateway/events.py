"""Structured JSON log events. Callers pass metadata only, never prompt text."""

from __future__ import annotations

import json
import logging
import sys
import time
from typing import Any

_logger = logging.getLogger("llm_gateway")


def setup_logging() -> None:
    if _logger.handlers:
        return
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(message)s"))
    _logger.addHandler(handler)
    _logger.setLevel(logging.INFO)


def emit(event: str, **fields: Any) -> None:
    _logger.info(json.dumps({"ts": round(time.time(), 3), "event": event, **fields}, default=str))
