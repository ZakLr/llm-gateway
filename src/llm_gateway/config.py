"""Load and validate the gateway TOML config."""

from __future__ import annotations

import tomllib
from dataclasses import dataclass
from pathlib import Path

POLICIES = ("priority", "weighted", "cheapest")
KINDS = ("openai", "ollama")


@dataclass(frozen=True)
class ProviderConfig:
    name: str
    kind: str
    base_url: str
    model: str
    priority: int = 1
    weight: int = 1
    input_price_per_1k: float = 0.0
    output_price_per_1k: float = 0.0
    timeout_s: float = 10.0
    breaker_failures: int = 3
    breaker_reset_s: float = 10.0
    api_key_env: str | None = None


@dataclass(frozen=True)
class KeyConfig:
    name: str
    key_sha256: str
    rate_per_s: float = 10.0
    burst: int = 20
    budget_usd: float | None = None


@dataclass(frozen=True)
class GatewayConfig:
    providers: tuple[ProviderConfig, ...]
    keys: tuple[KeyConfig, ...]
    policy: str = "priority"
    db_path: str = "data/gateway.db"
    request_deadline_s: float = 10.0
    max_attempts: int = 3
    backoff_base_s: float = 0.05
    backoff_cap_s: float = 1.0
    cache_ttl_s: float = 60.0
    cache_max_entries: int = 1024
    default_max_tokens: int = 256

    def __post_init__(self) -> None:
        if self.policy not in POLICIES:
            raise ValueError(f"policy must be one of {POLICIES}")
        if not self.providers:
            raise ValueError("at least one [[providers]] entry is required")
        if len({p.name for p in self.providers}) != len(self.providers):
            raise ValueError("provider names must be unique")
        for p in self.providers:
            if p.kind not in KINDS:
                raise ValueError(f"provider {p.name}: kind must be one of {KINDS}")
            if p.weight < 1 or p.timeout_s <= 0:
                raise ValueError(f"provider {p.name}: weight >= 1 and timeout_s > 0")
            if p.input_price_per_1k < 0 or p.output_price_per_1k < 0:
                raise ValueError(f"provider {p.name}: prices must be >= 0")
        if len({k.name for k in self.keys}) != len(self.keys):
            raise ValueError("api key names must be unique")
        for k in self.keys:
            if len(k.key_sha256) != 64:
                raise ValueError(f"key {k.name}: key_sha256 must be a 64-char hex sha256")
            if k.budget_usd is not None and k.budget_usd < 0:
                raise ValueError(f"key {k.name}: budget_usd must be >= 0")
        if self.max_attempts < 1 or self.default_max_tokens < 1:
            raise ValueError("max_attempts and default_max_tokens must be >= 1")


def load_config(path: str | Path) -> GatewayConfig:
    raw = tomllib.loads(Path(path).read_text(encoding="utf-8"))
    return GatewayConfig(
        providers=tuple(ProviderConfig(**p) for p in raw.get("providers", [])),
        keys=tuple(KeyConfig(**k) for k in raw.get("api_keys", [])),
        **raw.get("gateway", {}),
    )
