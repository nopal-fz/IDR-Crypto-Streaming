"""Collector settings, read from environment variables (see .env.example)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field

# Static market-data token published in Indodax's official docs (Marketdata-websocket.md).
# It is the same for every client and only grants read access to public market data.
PUBLIC_WS_TOKEN = (
    "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJleHAiOjE5NDY2MTg0MTV9."
    "UR1lBM6Eqh0yWz-PVirw1uPCxe60FdchR8eNVdsskeo"
)


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default).strip()


@dataclass
class Config:
    ws_url: str = "wss://ws3.indodax.com/ws/"
    ws_token: str = PUBLIC_WS_TOKEN
    rest_url: str = "https://indodax.com"
    rest_per_minute: float = 120
    pairs: list[str] = field(default_factory=list)
    top_n: int = 20
    sink: str = "kafka"
    kafka_bootstrap: str = "localhost:29092"
    registry_url: str = "http://localhost:8081/apis/ccompat/v7"
    topic: str = "indodax.trades.raw"
    dlq_topic: str = "indodax.trades.dlq"
    state_path: str = "data/collector-state.json"
    commit_interval_s: float = 1.0
    ping_interval_s: float = 20.0
    idle_timeout_s: float = 60.0
    initial_backoff_s: float = 1.0
    max_backoff_s: float = 60.0
    metrics_port: int = 9108

    @classmethod
    def from_env(cls) -> Config:
        pairs = [p.strip().lower() for p in _env("PAIRS", "").split(",") if p.strip()]
        return cls(
            ws_url=_env("WS_URL", cls.ws_url),
            ws_token=_env("WS_TOKEN", cls.ws_token),
            rest_url=_env("REST_URL", cls.rest_url),
            rest_per_minute=float(_env("REST_PER_MINUTE", str(cls.rest_per_minute))),
            pairs=pairs,
            top_n=int(_env("TOP_N", str(cls.top_n))),
            sink=_env("SINK", cls.sink),
            kafka_bootstrap=_env("KAFKA_BOOTSTRAP", cls.kafka_bootstrap),
            registry_url=_env("SCHEMA_REGISTRY_URL", cls.registry_url),
            topic=_env("TOPIC", cls.topic),
            dlq_topic=_env("DLQ_TOPIC", cls.dlq_topic),
            state_path=_env("STATE_PATH", cls.state_path),
            commit_interval_s=float(_env("COMMIT_INTERVAL_S", str(cls.commit_interval_s))),
            ping_interval_s=float(_env("PING_INTERVAL_S", str(cls.ping_interval_s))),
            idle_timeout_s=float(_env("IDLE_TIMEOUT_S", str(cls.idle_timeout_s))),
            max_backoff_s=float(_env("MAX_BACKOFF_S", str(cls.max_backoff_s))),
            metrics_port=int(_env("METRICS_PORT", str(cls.metrics_port))),
        )
