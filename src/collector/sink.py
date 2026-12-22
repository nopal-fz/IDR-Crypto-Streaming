"""Where trades go. ``KafkaAvroSink`` in production, ``StdoutSink``/``MemorySink`` otherwise.

Contract: ``send`` may buffer; ``flush`` blocks until everything sent so far is acknowledged
and raises ``DeliveryError`` if any record failed. The collector commits its offsets only after
a successful ``flush``.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Protocol

from .models import Trade

SCHEMA_PATH = Path(
    os.environ.get("TRADE_SCHEMA_PATH")
    or Path(__file__).resolve().parents[2] / "schemas" / "trade.avsc"
)


class DeliveryError(RuntimeError):
    pass


class Sink(Protocol):
    def send(self, trade: Trade) -> None: ...
    def send_dlq(self, raw: str, reason: str) -> None: ...
    def flush(self, timeout: float = 30) -> None: ...
    def close(self) -> None: ...


class MemorySink:
    def __init__(self):
        self.trades: list[Trade] = []
        self.dlq: list[tuple[str, str]] = []
        self.flushes = 0

    def send(self, trade: Trade) -> None:
        self.trades.append(trade)

    def send_dlq(self, raw: str, reason: str) -> None:
        self.dlq.append((raw, reason))

    def flush(self, timeout: float = 30) -> None:
        self.flushes += 1

    def close(self) -> None:
        pass


class StdoutSink:
    def send(self, trade: Trade) -> None:
        sys.stdout.write(json.dumps(trade.to_dict()) + "\n")

    def send_dlq(self, raw: str, reason: str) -> None:
        sys.stderr.write(json.dumps({"dlq": reason, "raw": raw}) + "\n")

    def flush(self, timeout: float = 30) -> None:
        sys.stdout.flush()

    def close(self) -> None:
        self.flush()


def load_schema() -> str:
    return SCHEMA_PATH.read_text()


def producer_config(bootstrap: str) -> dict:
    return {
        "bootstrap.servers": bootstrap,
        "enable.idempotence": True,  # no duplicates from producer retries
        "acks": "all",
        "compression.type": "zstd",
        "linger.ms": 50,
        "client.id": "indodax-collector",
    }


class KafkaAvroSink:
    def __init__(self, bootstrap: str, registry_url: str, topic: str, dlq_topic: str):
        from confluent_kafka import Producer
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.avro import AvroSerializer
        from confluent_kafka.serialization import (
            MessageField,
            SerializationContext,
            StringSerializer,
        )

        self._ctx = lambda: SerializationContext(topic, MessageField.VALUE)
        self.topic, self.dlq_topic = topic, dlq_topic
        self.producer = Producer(producer_config(bootstrap))
        registry = SchemaRegistryClient({"url": registry_url})
        self.value_ser = AvroSerializer(
            registry, load_schema(), to_dict=lambda obj, _ctx: obj.to_dict()
        )
        self.key_ser = StringSerializer("utf_8")
        self.failed: list[str] = []

    def _on_delivery(self, err, msg) -> None:
        if err is not None:
            self.failed.append(str(err))

    def send(self, trade: Trade) -> None:
        self.producer.produce(
            self.topic,
            key=self.key_ser(trade.pair),
            value=self.value_ser(trade, self._ctx()),
            on_delivery=self._on_delivery,
        )
        self.producer.poll(0)

    def send_dlq(self, raw: str, reason: str) -> None:
        self.producer.produce(
            self.dlq_topic,
            value=raw.encode("utf-8"),
            headers={"reason": reason.encode("utf-8")},
            on_delivery=self._on_delivery,
        )
        self.producer.poll(0)

    def flush(self, timeout: float = 30) -> None:
        remaining = self.producer.flush(timeout)
        if remaining or self.failed:
            errors, self.failed = self.failed, []
            raise DeliveryError(f"{remaining} undelivered, errors: {errors[:3]}")

    def close(self) -> None:
        self.producer.flush(10)
