"""The Kafka sink's Avro path, checked against a fake Confluent-compatible registry.

No broker is needed: we only serialize. The fake answers 404 to the newer "associations"
lookup, like Apicurio's compatibility API, to prove the client falls back to registering.
"""

import io
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import fastavro

from collector.models import from_ws_row
from collector.sink import SCHEMA_PATH, KafkaAvroSink, producer_config


class FakeRegistry(BaseHTTPRequestHandler):
    calls: list = []

    def _json(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.calls.append(("POST", self.path, json.loads(body)))
        self._json(200, {"id": 7})

    def do_GET(self):
        self.calls.append(("GET", self.path, None))
        self._json(404, {"error_code": 40401, "message": "not found"})

    def log_message(self, *args):
        pass


def test_avro_payload_roundtrip():
    server = HTTPServer(("127.0.0.1", 0), FakeRegistry)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        url = f"http://127.0.0.1:{server.server_port}/apis/ccompat/v7"
        sink = KafkaAvroSink("127.0.0.1:1", url, "indodax.trades.raw", "indodax.trades.dlq")
        trade = from_ws_row(
            ["btcidr", 1635274052, 21999427, "buy", 881991000, "29740", "1"], offset=5
        )
        payload = sink.value_ser(trade, sink._ctx())
    finally:
        server.shutdown()

    posts = [c for c in FakeRegistry.calls if c[0] == "POST"]
    assert posts and posts[0][1].startswith("/apis/ccompat/v7/subjects/indodax.trades.raw-value/")
    assert payload[0] == 0 and int.from_bytes(payload[1:5], "big") == 7  # wire format
    schema = fastavro.parse_schema(json.loads(SCHEMA_PATH.read_text()))
    decoded = fastavro.schemaless_reader(io.BytesIO(payload[5:]), schema)
    assert decoded["seq"] == 21999427 and decoded["price"] == "881991000"
    assert decoded["ws_offset"] == 5


def test_producer_is_idempotent():
    cfg = producer_config("kafka:9092")
    assert cfg["enable.idempotence"] is True and cfg["acks"] == "all"
