"""Prometheus metrics, scraped by Prometheus/Grafana in a later phase."""

from prometheus_client import Counter, Gauge, Histogram

TRADES = Counter("collector_trades_total", "Trades sent to the sink", ["source"])
DUPLICATES = Counter("collector_duplicates_total", "Trades dropped as already seen", ["source"])
BAD_RECORDS = Counter("collector_bad_records_total", "Rows sent to the DLQ")
RECONNECTS = Counter("collector_reconnects_total", "WebSocket reconnects", ["reason"])
GAPS = Counter("collector_gaps_total", "Detected gaps filled from REST", ["kind"])
LAST_TRADE_TS = Gauge("collector_last_trade_timestamp_seconds", "Latest trade time", ["pair"])
INGEST_DELAY = Histogram(
    "collector_ingest_delay_seconds",
    "Time between the trade on the exchange and the collector receiving it",
    buckets=(0.25, 0.5, 1, 2, 5, 10, 30, 60, 300),
)
