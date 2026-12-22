# IDR Crypto Streaming

A real-time data pipeline for the Indonesian rupiah crypto market. Trades from
[Indodax](https://indodax.com), Indonesia's largest exchange, are collected from its public
WebSocket, streamed through Kafka, and turned into candles and alerts with Flink. They are then
stored in ClickHouse (for live queries) and Iceberg (for history).

The data is not a cleaned Kaggle file. It is a live feed with disconnects, replays, duplicates,
undocumented formats and pairs that get listed or delisted while the pipeline runs. Most of the
work is making sure none of that silently corrupts the numbers.

```
Indodax WS/REST ──> collector ──> Kafka (+ Apicurio, Avro) ──> Flink SQL ──> ClickHouse ──> Grafana
                                     ^                              │
PostgreSQL (pairs, alert_rules) ──> Debezium (CDC)                  └──> Iceberg on MinIO <── Airflow + dbt
```

## Status

| Phase | What | State |
|---|---|---|
| 1 | Collector → Kafka with Avro schemas | **done** (tested offline, live check pending) |
| 2 | PostgreSQL + Debezium CDC for `pairs` and `alert_rules` | next |
| 3 | Flink SQL: dedup, 1m/5m candles, temporal join, alerts → ClickHouse | |
| 4 | Raw trades to Iceberg on MinIO | |
| 5 | dbt marts + Airflow: reconciliation against Indodax's own OHLC, compaction | |
| 6 | Proof runs (restart without loss, replay, latency p50/p95) + Grafana | |
| 7 | Write-up | |

## Phase 1: the collector

`src/collector` keeps one WebSocket connection subscribed to the top N IDR pairs by 24h volume
and writes every trade to the `indodax.trades.raw` topic, keyed by pair.

**Delivery is at-least-once, and gaps are detected rather than assumed away.**

- Offsets are committed to a state file only after Kafka has acknowledged the batch
  (idempotent producer, `acks=all`). A crash replays a few trades instead of losing them.
- On reconnect the collector resubscribes with `recover: true` from the last committed offset,
  and the server replays what was missed.
- If the server cannot recover (epoch changed, or `recovered: false`), or a channel's offset
  jumps, the collector fills the gap from the REST `/api/trades` endpoint.
- If REST history no longer reaches back far enough, the loss is counted in
  `collector_gaps_total{kind="unfillable"}` and logged.
- Duplicates from replays are dropped in memory, and again in Flink on `(pair, seq)`.
- Rows that cannot be parsed go to `indodax.trades.dlq` with the reason; the stream keeps going.
- A pair whose subscription is rejected (for example, delisted while offline) is dropped without
  stopping the other pairs.
- REST calls are rate-limited client-side to 120/min (Indodax allows 180) and retried on 429/5xx.

Prices and volumes stay exact decimal strings in Avro. Flink casts them to `DECIMAL`, so no
float rounding enters the candles.

### What the official docs get wrong or leave out

These were found while writing the parser (sources: the official
[API docs](https://github.com/btcid/indodax-official-api-docs)):

- The REST docs say all timestamps are in milliseconds, but every example is in seconds.
  The parser detects the unit from the magnitude.
- The example `/api/summaries` response is not valid JSON (it has a trailing comma).
- The recover example replays the offset that was asked for, although the text says replay
  starts from the next one. The collector handles both, because duplicates are dropped anyway.
- WebSocket trades carry an IDR volume; REST trades do not, so the collector computes it the way
  the feed rounds it (floored to whole rupiah).
- Whether REST `tid` equals WebSocket `sequence` for the same trade is not documented.
  REST gap-filling relies on it, so `scripts/verify_live.py` checks it against the live API.

## Run it

Needs Docker Desktop and [uv](https://docs.astral.sh/uv/). On Windows with WSL2, cap Docker's
memory in `%UserProfile%\.wslconfig` so a 16 GB laptop stays usable:

```ini
[wsl2]
memory=10GB
```

```bash
git clone https://github.com/nopal-fz/IDR-Crypto-Streaming
cd IDR-Crypto-Streaming
cp .env.example .env          # optional

docker compose --profile core up -d --build
docker compose logs -f collector
```

| URL | What |
|---|---|
| http://localhost:8080 | Kafka UI: open topic `indodax.trades.raw` to see trades arrive (decoded with the schema) |
| http://localhost:8081/apis/registry/v3/groups/default/artifacts | Registered schemas (Apicurio) |
| http://localhost:9108/metrics | Collector metrics |

Stop with `docker compose --profile core down` (add `-v` to also delete Kafka data and the
collector's offsets).

To run only the collector on the host and print trades instead of sending them to Kafka:

```bash
uv sync
SINK=stdout PAIRS=btcidr,usdtidr METRICS_PORT=0 uv run collector
```

### Check the assumptions against the live API

```bash
uv run python scripts/verify_live.py   # about 3 minutes, writes data/live_check/report.json
```

It checks auth with the published token, the timestamp unit, REST `tid` against WebSocket
`sequence`, whether `recover` replays after an 8-second disconnect, and whether 1-minute
candles built from the trades match Indodax's own OHLC endpoint.

## Tests

```bash
uv run pytest -q
```

The tests need no network. They run the collector against a fake Indodax WebSocket server on
localhost that drops connections, replays from offsets, changes epoch, skips offsets and sends
garbage, with a mocked REST API. Each test asserts that every trade arrives exactly once, in
order, and that unrecoverable gaps are counted. A fake schema registry checks the Avro wire
format byte by byte. Frames copied from the official docs are used as fixtures.

## Layout

```
src/collector/    models (normalization), protocol (Centrifugo frames), state (offsets, dedup),
                  rest (rate-limited client), sink (Kafka/Avro), app (main loop), metrics
schemas/          Avro schema for trades
docker/           collector image, topic creation
scripts/          live verification
tests/            unit + end-to-end tests with fake servers
```
