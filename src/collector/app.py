"""Collector main loop: keep a WebSocket subscription alive and never silently lose a trade.

Delivery is at-least-once. Offsets are committed only after the sink confirms delivery, so a
crash or reconnect replays a few trades; those are dropped here when still in memory and by
Flink's dedup on (pair, seq) otherwise. Lost data is never assumed away:

* reconnect          -> resubscribe with ``recover`` from the last committed offset
* recover impossible -> (epoch changed or server says not recovered) fill from REST
* offset jumps       -> fill from REST
* REST also too late -> count it in ``collector_gaps_total{kind="unfillable"}``
"""

from __future__ import annotations

import asyncio
import copy
import itertools
import json
import logging
import signal
import time

import websockets

from . import metrics as m
from .config import Config
from .models import BadRecord, Trade, from_ws_row
from .protocol import (
    Publication,
    Reply,
    ServerPing,
    auth_cmd,
    pair_of,
    parse,
    ping_cmd,
    split_frame,
    subscribe_cmd,
    trade_channel,
)
from .rest import IndodaxRest
from .sink import DeliveryError, Sink
from .state import SeenSet, StateStore

log = logging.getLogger("collector")


class IdleTimeout(Exception):
    pass


class AuthError(Exception):
    pass


class Collector:
    def __init__(self, cfg: Config, sink: Sink, rest: IndodaxRest, state: StateStore):
        self.cfg, self.sink, self.rest, self.state = cfg, sink, rest, state
        self.seen = SeenSet()
        self.channels: list[str] = []
        self._ids = itertools.count(1)
        self._pending_subs: dict[int, tuple[str, int | None]] = {}
        self._committed = copy.deepcopy(state.channels)
        self._ws = None
        self.sessions = 0

    # ---- lifecycle -------------------------------------------------------------------------

    async def run(self) -> None:
        pairs = self.cfg.pairs or await self.rest.top_pairs(self.cfg.top_n)
        self.channels = [trade_channel(p) for p in pairs]
        log.info("subscribing to %d pairs: %s", len(pairs), ", ".join(pairs))
        backoff = self.cfg.initial_backoff_s
        try:
            while True:
                started = time.monotonic()
                try:
                    await self._session()
                    reason = "closed"
                except (websockets.ConnectionClosed, OSError) as exc:
                    reason = type(exc).__name__
                    log.warning("connection lost: %s", exc)
                except (IdleTimeout, AuthError, DeliveryError, TimeoutError) as exc:
                    reason = type(exc).__name__
                    log.warning("session ended: %s: %s", reason, exc)
                m.RECONNECTS.labels(reason).inc()
                if time.monotonic() - started > 60:
                    backoff = self.cfg.initial_backoff_s
                log.info("reconnecting in %.0fs", backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, self.cfg.max_backoff_s)
        finally:
            try:
                self.commit()
            except DeliveryError as exc:
                log.error("final commit failed, will replay on next start: %s", exc)

    async def _session(self) -> None:
        async with websockets.connect(
            self.cfg.ws_url, open_timeout=15, ping_interval=None, max_size=2**22
        ) as ws:
            self._ws = ws
            self.sessions += 1
            await self._authenticate(ws)
            self._pending_subs.clear()
            for ch in self.channels:
                offset = self.state.get(ch).offset
                cmd_id = next(self._ids)
                self._pending_subs[cmd_id] = (ch, offset)
                await self._send(subscribe_cmd(ch, cmd_id, recover_offset=offset))
            last_commit = last_frame = time.monotonic()
            while True:
                try:
                    text = await asyncio.wait_for(ws.recv(), timeout=self.cfg.ping_interval_s)
                except TimeoutError:
                    if time.monotonic() - last_frame > self.cfg.idle_timeout_s:
                        raise IdleTimeout(f"no frame for {self.cfg.idle_timeout_s:.0f}s") from None
                    await self._send(ping_cmd(next(self._ids)))
                    continue
                last_frame = time.monotonic()
                await self.handle_text(text)
                if time.monotonic() - last_commit >= self.cfg.commit_interval_s:
                    self.commit()
                    last_commit = time.monotonic()

    async def _authenticate(self, ws) -> None:
        cmd_id = next(self._ids)
        await self._send(auth_cmd(self.cfg.ws_token, cmd_id))
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            text = await asyncio.wait_for(ws.recv(), timeout=deadline - time.monotonic())
            for obj in split_frame(text):
                frame = parse(obj)
                if isinstance(frame, Reply) and frame.id == cmd_id:
                    if frame.error:
                        raise AuthError(str(frame.error))
                    return
        raise AuthError("no reply to auth")

    async def _send(self, obj: dict) -> None:
        await self._ws.send(json.dumps(obj))

    # ---- commit ----------------------------------------------------------------------------

    def commit(self) -> None:
        """Flush the sink, then persist offsets. On failure roll back to the last commit."""
        try:
            self.sink.flush()
        except DeliveryError:
            self.state.channels = copy.deepcopy(self._committed)
            self.seen = SeenSet()  # failed trades must not be treated as already sent
            raise
        self.state.save()
        self._committed = copy.deepcopy(self.state.channels)

    # ---- frames ----------------------------------------------------------------------------

    async def handle_text(self, text: str) -> None:
        try:
            objs = split_frame(text)
        except json.JSONDecodeError as exc:
            self._dlq(text, f"invalid_json: {exc}")
            return
        for obj in objs:
            frame = parse(obj)
            if isinstance(frame, ServerPing):
                await self._ws.send("{}")
            elif isinstance(frame, Reply):
                if frame.id in self._pending_subs:
                    channel, requested = self._pending_subs.pop(frame.id)
                    await self._on_subscribed(channel, requested, frame)
                elif frame.error:
                    log.warning("command %s failed: %s", frame.id, frame.error)
            elif isinstance(frame, Publication):
                await self._on_publication(frame.channel, frame.rows, frame.offset, "ws")
            else:
                self._dlq(json.dumps(obj), "unknown_frame")

    async def _on_subscribed(self, channel: str, requested: int | None, reply: Reply) -> None:
        if reply.error:
            # e.g. a pair delisted while we were offline: keep the other pairs running
            log.error("subscribe %s failed: %s; dropping channel", channel, reply.error)
            if channel in self.channels:
                self.channels.remove(channel)
            return
        st = self.state.get(channel)
        result = reply.result
        epoch = result.get("epoch")
        for pub in reply.publications:
            await self._on_publication(channel, pub.rows, pub.offset, "ws_recover")
        if requested is not None:
            epoch_changed = bool(st.epoch and epoch and str(epoch) != str(st.epoch))
            if result.get("recovered") is False or epoch_changed:
                m.GAPS.labels("recover_failed").inc()
                log.warning("%s: server could not recover from offset %s", channel, requested)
                await self._rest_fill(channel)
                st.offset = result.get("offset", st.offset)
        elif st.offset is None:
            st.offset = result.get("offset")
        if epoch is not None:
            st.epoch = str(epoch)

    async def _on_publication(
        self, channel: str, rows: list, offset: int | None, source: str
    ) -> None:
        st = self.state.get(channel)
        if source == "ws" and offset is not None and st.offset is not None:
            if offset > st.offset + 1:
                m.GAPS.labels("offset_jump").inc()
                log.warning("%s: offset jumped %s -> %s", channel, st.offset, offset)
                await self._rest_fill(channel)
        for row in rows:
            try:
                trade = from_ws_row(row, offset=offset, source=source)
            except BadRecord as exc:
                self._dlq(json.dumps({"channel": channel, "offset": offset, "row": row}), str(exc))
                continue
            self._emit(trade)
        if offset is not None:
            st.offset = max(st.offset or 0, offset)

    async def _rest_fill(self, channel: str) -> None:
        pair = pair_of(channel)
        st = self.state.get(channel)
        if pair is None or st.last_seq is None:
            return  # nothing seen yet for this pair, so there is no gap to speak of
        trades = sorted(await self.rest.trades(pair), key=lambda t: t.seq)
        newer = [t for t in trades if t.seq > st.last_seq]
        if trades and trades[0].seq > st.last_seq + 1:
            m.GAPS.labels("unfillable").inc()
            log.error(
                "%s: REST history starts at seq %s but last seen was %s; some trades are lost",
                pair,
                trades[0].seq,
                st.last_seq,
            )
        for t in newer:
            self._emit(t)
        log.info("%s: filled %d trades from REST", pair, len(newer))

    def _emit(self, trade: Trade) -> None:
        if not self.seen.add(trade.key):
            m.DUPLICATES.labels(trade.source).inc()
            return
        self.sink.send(trade)
        m.TRADES.labels(trade.source).inc()
        m.INGEST_DELAY.observe(max(0, trade.ingest_ts_ms - trade.trade_ts_ms) / 1000)
        m.LAST_TRADE_TS.labels(trade.pair).set(trade.trade_ts_ms / 1000)
        st = self.state.get(trade_channel(trade.pair))
        st.last_seq = max(st.last_seq or 0, trade.seq)

    def _dlq(self, raw: str, reason: str) -> None:
        m.BAD_RECORDS.inc()
        log.warning("DLQ: %s", reason)
        self.sink.send_dlq(raw, reason)


def build_sink(cfg: Config) -> Sink:
    if cfg.sink == "stdout":
        from .sink import StdoutSink

        return StdoutSink()
    from .sink import KafkaAvroSink

    return KafkaAvroSink(cfg.kafka_bootstrap, cfg.registry_url, cfg.topic, cfg.dlq_topic)


async def amain(cfg: Config) -> None:
    if cfg.metrics_port:
        from prometheus_client import start_http_server

        start_http_server(cfg.metrics_port)
    rest = IndodaxRest(cfg.rest_url, per_minute=cfg.rest_per_minute)
    sink = build_sink(cfg)
    collector = Collector(cfg, sink, rest, StateStore(cfg.state_path))
    task = asyncio.current_task()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, task.cancel)
        except NotImplementedError:  # Windows: Ctrl+C still raises KeyboardInterrupt
            pass
    try:
        await collector.run()
    except asyncio.CancelledError:
        log.info("stopped")
    finally:
        sink.close()
        await rest.close()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    try:
        asyncio.run(amain(Config.from_env()))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
