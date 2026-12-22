"""End-to-end tests against a fake Indodax WebSocket server running on localhost.

Each scenario scripts what the server does per connection, including dropping the
connection, replaying from an offset, changing the epoch and sending garbage.
"""

import asyncio
import json

import httpx
import pytest
import websockets

from collector.app import Collector
from collector.config import Config
from collector.rest import IndodaxRest
from collector.sink import MemorySink
from collector.state import StateStore

CH = "market:trade-activity-btcidr"


def row(offset: int, seq: int | None = None) -> list:
    seq = seq if seq is not None else 1000 + offset
    return ["btcidr", 1_700_000_000 + offset, seq, "buy", 1_500_000_000, "15000", "0.00001"]


def pub(offset: int, rows=None) -> str:
    rows = rows if rows is not None else [row(offset)]
    return json.dumps({"result": {"channel": CH, "data": {"data": rows, "offset": offset}}})


class FakeIndodax:
    """Speaks just enough of the protocol; ``script(session_no, cmd, ws)`` drives subscribes."""

    def __init__(self, script):
        self.script = script
        self.commands: list[list[dict]] = []
        self.pongs = 0

    async def handler(self, ws):
        session = len(self.commands)
        self.commands.append([])
        try:
            async for msg in ws:
                cmd = json.loads(msg)
                self.commands[session].append(cmd)
                if cmd == {}:
                    self.pongs += 1
                elif "token" in (cmd.get("params") or {}):
                    await ws.send(json.dumps({"id": cmd["id"], "result": {"client": "c"}}))
                elif cmd.get("method") == 1:
                    await self.script(session, cmd, ws)
                elif cmd.get("method") == 7:
                    await ws.send(json.dumps({"id": cmd["id"]}))
        except websockets.ConnectionClosed:
            pass


async def run_scenario(script, tmp_path, rest_handler=None, until=None, timeout=8.0):
    fake = FakeIndodax(script)
    async with websockets.serve(fake.handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        cfg = Config(
            ws_url=f"ws://127.0.0.1:{port}",
            pairs=["btcidr"],
            sink="memory",
            state_path=str(tmp_path / "state.json"),
            commit_interval_s=0,
            initial_backoff_s=0.05,
            metrics_port=0,
        )
        transport = httpx.MockTransport(rest_handler or (lambda r: httpx.Response(404)))
        rest = IndodaxRest("https://indodax.test", per_minute=6000, transport=transport)
        sink = MemorySink()
        collector = Collector(cfg, sink, rest, StateStore(cfg.state_path))
        task = asyncio.create_task(collector.run())
        try:
            async with asyncio.timeout(timeout):
                while not until(sink, fake):
                    await asyncio.sleep(0.02)
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            await rest.close()
    return sink, fake, collector


def seqs(sink):
    return [t.seq for t in sink.trades]


async def test_reconnect_recovers_from_committed_offset(tmp_path):
    async def script(session, cmd, ws):
        if session == 0:
            await ws.send(json.dumps({"id": cmd["id"], "result": {"epoch": "E1", "offset": 100}}))
            for off in range(101, 106):
                await ws.send(pub(off))
            await asyncio.sleep(0.1)
            await ws.close(1011, "rebalance")
        else:
            start = cmd["params"]["offset"]  # replay includes the last offset we already have
            pubs = [{"data": [row(o)], "offset": o} for o in range(start, 109)]
            await ws.send(
                json.dumps(
                    {
                        "id": cmd["id"],
                        "result": {
                            "epoch": "E1",
                            "recovered": True,
                            "publications": pubs,
                            "offset": 108,
                        },
                    }
                )
            )
            for off in (109, 110):
                await ws.send(pub(off))

    sink, fake, collector = await run_scenario(
        script, tmp_path, until=lambda s, f: len(s.trades) >= 10
    )
    assert seqs(sink) == [1000 + o for o in range(101, 111)]  # every trade once, in order
    assert fake.commands[1][1]["params"] == {"channel": CH, "recover": True, "offset": 105}
    assert {t.source for t in sink.trades[5:8]} == {"ws_recover"}
    saved = json.loads((tmp_path / "state.json").read_text())[CH]
    assert saved == {"offset": 110, "epoch": "E1", "last_seq": 1110}


async def test_epoch_change_falls_back_to_rest(tmp_path):
    async def script(session, cmd, ws):
        if session == 0:
            await ws.send(json.dumps({"id": cmd["id"], "result": {"epoch": "E1", "offset": 10}}))
            await ws.send(pub(11))  # seq 1011
            await asyncio.sleep(0.1)
            await ws.close(1011)
        else:
            await ws.send(
                json.dumps(
                    {"id": cmd["id"], "result": {"epoch": "E2", "recovered": False, "offset": 900}}
                )
            )
            await ws.send(pub(901, [row(901, seq=1015)]))

    rest_rows = [  # newest first, like the real endpoint
        {
            "date": "1700000014",
            "price": "1500000000",
            "amount": "0.1",
            "tid": "1014",
            "type": "sell",
        },
        {
            "date": "1700000013",
            "price": "1500000000",
            "amount": "0.1",
            "tid": "1013",
            "type": "buy",
        },
        {
            "date": "1700000012",
            "price": "1500000000",
            "amount": "0.1",
            "tid": "1012",
            "type": "buy",
        },
        {
            "date": "1700000011",
            "price": "1500000000",
            "amount": "0.1",
            "tid": "1011",
            "type": "buy",
        },
    ]

    def rest_handler(request):
        assert request.url.path == "/api/trades/btcidr"
        return httpx.Response(200, json=rest_rows)

    sink, _, _ = await run_scenario(
        script, tmp_path, rest_handler, until=lambda s, f: 1015 in seqs(s)
    )
    assert seqs(sink) == [1011, 1012, 1013, 1014, 1015]
    assert [t.source for t in sink.trades] == ["ws", "rest", "rest", "rest", "ws"]


async def test_offset_jump_triggers_rest_fill_and_flags_unfillable(tmp_path):
    async def script(session, cmd, ws):
        await ws.send(json.dumps({"id": cmd["id"], "result": {"epoch": "E1", "offset": 0}}))
        await ws.send(pub(1, [row(1, seq=1)]))
        await ws.send(pub(50, [row(50, seq=80)]))  # offsets 2..49 never arrived

    def rest_handler(request):  # REST only reaches back to seq 60: 2..59 are gone for good
        return httpx.Response(
            200,
            json=[
                {"date": "1700000060", "price": "1", "amount": "1", "tid": "60", "type": "buy"},
            ],
        )

    from collector import metrics

    before = metrics.GAPS.labels("unfillable")._value.get()
    sink, _, _ = await run_scenario(
        script, tmp_path, rest_handler, until=lambda s, f: 80 in seqs(s)
    )
    assert seqs(sink) == [1, 60, 80]
    assert metrics.GAPS.labels("unfillable")._value.get() == before + 1


async def test_bad_rows_go_to_dlq_and_stream_continues(tmp_path):
    async def script(session, cmd, ws):
        await ws.send(json.dumps({"id": cmd["id"], "result": {"epoch": "E1", "offset": 0}}))
        await ws.send(pub(1, [row(1), ["btcidr", 1, 2, "hold", 1, "1", "1"]]))
        await ws.send("{not json")
        await ws.send("{}")  # server ping: must be answered with {}
        await ws.send(pub(2) + "\n" + pub(3))  # two objects in one frame

    sink, fake, _ = await run_scenario(
        script, tmp_path, until=lambda s, f: len(s.trades) >= 3 and f.pongs >= 1
    )
    assert seqs(sink) == [1001, 1002, 1003]
    reasons = [r for _, r in sink.dlq]
    assert any("unknown side" in r for r in reasons)
    assert any(r.startswith("invalid_json") for r in reasons)


async def test_failed_subscribe_drops_only_that_pair(tmp_path):
    calls = []

    async def script(session, cmd, ws):
        calls.append(cmd["params"]["channel"])
        if cmd["params"]["channel"].endswith("deadidr"):
            await ws.send(
                json.dumps({"id": cmd["id"], "error": {"code": 102, "message": "unknown channel"}})
            )
        else:
            await ws.send(json.dumps({"id": cmd["id"], "result": {"epoch": "E1", "offset": 0}}))
            await ws.send(pub(1))

    fake = FakeIndodax(script)
    async with websockets.serve(fake.handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        cfg = Config(
            ws_url=f"ws://127.0.0.1:{port}",
            pairs=["deadidr", "btcidr"],
            state_path=str(tmp_path / "s.json"),
            commit_interval_s=0,
            metrics_port=0,
        )
        rest = IndodaxRest(
            "https://x.test", transport=httpx.MockTransport(lambda r: httpx.Response(404))
        )
        sink = MemorySink()
        collector = Collector(cfg, sink, rest, StateStore(cfg.state_path))
        task = asyncio.create_task(collector.run())
        async with asyncio.timeout(5):
            while not sink.trades:
                await asyncio.sleep(0.02)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await rest.close()
    assert collector.channels == [CH]
