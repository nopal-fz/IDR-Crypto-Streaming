"""Check the collector's assumptions against the live Indodax API.

    uv run python scripts/verify_live.py            # about 3 minutes

The unit tests run on frames copied from the official docs. This script checks what the docs
cannot tell us, and writes the evidence to data/live_check/:

1. auth and subscribe work with the published static token
2. timestamps are seconds (the docs say milliseconds)
3. REST ``tid`` equals WebSocket ``sequence`` for the same trade (REST gap-fill depends on it)
4. reconnecting with ``recover`` replays the missed publications
5. 1-minute candles built from WebSocket trades match Indodax's own OHLC endpoint
"""

from __future__ import annotations

import asyncio
import json
import sys
import time
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

import websockets

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from collector.config import PUBLIC_WS_TOKEN  # noqa: E402
from collector.models import from_ws_row  # noqa: E402
from collector.protocol import (  # noqa: E402
    Publication,
    Reply,
    ServerPing,
    auth_cmd,
    parse,
    split_frame,
    subscribe_cmd,
    trade_channel,
)
from collector.rest import IndodaxRest  # noqa: E402

OUT = Path("data/live_check")
WS_URL = "wss://ws3.indodax.com/ws/"
LISTEN_S = 120
GAP_S = 8


async def listen(pairs, seconds, raw_log, recover=None):
    """Subscribe to ``pairs`` and collect publications for ``seconds``."""
    pubs, replies = [], {}
    async with websockets.connect(WS_URL, ping_interval=None, open_timeout=15) as ws:
        await ws.send(json.dumps(auth_cmd(PUBLIC_WS_TOKEN, 1)))
        ids = {}
        for i, pair in enumerate(pairs, start=2):
            ch = trade_channel(pair)
            ids[i] = ch
            offset = (recover or {}).get(ch)
            await ws.send(json.dumps(subscribe_cmd(ch, i, recover_offset=offset)))
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            try:
                text = await asyncio.wait_for(
                    ws.recv(), timeout=max(0.1, deadline - time.monotonic())
                )
            except TimeoutError:
                break
            raw_log.write(text.rstrip("\n") + "\n")
            for obj in split_frame(text):
                f = parse(obj)
                if isinstance(f, ServerPing):
                    await ws.send("{}")
                elif isinstance(f, Reply) and f.id in ids:
                    replies[ids[f.id]] = {"result": f.result, "error": f.error}
                elif isinstance(f, Publication):
                    pubs.append(f)
    return pubs, replies


def candles(trades):
    out = defaultdict(lambda: None)
    for t in sorted(trades, key=lambda t: (t.trade_ts_ms, t.seq)):
        minute = t.trade_ts_ms // 60000 * 60
        p, v, vi = Decimal(t.price), Decimal(t.volume_base), Decimal(t.volume_idr)
        c = out[minute]
        if c is None:
            out[minute] = {"o": p, "h": p, "l": p, "c": p, "v": v, "v_idr": vi}
        else:
            c["h"], c["l"], c["c"] = max(c["h"], p), min(c["l"], p), p
            c["v"], c["v_idr"] = c["v"] + v, c["v_idr"] + vi
    return dict(out)


async def main():
    OUT.mkdir(parents=True, exist_ok=True)
    report = {"checked_at": time.strftime("%Y-%m-%dT%H:%M:%S%z")}
    rest = IndodaxRest(per_minute=60)
    try:
        pairs = await rest.top_pairs(5)
        report["pairs"] = pairs
        print("pairs:", pairs)

        with open(OUT / "ws_frames.jsonl", "w") as raw:
            print(f"listening {LISTEN_S}s ...")
            pubs, replies = await listen(pairs, LISTEN_S, raw)
            report["subscribe_replies"] = replies
            last_offset = {}
            for p in pubs:
                last_offset[p.channel] = max(last_offset.get(p.channel, 0), p.offset or 0)
            print(f"disconnecting for {GAP_S}s, then recovering ...")
            await asyncio.sleep(GAP_S)
            rec_pubs, rec_replies = await listen(pairs, 15, raw, recover=last_offset)

        rows = [r for p in pubs for r in p.rows]
        trades = [from_ws_row(r, offset=None) for r in rows]
        report["ws_trades"] = len(trades)
        report["ts_raw_examples"] = [r[1] for r in rows[:3]]
        report["ts_looks_like_seconds"] = all(int(r[1]) < 10_000_000_000 for r in rows)

        report["recover"] = {
            ch: {
                "requested_offset": last_offset.get(ch),
                "recovered_flag": rep["result"].get("recovered"),
                "epoch_same": rep["result"].get("epoch")
                == replies.get(ch, {}).get("result", {}).get("epoch"),
                "replayed_publications": len(rep["result"].get("publications") or []),
                "error": rep["error"],
            }
            for ch, rep in rec_replies.items()
        }

        # 3. REST tid vs WebSocket sequence, matched on the same pair
        tid_check = {}
        for pair in pairs:
            ws = {t.seq: t for t in trades if t.pair == pair}
            if not ws:
                continue
            rest_trades = {t.seq: t for t in await rest.trades(pair)}
            common = set(ws) & set(rest_trades)
            same = sum(
                1
                for s in common
                if Decimal(ws[s].price) == Decimal(rest_trades[s].price)
                and Decimal(ws[s].volume_base) == Decimal(rest_trades[s].volume_base)
                and ws[s].side == rest_trades[s].side
            )
            tid_check[pair] = {
                "ws": len(ws),
                "rest": len(rest_trades),
                "common": len(common),
                "fields_equal": same,
            }
        report["rest_tid_vs_ws_seq"] = tid_check

        # 5. our 1m candles vs official OHLC (only minutes fully inside the listening window)
        recon = {}
        for pair in pairs:
            own = candles([t for t in trades if t.pair == pair])
            if len(own) < 3:
                continue
            minutes = sorted(own)[1:-1]  # first and last minute are partial
            official = await rest.ohlc(pair, "1", minutes[0], minutes[-1] + 60)
            off = {int(c["Time"]): c for c in official}
            rows_out = []
            for mnt in minutes:
                o = off.get(mnt)
                c = own[mnt]
                rows_out.append(
                    {
                        "minute": mnt,
                        "ours": {k: str(v) for k, v in c.items()},
                        "official": o,
                        "close_equal": o is not None and Decimal(str(o["Close"])) == c["c"],
                        # the docs do not say whether Volume is in coin or IDR, so check both
                        "volume_matches": None
                        if o is None
                        else (
                            "base"
                            if Decimal(str(o["Volume"])) == c["v"]
                            else "idr"
                            if Decimal(str(o["Volume"])) == c["v_idr"]
                            else False
                        ),
                    }
                )
            recon[pair] = rows_out
        report["ohlc_reconciliation"] = recon
    finally:
        await rest.close()

    (OUT / "report.json").write_text(json.dumps(report, indent=2, default=str))
    print(
        json.dumps(
            {
                k: report[k]
                for k in ("ws_trades", "ts_looks_like_seconds", "rest_tid_vs_ws_seq", "recover")
            },
            indent=2,
            default=str,
        )
    )
    print(f"\nfull report: {OUT / 'report.json'}")


if __name__ == "__main__":
    asyncio.run(main())
