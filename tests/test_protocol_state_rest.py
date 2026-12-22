import json

import httpx
import pytest

from collector.protocol import (
    Publication,
    Reply,
    ServerPing,
    Unknown,
    parse,
    split_frame,
    subscribe_cmd,
)
from collector.rest import IndodaxRest, RateLimiter
from collector.state import SeenSet, StateStore


def test_parse_docs_frames(docs):
    assert isinstance(parse(docs["auth_reply"]), Reply)
    sub = parse(docs["subscribe_reply"])
    assert isinstance(sub, Reply) and sub.result["offset"] == 243555
    pub = parse(docs["trade_publication"])
    assert isinstance(pub, Publication)
    assert pub.channel == "market:trade-activity-btcidr" and pub.offset == 243556
    rec = parse(docs["recover_reply"])
    assert [p.offset for p in rec.publications] == [820574, 820575]
    assert isinstance(parse({}), ServerPing)
    assert isinstance(parse({"result": {"foo": 1}}), Unknown)


def test_split_frame_handles_batched_objects(docs):
    text = json.dumps(docs["trade_publication"]) + "\n{}\n\n" + json.dumps(docs["auth_reply"])
    assert len(split_frame(text)) == 3


def test_subscribe_with_recover():
    assert subscribe_cmd("c", 5) == {"method": 1, "params": {"channel": "c"}, "id": 5}
    cmd = subscribe_cmd("c", 6, recover_offset=10)
    assert cmd["params"] == {"channel": "c", "recover": True, "offset": 10}


def test_state_store_roundtrip(tmp_path):
    path = tmp_path / "s" / "state.json"
    s = StateStore(path)
    s.get("a").offset, s.get("a").epoch, s.get("a").last_seq = 5, "e1", 99
    s.save()
    again = StateStore(path)
    assert again.get("a").offset == 5 and again.get("a").last_seq == 99
    assert not list(path.parent.glob(".state-*"))  # temp file cleaned up


def test_seen_set_forgets_oldest():
    seen = SeenSet(maxlen=2)
    assert seen.add(1) and seen.add(2) and not seen.add(2)
    assert seen.add(3)  # evicts 1
    assert seen.add(1)
    assert len(seen) == 2


async def test_rate_limiter_spaces_requests():
    now = [0.0]
    limiter = RateLimiter(per_minute=60, burst=2, clock=lambda: now[0])
    await limiter.acquire()
    await limiter.acquire()
    assert limiter.tokens < 1
    now[0] += 1.0  # one second refills one token at 60/min
    await limiter.acquire()


def _mock_rest(docs, extra=None):
    routes = {
        "/api/pairs": docs["pairs"],
        "/api/ticker_all": docs["ticker_all"],
        "/api/trades/tenidr": docs["rest_trades"],
        **(extra or {}),
    }

    def handler(request: httpx.Request):
        if request.url.path in routes:
            return httpx.Response(200, json=routes[request.url.path])
        return httpx.Response(404)

    return IndodaxRest(
        "https://indodax.test", per_minute=6000, transport=httpx.MockTransport(handler)
    )


async def test_top_pairs_skips_maintenance_and_non_idr(docs):
    rest = _mock_rest(docs)
    try:
        # eth_idr is in maintenance, eth_btc is not an IDR market, new_idr is not in /api/pairs
        assert await rest.top_pairs(5) == ["catidr", "btcidr"]
    finally:
        await rest.close()


async def test_rest_retries_on_429(docs):
    calls = {"n": 0}

    def handler(request):
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(429)
        return httpx.Response(200, json=docs["rest_trades"])

    rest = IndodaxRest("https://x.test", per_minute=6000, transport=httpx.MockTransport(handler))
    rest_sleep = []

    import collector.rest as mod

    orig = mod.asyncio.sleep

    async def fast_sleep(s):
        rest_sleep.append(s)
        await orig(0)

    mod.asyncio.sleep = fast_sleep
    try:
        trades = await rest.trades("tenidr")
    finally:
        mod.asyncio.sleep = orig
        await rest.close()
    assert calls["n"] == 2 and [t.seq for t in trades] == [1623490, 1623489]


async def test_rest_does_not_retry_404(docs):
    rest = _mock_rest(docs)
    try:
        with pytest.raises(httpx.HTTPStatusError):
            await rest.get_json("/api/nope")
    finally:
        await rest.close()
