"""Indodax public REST client with a client-side rate limit.

The public API allows 180 requests per minute. The limiter defaults to 120/min so a gap-fill
burst after a long outage never gets the collector's IP throttled.
"""

from __future__ import annotations

import asyncio
import logging
import time

import httpx

from .models import BadRecord, Trade, from_rest_row

log = logging.getLogger(__name__)


class RateLimiter:
    """Async token bucket."""

    def __init__(self, per_minute: float, burst: int = 5, clock=time.monotonic):
        self.rate = per_minute / 60.0
        self.capacity = float(burst)
        self.tokens = float(burst)
        self.clock = clock
        self.updated = clock()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        async with self._lock:
            while True:
                now = self.clock()
                self.tokens = min(self.capacity, self.tokens + (now - self.updated) * self.rate)
                self.updated = now
                if self.tokens >= 1:
                    self.tokens -= 1
                    return
                await asyncio.sleep((1 - self.tokens) / self.rate)


class IndodaxRest:
    def __init__(
        self,
        base_url: str = "https://indodax.com",
        per_minute: float = 120,
        transport: httpx.AsyncBaseTransport | None = None,
        max_retries: int = 4,
    ):
        self.client = httpx.AsyncClient(
            base_url=base_url,
            timeout=15,
            transport=transport,
            headers={"User-Agent": "idr-crypto-streaming/0.1 (+github.com/nopal-fz)"},
        )
        self.limiter = RateLimiter(per_minute)
        self.max_retries = max_retries

    async def close(self) -> None:
        await self.client.aclose()

    async def get_json(self, path: str, params: dict | None = None):
        delay = 1.0
        for attempt in range(self.max_retries + 1):
            await self.limiter.acquire()
            try:
                resp = await self.client.get(path, params=params)
                if resp.status_code == 429 or resp.status_code >= 500:
                    raise httpx.HTTPStatusError(
                        f"retryable status {resp.status_code}", request=resp.request, response=resp
                    )
                resp.raise_for_status()
                return resp.json()
            except (httpx.TransportError, httpx.HTTPStatusError) as exc:
                retryable = not isinstance(exc, httpx.HTTPStatusError) or (
                    exc.response.status_code == 429 or exc.response.status_code >= 500
                )
                if not retryable or attempt == self.max_retries:
                    raise
                log.warning("GET %s failed (%s), retry in %.0fs", path, exc, delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30)

    async def pairs(self) -> list[dict]:
        return await self.get_json("/api/pairs")

    async def ticker_all(self) -> dict:
        return (await self.get_json("/api/ticker_all"))["tickers"]

    async def trades(self, pair: str) -> list[Trade]:
        rows = await self.get_json(f"/api/trades/{pair}")
        out = []
        for row in rows:
            try:
                out.append(from_rest_row(pair, row))
            except BadRecord as exc:
                log.warning("skip bad REST trade for %s: %s", pair, exc)
        return out

    async def ohlc(self, symbol: str, tf: str, start: int, end: int) -> list[dict]:
        return await self.get_json(
            "/tradingview/history_v2",
            params={"symbol": symbol.upper(), "tf": tf, "from": start, "to": end},
        )

    async def top_pairs(self, n: int) -> list[str]:
        """The ``n`` IDR pairs with the highest 24h IDR volume that are open for trading."""
        pairs = await self.pairs()
        tickers = await self.ticker_all()
        by_ticker_id = {}
        for p in pairs:
            if p.get("base_currency") != "idr":
                continue
            if p.get("is_maintenance") or p.get("is_market_suspended"):
                continue
            by_ticker_id[p["ticker_id"]] = p["id"]
        ranked = []
        for ticker_id, t in tickers.items():
            pair_id = by_ticker_id.get(ticker_id)
            if pair_id is None:
                continue
            try:
                vol = float(t.get("vol_idr") or 0)
            except ValueError:
                continue
            ranked.append((vol, pair_id))
        ranked.sort(reverse=True)
        return [pair_id for _, pair_id in ranked[:n]]
