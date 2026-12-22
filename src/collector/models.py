"""Trade records and normalization from the two Indodax sources (WebSocket and REST).

The two sources disagree on shape and units, so everything is converted here:

* WebSocket ``market:trade-activity-<pair>`` rows are positional arrays:
  ``[pair, epoch, sequence, side, price, idr_volume, base_volume]``.
* REST ``/api/trades/<pair>`` rows are objects: ``{date, price, amount, tid, type}``
  and carry no IDR volume.

The official docs say timestamps are in milliseconds, but every example is in seconds,
so the unit is detected from the magnitude instead of trusted.
Prices and volumes are kept as exact decimal strings; Flink casts them to DECIMAL.
"""

from __future__ import annotations

import time
from dataclasses import asdict, dataclass
from decimal import ROUND_FLOOR, Decimal, InvalidOperation

SIDES = {"buy", "sell"}
# Anything above this is already milliseconds (year 2286 in seconds).
_MS_THRESHOLD = 10_000_000_000


class BadRecord(ValueError):
    """A row that cannot be turned into a valid trade."""


@dataclass(frozen=True, slots=True)
class Trade:
    pair: str
    seq: int
    side: str
    price: str
    volume_idr: str
    volume_base: str
    trade_ts_ms: int
    ingest_ts_ms: int
    source: str  # "ws" | "ws_recover" | "rest"
    ws_offset: int | None = None

    @property
    def key(self) -> tuple[str, int]:
        return (self.pair, self.seq)

    def to_dict(self) -> dict:
        return asdict(self)


def now_ms() -> int:
    return time.time_ns() // 1_000_000


def _decimal(value: object, field: str, *, positive: bool) -> Decimal:
    try:
        d = Decimal(str(value).strip())
    except (InvalidOperation, ValueError) as exc:
        raise BadRecord(f"{field} is not a number: {value!r}") from exc
    if not d.is_finite():
        raise BadRecord(f"{field} is not finite: {value!r}")
    if positive and d <= 0:
        raise BadRecord(f"{field} must be > 0: {value!r}")
    if d < 0:
        raise BadRecord(f"{field} must be >= 0: {value!r}")
    return d


def _plain(d: Decimal) -> str:
    """Decimal as a plain string without exponent or trailing zeros."""
    s = format(d.normalize(), "f")
    return s if s != "-0" else "0"


def _ts_ms(value: object) -> int:
    try:
        ts = int(Decimal(str(value)))
    except (InvalidOperation, ValueError) as exc:
        raise BadRecord(f"timestamp is not a number: {value!r}") from exc
    if ts <= 0:
        raise BadRecord(f"timestamp must be > 0: {value!r}")
    return ts if ts >= _MS_THRESHOLD else ts * 1000


def _seq(value: object) -> int:
    try:
        seq = int(str(value))
    except ValueError as exc:
        raise BadRecord(f"sequence is not an integer: {value!r}") from exc
    if seq <= 0:
        raise BadRecord(f"sequence must be > 0: {value!r}")
    return seq


def _side(value: object) -> str:
    side = str(value).strip().lower()
    if side not in SIDES:
        raise BadRecord(f"unknown side: {value!r}")
    return side


def from_ws_row(
    row: list, *, offset: int | None, source: str = "ws", ingest_ts_ms: int | None = None
) -> Trade:
    if not isinstance(row, list) or len(row) != 7:
        raise BadRecord(f"expected 7 fields, got {row!r}")
    pair, ts, seq, side, price, vol_idr, vol_base = row
    if not isinstance(pair, str) or not pair:
        raise BadRecord(f"bad pair: {pair!r}")
    return Trade(
        pair=pair.lower(),
        seq=_seq(seq),
        side=_side(side),
        price=_plain(_decimal(price, "price", positive=True)),
        volume_idr=_plain(_decimal(vol_idr, "volume_idr", positive=False)),
        volume_base=_plain(_decimal(vol_base, "volume_base", positive=False)),
        trade_ts_ms=_ts_ms(ts),
        ingest_ts_ms=ingest_ts_ms if ingest_ts_ms is not None else now_ms(),
        source=source,
        ws_offset=offset,
    )


def from_rest_row(pair: str, row: dict, *, ingest_ts_ms: int | None = None) -> Trade:
    if not isinstance(row, dict):
        raise BadRecord(f"expected object, got {row!r}")
    try:
        price = _decimal(row["price"], "price", positive=True)
        amount = _decimal(row["amount"], "amount", positive=False)
        seq, side, ts = row["tid"], row["type"], row["date"]
    except KeyError as exc:
        raise BadRecord(f"missing field {exc} in {row!r}") from exc
    # The WebSocket feed reports IDR volume rounded down to whole rupiah.
    vol_idr = (price * amount).to_integral_value(rounding=ROUND_FLOOR)
    return Trade(
        pair=pair.lower(),
        seq=_seq(seq),
        side=_side(side),
        price=_plain(price),
        volume_idr=_plain(vol_idr),
        volume_base=_plain(amount),
        trade_ts_ms=_ts_ms(ts),
        ingest_ts_ms=ingest_ts_ms if ingest_ts_ms is not None else now_ms(),
        source="rest",
        ws_offset=None,
    )
