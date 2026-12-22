import json
from pathlib import Path

import fastavro
import pytest

from collector.models import BadRecord, from_rest_row, from_ws_row
from collector.sink import SCHEMA_PATH


def test_ws_row_from_docs(docs):
    row = docs["trade_publication"]["result"]["data"]["data"][0]
    t = from_ws_row(row, offset=243556, ingest_ts_ms=1635274053000)
    assert t.pair == "btcidr" and t.seq == 21999427 and t.side == "buy"
    assert t.price == "881991000"
    assert t.volume_idr == "29740" and t.volume_base == "0.00003372"
    assert t.trade_ts_ms == 1635274052000  # docs say ms, the data is seconds
    assert t.ws_offset == 243556 and t.source == "ws"


def test_ms_timestamps_are_kept():
    t = from_ws_row(["btcidr", 1635274052123, 1, "sell", "100", "1", "0.01"], offset=None)
    assert t.trade_ts_ms == 1635274052123


def test_numbers_are_normalised_to_exact_strings():
    t = from_ws_row(["X", 1, 7, "SELL", "1.50E+3", "1500.000", 2.0], offset=None)
    assert (t.pair, t.side, t.price, t.volume_idr, t.volume_base) == (
        "x",
        "sell",
        "1500",
        "1500",
        "2",
    )


@pytest.mark.parametrize(
    "row",
    [
        ["btcidr", 1, 1, "buy", 100, "1"],  # too short
        ["btcidr", 1, 1, "hold", 100, "1", "1"],  # bad side
        ["btcidr", 1, 1, "buy", 0, "1", "1"],  # zero price
        ["btcidr", 1, 1, "buy", "NaN", "1", "1"],
        ["btcidr", 1, 1, "buy", 100, "-1", "1"],  # negative volume
        ["btcidr", 1, "abc", "buy", 100, "1", "1"],  # bad sequence
        ["", 1, 1, "buy", 100, "1", "1"],  # no pair
        "not a list",
    ],
)
def test_bad_ws_rows_are_rejected(row):
    with pytest.raises(BadRecord):
        from_ws_row(row, offset=None)


def test_rest_row_from_docs(docs):
    t = from_rest_row("tenidr", docs["rest_trades"][0], ingest_ts_ms=0)
    assert t.seq == 1623490 and t.side == "sell" and t.source == "rest"
    # 511 * 123.19523759 = 62952.766... -> floored like the WebSocket feed
    assert t.volume_idr == "62952" and t.volume_base == "123.19523759"
    assert t.trade_ts_ms == 1571207255000


def test_rest_row_missing_field():
    with pytest.raises(BadRecord):
        from_rest_row("btcidr", {"date": "1", "price": "1"})


def test_trade_matches_avro_schema(docs):
    schema = fastavro.parse_schema(json.loads(Path(SCHEMA_PATH).read_text()))
    row = docs["trade_publication"]["result"]["data"]["data"][0]
    for t in (from_ws_row(row, offset=1), from_rest_row("x", docs["rest_trades"][1])):
        assert fastavro.validate(t.to_dict(), schema)
