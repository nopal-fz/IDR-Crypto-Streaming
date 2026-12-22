"""Indodax market-data WebSocket protocol (a Centrifugo JSON protocol).

Client sends JSON commands with an ``id``; the server answers with the same ``id`` and pushes
channel publications without one. Each channel has its own ``offset`` that grows by one per
publication, and an ``epoch``. Resubscribing with ``recover: true`` and the last offset makes
the server replay what was missed, as long as the epoch has not changed.

Server frames can hold several JSON objects separated by newlines, and an empty object ``{}``
is a ping that must be answered with ``{}``.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field

METHOD_SUBSCRIBE = 1
METHOD_UNSUBSCRIBE = 2
METHOD_PING = 7

TRADE_CHANNEL_PREFIX = "market:trade-activity-"


def trade_channel(pair: str) -> str:
    return f"{TRADE_CHANNEL_PREFIX}{pair}"


def pair_of(channel: str) -> str | None:
    if channel.startswith(TRADE_CHANNEL_PREFIX):
        return channel[len(TRADE_CHANNEL_PREFIX) :]
    return None


def auth_cmd(token: str, cmd_id: int) -> dict:
    return {"params": {"token": token}, "id": cmd_id}


def subscribe_cmd(channel: str, cmd_id: int, recover_offset: int | None = None) -> dict:
    params: dict = {"channel": channel}
    if recover_offset is not None:
        params["recover"] = True
        params["offset"] = recover_offset
    return {"method": METHOD_SUBSCRIBE, "params": params, "id": cmd_id}


def ping_cmd(cmd_id: int) -> dict:
    return {"method": METHOD_PING, "id": cmd_id}


@dataclass
class Publication:
    channel: str
    rows: list
    offset: int | None


@dataclass
class Reply:
    id: int
    result: dict = field(default_factory=dict)
    error: dict | None = None

    @property
    def publications(self) -> list[Publication]:
        """Publications replayed in a recover reply (empty for other replies)."""
        out = []
        for pub in self.result.get("publications") or []:
            out.append(
                Publication(channel="", rows=pub.get("data") or [], offset=pub.get("offset"))
            )
        return out


@dataclass
class ServerPing:
    pass


@dataclass
class Unknown:
    raw: object


Frame = Publication | Reply | ServerPing | Unknown


def split_frame(text: str) -> list[object]:
    """Decode a WebSocket text frame into JSON objects (one per non-empty line)."""
    objs = []
    for line in text.splitlines():
        line = line.strip()
        if line:
            objs.append(json.loads(line))
    return objs


def parse(obj: object) -> Frame:
    if not isinstance(obj, dict):
        return Unknown(obj)
    if not obj:
        return ServerPing()
    if "id" in obj:
        return Reply(id=obj["id"], result=obj.get("result") or {}, error=obj.get("error"))
    result = obj.get("result")
    if isinstance(result, dict) and "channel" in result:
        data = result.get("data") or {}
        rows = data.get("data")
        if isinstance(rows, list):
            return Publication(channel=result["channel"], rows=rows, offset=data.get("offset"))
    return Unknown(obj)
