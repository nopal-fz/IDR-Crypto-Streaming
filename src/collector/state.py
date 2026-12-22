"""Collector state that must survive restarts, plus an in-memory duplicate filter.

Per channel we keep the last committed WebSocket ``offset`` and ``epoch`` (for recovery) and
the highest trade sequence seen (to filter REST gap-fill results). The file is only written
after the Kafka producer confirmed delivery, so a crash replays a little instead of losing data.
"""

from __future__ import annotations

import json
import os
import tempfile
from collections import deque
from dataclasses import asdict, dataclass
from pathlib import Path


@dataclass
class ChannelState:
    offset: int | None = None
    epoch: str | None = None
    last_seq: int | None = None


class StateStore:
    def __init__(self, path: str | Path | None):
        self.path = Path(path) if path else None
        self.channels: dict[str, ChannelState] = {}
        if self.path and self.path.exists():
            raw = json.loads(self.path.read_text())
            self.channels = {ch: ChannelState(**v) for ch, v in raw.items()}

    def get(self, channel: str) -> ChannelState:
        return self.channels.setdefault(channel, ChannelState())

    def save(self) -> None:
        if not self.path:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        data = {ch: asdict(st) for ch, st in sorted(self.channels.items())}
        fd, tmp = tempfile.mkstemp(dir=self.path.parent, prefix=".state-")
        with os.fdopen(fd, "w") as f:
            json.dump(data, f, indent=1)
        os.replace(tmp, self.path)  # atomic on POSIX and Windows


class SeenSet:
    """Bounded set of recently seen keys; oldest keys are forgotten first."""

    def __init__(self, maxlen: int = 200_000):
        self.maxlen = maxlen
        self._order: deque = deque()
        self._keys: set = set()

    def add(self, key) -> bool:
        """Add ``key``; return False if it was already present."""
        if key in self._keys:
            return False
        self._keys.add(key)
        self._order.append(key)
        if len(self._order) > self.maxlen:
            self._keys.discard(self._order.popleft())
        return True

    def __len__(self) -> int:
        return len(self._keys)
