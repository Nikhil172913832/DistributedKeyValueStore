from __future__ import annotations

import json
import os
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator


@dataclass(frozen=True, slots=True)
class WALRecord:
    op: str
    key: str
    value: Any | None
    version: int
    request_id: str | None
    had_live_entry_before: bool
    ring_version: int = 0
    sequence: int = 0
    origin_node_id: str | None = None

    def to_json(self) -> str:
        return json.dumps(
            {
                "op": self.op,
                "key": self.key,
                "value": self.value,
                "version": self.version,
                "request_id": self.request_id,
                "had_live_entry_before": self.had_live_entry_before,
                "ring_version": self.ring_version,
                "sequence": self.sequence,
                "origin_node_id": self.origin_node_id,
            },
            separators=(",", ":"),
            sort_keys=True,
        )

    @classmethod
    def from_json(cls, raw: str) -> WALRecord:
        payload = json.loads(raw)
        return cls(
            op=payload["op"],
            key=payload["key"],
            value=payload.get("value"),
            version=int(payload["version"]),
            request_id=payload.get("request_id"),
            had_live_entry_before=bool(payload.get("had_live_entry_before", False)),
            ring_version=int(payload.get("ring_version", 0)),
            sequence=int(payload.get("sequence", 0)),
            origin_node_id=payload.get("origin_node_id"),
        )


class WriteAheadLog:
    def __init__(self, path: str | Path) -> None:
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._handle = self._path.open("a", encoding="utf-8")
        self._lock = threading.RLock()

    @property
    def path(self) -> Path:
        return self._path

    def append(self, record: WALRecord) -> None:
        with self._lock:
            self._handle.write(record.to_json())
            self._handle.write("\n")
            self._handle.flush()
            os.fsync(self._handle.fileno())

    def replay(self) -> Iterator[WALRecord]:
        if not self._path.exists():
            return iter(())

        def _iterator() -> Iterator[WALRecord]:
            with self._path.open("r", encoding="utf-8") as handle:
                for raw_line in handle:
                    line = raw_line.strip()
                    if not line:
                        continue
                    try:
                        yield WALRecord.from_json(line)
                    except (json.JSONDecodeError, KeyError, TypeError, ValueError):
                        break

        return _iterator()

    def close(self) -> None:
        with self._lock:
            if not self._handle.closed:
                self._handle.flush()
                self._handle.close()

    def __enter__(self) -> WriteAheadLog:
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()
