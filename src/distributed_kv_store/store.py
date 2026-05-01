from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from threading import RLock
from typing import Any

from .wal import WALRecord, WriteAheadLog


@dataclass(frozen=True, slots=True)
class Entry:
    key: str
    value: Any | None
    version: int
    deleted: bool
    had_live_entry_before: bool = False
    request_id: str | None = None
    ring_version: int = 0
    sequence: int = 0
    origin_node_id: str | None = None


@dataclass(frozen=True, slots=True)
class MutationResult:
    entry: Entry
    had_live_entry_before: bool


@dataclass(frozen=True, slots=True)
class RequestOutcome:
    operation: str
    key: str
    value: Any | None
    result: MutationResult
    ring_version: int = 0
    sequence: int = 0
    origin_node_id: str | None = None


class KeyNotFoundError(LookupError):
    pass


class PreconditionFailedError(ValueError):
    pass


class RequestConflictError(ValueError):
    pass


class KVStore:
    def __init__(self, wal: WriteAheadLog) -> None:
        self._wal = wal
        self._lock = RLock()
        self._entries: dict[str, Entry] = {}
        self._request_outcomes: dict[str, RequestOutcome] = {}
        self._last_sequence = 0
        self._replay_wal()

    @classmethod
    def open(cls, data_dir: str | Path) -> KVStore:
        wal_path = Path(data_dir) / "wal.log"
        return cls(WriteAheadLog(wal_path))

    @property
    def wal_path(self) -> Path:
        return self._wal.path

    def close(self) -> None:
        self._wal.close()

    @property
    def last_sequence(self) -> int:
        with self._lock:
            return self._last_sequence

    def get(self, key: str) -> Entry:
        with self._lock:
            entry = self._entries.get(key)
            if entry is None or entry.deleted:
                raise KeyNotFoundError(key)
            return entry

    def put(
        self,
        key: str,
        value: Any | None,
        *,
        request_id: str | None = None,
        if_match: int | str | None = None,
        ring_version: int = 0,
        sequence: int | None = None,
        origin_node_id: str | None = None,
    ) -> MutationResult:
        with self._lock:
            duplicate = self._duplicate_outcome(request_id, "put", key, value)
            if duplicate is not None:
                return duplicate.result

            existing = self._entries.get(key)
            live_entry = self._live_entry(existing)
            self._validate_if_match(live_entry, if_match)

            version = 1 if existing is None else existing.version + 1
            sequence = self._allocate_sequence(sequence)
            record = WALRecord(
                op="put",
                key=key,
                value=value,
                version=version,
                request_id=request_id,
                had_live_entry_before=live_entry is not None,
                ring_version=ring_version,
                sequence=sequence,
                origin_node_id=origin_node_id,
            )
            result = self._apply_record(record, write_wal=True)
            return result

    def delete(
        self,
        key: str,
        *,
        request_id: str | None = None,
        if_match: int | str | None = None,
        ring_version: int = 0,
        sequence: int | None = None,
        origin_node_id: str | None = None,
    ) -> MutationResult:
        with self._lock:
            duplicate = self._duplicate_outcome(request_id, "delete", key, None)
            if duplicate is not None:
                return duplicate.result

            existing = self._entries.get(key)
            live_entry = self._live_entry(existing)
            self._validate_if_match(live_entry, if_match)

            version = 1 if existing is None else existing.version + 1
            sequence = self._allocate_sequence(sequence)
            record = WALRecord(
                op="delete",
                key=key,
                value=None,
                version=version,
                request_id=request_id,
                had_live_entry_before=live_entry is not None,
                ring_version=ring_version,
                sequence=sequence,
                origin_node_id=origin_node_id,
            )
            result = self._apply_record(record, write_wal=True)
            return result

    def apply_record(self, record: WALRecord) -> MutationResult:
        with self._lock:
            return self._apply_record(record, write_wal=True)

    def iter_entries(self, include_deleted: bool = False) -> tuple[Entry, ...]:
        with self._lock:
            entries = tuple(self._entries.values())
            if include_deleted:
                return entries
            return tuple(entry for entry in entries if not entry.deleted)

    def stats(self) -> dict[str, int]:
        with self._lock:
            live_items = sum(1 for entry in self._entries.values() if not entry.deleted)
            return {
                "keys": len(self._entries),
                "live_keys": live_items,
                "request_ids": len(self._request_outcomes),
                "last_sequence": self._last_sequence,
            }

    def _replay_wal(self) -> None:
        with self._lock:
            for record in self._wal.replay():
                self._apply_record(record, write_wal=False)

    def _apply_record(self, record: WALRecord, *, write_wal: bool) -> MutationResult:
        existing_outcome = self._request_outcomes.get(record.request_id) if record.request_id else None
        if existing_outcome is not None:
            if (
                existing_outcome.operation != record.op
                or existing_outcome.key != record.key
                or existing_outcome.value != record.value
                or existing_outcome.result.entry.version != record.version
                or existing_outcome.result.had_live_entry_before != record.had_live_entry_before
                or existing_outcome.ring_version != record.ring_version
                or existing_outcome.sequence != record.sequence
                or existing_outcome.origin_node_id != record.origin_node_id
            ):
                raise RequestConflictError(f"conflicting replay for request id {record.request_id!r}")
            return existing_outcome.result

        current_entry = self._entries.get(record.key)
        if current_entry is not None and current_entry.sequence > record.sequence:
            return MutationResult(entry=current_entry, had_live_entry_before=not current_entry.deleted)

        if record.op == "put":
            entry = Entry(
                key=record.key,
                value=record.value,
                version=record.version,
                deleted=False,
                had_live_entry_before=record.had_live_entry_before,
                request_id=record.request_id,
                ring_version=record.ring_version,
                sequence=record.sequence,
                origin_node_id=record.origin_node_id,
            )
        elif record.op == "delete":
            entry = Entry(
                key=record.key,
                value=None,
                version=record.version,
                deleted=True,
                had_live_entry_before=record.had_live_entry_before,
                request_id=record.request_id,
                ring_version=record.ring_version,
                sequence=record.sequence,
                origin_node_id=record.origin_node_id,
            )
        else:
            raise ValueError(f"unknown WAL operation {record.op!r}")

        if write_wal:
            self._wal.append(record)

        self._entries[record.key] = entry
        self._last_sequence = max(self._last_sequence, record.sequence)
        result = MutationResult(entry=entry, had_live_entry_before=current_entry is not None and not current_entry.deleted)
        if record.request_id is not None:
            self._request_outcomes[record.request_id] = RequestOutcome(
                operation=record.op,
                key=record.key,
                value=record.value,
                result=result,
                ring_version=record.ring_version,
                sequence=record.sequence,
                origin_node_id=record.origin_node_id,
            )

        return result

    def _duplicate_outcome(
        self,
        request_id: str | None,
        operation: str,
        key: str,
        value: Any | None,
    ) -> RequestOutcome | None:
        if request_id is None:
            return None

        outcome = self._request_outcomes.get(request_id)
        if outcome is None:
            return None

        if outcome.operation != operation or outcome.key != key or outcome.value != value:
            raise RequestConflictError(f"request id {request_id!r} was already used for a different mutation")

        return outcome

    def _remember_request_outcome(
        self,
        request_id: str | None,
        operation: str,
        key: str,
        value: Any | None,
        result: MutationResult,
        *,
        ring_version: int = 0,
        sequence: int = 0,
        origin_node_id: str | None = None,
    ) -> None:
        if request_id is None:
            return

        self._request_outcomes[request_id] = RequestOutcome(
            operation=operation,
            key=key,
            value=value,
            result=result,
            ring_version=ring_version,
            sequence=sequence,
            origin_node_id=origin_node_id,
        )

    def _allocate_sequence(self, requested_sequence: int | None) -> int:
        if requested_sequence is None:
            self._last_sequence += 1
            return self._last_sequence

        self._last_sequence = max(self._last_sequence, requested_sequence)
        return requested_sequence

    @staticmethod
    def _live_entry(entry: Entry | None) -> Entry | None:
        if entry is None or entry.deleted:
            return None
        return entry

    @staticmethod
    def _validate_if_match(current: Entry | None, if_match: int | str | None) -> None:
        if if_match is None:
            return

        if if_match == "*":
            if current is None:
                raise PreconditionFailedError("resource does not exist")
            return

        expected_version = int(if_match)
        if current is None or current.version != expected_version:
            raise PreconditionFailedError("version precondition failed")
