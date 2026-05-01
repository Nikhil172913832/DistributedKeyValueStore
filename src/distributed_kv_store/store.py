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
    ) -> MutationResult:
        with self._lock:
            existing = self._entries.get(key)
            live_entry = self._live_entry(existing)
            self._validate_if_match(live_entry, if_match)

            duplicate = self._duplicate_outcome(request_id, "put", key, value)
            if duplicate is not None:
                return duplicate.result

            version = 1 if existing is None else existing.version + 1
            entry = Entry(key=key, value=value, version=version, deleted=False)
            result = MutationResult(entry=entry, had_live_entry_before=live_entry is not None)
            self._wal.append(
                WALRecord(
                    op="put",
                    key=key,
                    value=value,
                    version=version,
                    request_id=request_id,
                    had_live_entry_before=result.had_live_entry_before,
                )
            )
            self._entries[key] = entry
            self._remember_request_outcome(request_id, "put", key, value, result)
            return result

    def delete(
        self,
        key: str,
        *,
        request_id: str | None = None,
        if_match: int | str | None = None,
    ) -> MutationResult:
        with self._lock:
            existing = self._entries.get(key)
            live_entry = self._live_entry(existing)
            self._validate_if_match(live_entry, if_match)

            duplicate = self._duplicate_outcome(request_id, "delete", key, None)
            if duplicate is not None:
                return duplicate.result

            version = 1 if existing is None else existing.version + 1
            entry = Entry(key=key, value=None, version=version, deleted=True)
            result = MutationResult(entry=entry, had_live_entry_before=live_entry is not None)
            self._wal.append(
                WALRecord(
                    op="delete",
                    key=key,
                    value=None,
                    version=version,
                    request_id=request_id,
                    had_live_entry_before=result.had_live_entry_before,
                )
            )
            self._entries[key] = entry
            self._remember_request_outcome(request_id, "delete", key, None, result)
            return result

    def stats(self) -> dict[str, int]:
        with self._lock:
            live_items = sum(1 for entry in self._entries.values() if not entry.deleted)
            return {
                "keys": len(self._entries),
                "live_keys": live_items,
                "request_ids": len(self._request_outcomes),
            }

    def _replay_wal(self) -> None:
        with self._lock:
            for record in self._wal.replay():
                self._apply_record(record)

    def _apply_record(self, record: WALRecord) -> None:
        existing_outcome = self._request_outcomes.get(record.request_id) if record.request_id else None
        if existing_outcome is not None:
            if (
                existing_outcome.operation != record.op
                or existing_outcome.key != record.key
                or existing_outcome.value != record.value
                or existing_outcome.result.entry.version != record.version
                or existing_outcome.result.had_live_entry_before != record.had_live_entry_before
            ):
                raise RequestConflictError(f"conflicting replay for request id {record.request_id!r}")
            return

        if record.op == "put":
            entry = Entry(key=record.key, value=record.value, version=record.version, deleted=False)
        elif record.op == "delete":
            entry = Entry(key=record.key, value=None, version=record.version, deleted=True)
        else:
            raise ValueError(f"unknown WAL operation {record.op!r}")

        self._entries[record.key] = entry
        if record.request_id is not None:
            result = MutationResult(entry=entry, had_live_entry_before=record.had_live_entry_before)
            self._request_outcomes[record.request_id] = RequestOutcome(
                operation=record.op,
                key=record.key,
                value=record.value,
                result=result,
            )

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
    ) -> None:
        if request_id is None:
            return

        self._request_outcomes[request_id] = RequestOutcome(
            operation=operation,
            key=key,
            value=value,
            result=result,
        )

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
