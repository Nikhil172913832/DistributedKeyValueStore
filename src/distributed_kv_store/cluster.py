from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from queue import Empty, Queue
from threading import Condition, RLock, Thread

from .ring import ConsistentHashRing
from .store import Entry, KVStore, MutationResult, WALRecord


class NodeState(str, Enum):
    HEALTHY = "healthy"
    SUSPECT = "suspect"
    DEAD = "dead"


@dataclass(slots=True)
class NodeRuntime:
    node_id: str
    store: KVStore
    state: NodeState = NodeState.HEALTHY
    last_heartbeat: float = field(default_factory=time.monotonic)


@dataclass(frozen=True, slots=True)
class ReplicationTask:
    record: WALRecord
    replica_ids: tuple[str, ...]


class ClusterRuntime:
    def __init__(
        self,
        nodes: dict[str, NodeRuntime],
        *,
        virtual_nodes: int = 64,
        replication_factor: int = 3,
    ) -> None:
        if not nodes:
            raise ValueError("cluster requires at least one node")

        self._lock = RLock()
        self._nodes = dict(nodes)
        self._virtual_nodes = virtual_nodes
        self._replication_factor = replication_factor
        self._ring_version = 1
        self._global_sequence = max((node.store.last_sequence for node in nodes.values()), default=0)
        self._replication_queue: Queue[ReplicationTask | None] = Queue()
        self._replication_lock = RLock()
        self._replication_condition = Condition(self._replication_lock)
        self._pending_replication = 0
        self._replication_worker = Thread(target=self._run_replication_worker, name="replication-worker", daemon=True)
        self._ring = self._build_ring()
        self._replication_worker.start()

    @classmethod
    def single_node(cls, node_id: str, store: KVStore) -> ClusterRuntime:
        return cls({node_id: NodeRuntime(node_id=node_id, store=store)}, replication_factor=1)

    @classmethod
    def from_data_dirs(
        cls,
        data_dirs: dict[str, str | Path],
        *,
        virtual_nodes: int = 64,
        replication_factor: int = 3,
    ) -> ClusterRuntime:
        nodes = {
            node_id: NodeRuntime(node_id=node_id, store=KVStore.open(data_dir))
            for node_id, data_dir in data_dirs.items()
        }
        return cls(nodes, virtual_nodes=virtual_nodes, replication_factor=replication_factor)

    @property
    def ring_version(self) -> int:
        with self._lock:
            return self._ring_version

    @property
    def node_ids(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(sorted(self._nodes))

    def node(self, node_id: str) -> NodeRuntime:
        with self._lock:
            try:
                return self._nodes[node_id]
            except KeyError as error:
                raise KeyError(f"unknown node {node_id!r}") from error

    def active_node_ids(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(
                sorted(
                    node_id
                    for node_id, node in self._nodes.items()
                    if node.state == NodeState.HEALTHY
                )
            )

    def owner_for_key(self, key: str) -> str:
        with self._lock:
            return self._ring.owner_for(key)

    def replicas_for_key(self, key: str) -> tuple[str, ...]:
        with self._lock:
            replication_factor = min(self._replication_factor, len(self._ring.node_ids))
            return self._ring.replicas_for(key, replication_factor)

    def get(self, key: str) -> Entry:
        owner_id = self.owner_for_key(key)
        return self.node(owner_id).store.get(key)

    def put(
        self,
        key: str,
        value,
        *,
        request_id: str | None = None,
        if_match: int | str | None = None,
    ) -> MutationResult:
        owner_id, ring_version, sequence, replica_ids = self._placement_for_key(key)
        result = self.node(owner_id).store.put(
            key,
            value,
            request_id=request_id,
            if_match=if_match,
            ring_version=ring_version,
            sequence=sequence,
            origin_node_id=owner_id,
        )
        self._schedule_replication(result, request_id, replica_ids)
        return result

    def delete(
        self,
        key: str,
        *,
        request_id: str | None = None,
        if_match: int | str | None = None,
    ) -> MutationResult:
        owner_id, ring_version, sequence, replica_ids = self._placement_for_key(key)
        result = self.node(owner_id).store.delete(
            key,
            request_id=request_id,
            if_match=if_match,
            ring_version=ring_version,
            sequence=sequence,
            origin_node_id=owner_id,
        )
        self._schedule_replication(result, request_id, replica_ids)
        return result

    def add_node(self, node_id: str, store: KVStore) -> None:
        with self._lock:
            if node_id in self._nodes:
                raise ValueError(f"node {node_id!r} already exists")

            self._nodes[node_id] = NodeRuntime(node_id=node_id, store=store)
            self._ring_version += 1
            self._ring = self._build_ring()
        self.rebalance()

    def remove_node(self, node_id: str) -> None:
        with self._lock:
            if node_id not in self._nodes:
                return

            self._nodes[node_id].state = NodeState.DEAD
            self._ring_version += 1
            self._ring = self._build_ring()
        self.rebalance()

    def mark_suspect(self, node_id: str) -> None:
        with self._lock:
            self._set_state(node_id, NodeState.SUSPECT)
            self._ring_version += 1
            self._ring = self._build_ring()
        self.rebalance()

    def mark_dead(self, node_id: str) -> None:
        with self._lock:
            self._set_state(node_id, NodeState.DEAD)
            self._ring_version += 1
            self._ring = self._build_ring()
        self.rebalance()

    def mark_healthy(self, node_id: str) -> None:
        with self._lock:
            self._set_state(node_id, NodeState.HEALTHY)
            self._ring_version += 1
            self._ring = self._build_ring()
        self.rebalance()

    def sweep_failures(self, *, now: float | None = None, suspect_after: float = 2.0, dead_after: float = 5.0) -> None:
        current_time = time.monotonic() if now is None else now
        changes = False
        with self._lock:
            for node in self._nodes.values():
                if node.state == NodeState.DEAD:
                    continue

                age = current_time - node.last_heartbeat
                new_state = node.state
                if age >= dead_after:
                    new_state = NodeState.DEAD
                elif age >= suspect_after:
                    new_state = NodeState.SUSPECT
                else:
                    new_state = NodeState.HEALTHY

                if new_state != node.state:
                    node.state = new_state
                    changes = True

            if changes:
                self._ring_version += 1
                self._ring = self._build_ring()
        if changes:
            self.rebalance()

    def heartbeat(self, node_id: str, *, timestamp: float | None = None) -> None:
        changed = False
        with self._lock:
            node = self.node(node_id)
            node.last_heartbeat = time.monotonic() if timestamp is None else timestamp
            if node.state != NodeState.HEALTHY:
                node.state = NodeState.HEALTHY
                self._ring_version += 1
                self._ring = self._build_ring()
                changed = True
        if changed:
            self.rebalance()

    def stats(self) -> dict[str, int]:
        with self._lock:
            healthy = sum(1 for node in self._nodes.values() if node.state == NodeState.HEALTHY)
            suspect = sum(1 for node in self._nodes.values() if node.state == NodeState.SUSPECT)
            dead = sum(1 for node in self._nodes.values() if node.state == NodeState.DEAD)
            return {
                "ring_version": self._ring_version,
                "nodes": len(self._nodes),
                "healthy_nodes": healthy,
                "suspect_nodes": suspect,
                "dead_nodes": dead,
                "virtual_nodes": self._virtual_nodes,
                "replication_factor": self._replication_factor,
                "pending_replication": self._pending_replication,
                "global_sequence": self._global_sequence,
            }

    def flush_replication(self, timeout: float | None = None) -> None:
        with self._replication_condition:
            if timeout is None:
                self._replication_condition.wait_for(lambda: self._pending_replication == 0)
                return

            deadline = time.monotonic() + timeout
            while self._pending_replication > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("replication did not drain before timeout")
                self._replication_condition.wait(timeout=remaining)

    def close(self) -> None:
        self.flush_replication()
        self._replication_queue.put(None)
        self._replication_worker.join(timeout=1.0)
        with self._lock:
            for node in self._nodes.values():
                node.store.close()

    def rebalance(self) -> None:
        with self._lock:
            ring = self._ring
            ring_version = self._ring_version
            replication_factor = min(self._replication_factor, len(ring.node_ids))
            live_nodes = {
                node_id: node
                for node_id, node in self._nodes.items()
                if node.state != NodeState.DEAD
            }

        latest_entries: dict[str, Entry] = {}
        for node in live_nodes.values():
            for entry in node.store.iter_entries(include_deleted=True):
                current = latest_entries.get(entry.key)
                if current is None or entry.sequence > current.sequence or (
                    entry.sequence == current.sequence and entry.version > current.version
                ):
                    latest_entries[entry.key] = entry

        for entry in latest_entries.values():
            desired_ids = ring.replicas_for(entry.key, replication_factor)
            record = WALRecord(
                op="delete" if entry.deleted else "put",
                key=entry.key,
                value=entry.value,
                version=entry.version,
                request_id=entry.request_id,
                had_live_entry_before=entry.had_live_entry_before,
                ring_version=ring_version,
                sequence=entry.sequence,
                origin_node_id=entry.origin_node_id,
            )
            for node_id in desired_ids:
                node = live_nodes.get(node_id)
                if node is None or node.state == NodeState.DEAD:
                    continue
                node.store.apply_record(record)

    def _set_state(self, node_id: str, state: NodeState) -> None:
        try:
            self._nodes[node_id].state = state
        except KeyError as error:
            raise KeyError(f"unknown node {node_id!r}") from error

    def _build_ring(self) -> ConsistentHashRing:
        active_ids = [node_id for node_id, node in self._nodes.items() if node.state == NodeState.HEALTHY]
        if not active_ids:
            active_ids = [node_id for node_id, node in self._nodes.items() if node.state != NodeState.DEAD]
        return ConsistentHashRing(active_ids, virtual_nodes=self._virtual_nodes)

    def _placement_for_key(self, key: str) -> tuple[str, int, int, tuple[str, ...]]:
        with self._lock:
            owner_id = self._ring.owner_for(key)
            ring_version = self._ring_version
            self._global_sequence += 1
            sequence = self._global_sequence
            replica_ids = tuple(node_id for node_id in self._ring.replicas_for(key, min(self._replication_factor, len(self._ring.node_ids))) if node_id != owner_id)
            return owner_id, ring_version, sequence, replica_ids

    def _schedule_replication(
        self,
        result: MutationResult,
        request_id: str | None,
        replica_ids: tuple[str, ...],
    ) -> None:
        if not replica_ids:
            return

        entry = result.entry
        record = WALRecord(
            op="delete" if entry.deleted else "put",
            key=entry.key,
            value=entry.value,
            version=entry.version,
            request_id=request_id,
            had_live_entry_before=result.had_live_entry_before,
            ring_version=entry.ring_version,
            sequence=entry.sequence,
            origin_node_id=entry.origin_node_id,
        )
        with self._replication_condition:
            self._pending_replication += 1
            self._replication_queue.put(ReplicationTask(record=record, replica_ids=replica_ids))

    def _run_replication_worker(self) -> None:
        while True:
            task = self._replication_queue.get()
            if task is None:
                self._replication_queue.task_done()
                return

            try:
                for replica_id in task.replica_ids:
                    self._apply_replication_to_replica(replica_id, task.record)
            finally:
                with self._replication_condition:
                    self._pending_replication -= 1
                    self._replication_condition.notify_all()
                self._replication_queue.task_done()

    def _apply_replication_to_replica(self, node_id: str, record: WALRecord) -> None:
        with self._lock:
            node = self._nodes.get(node_id)
            if node is None or node.state == NodeState.DEAD:
                return

        node.store.apply_record(record)
