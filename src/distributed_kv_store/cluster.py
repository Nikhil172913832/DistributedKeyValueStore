from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from threading import RLock

from .ring import ConsistentHashRing
from .store import Entry, KVStore, KeyNotFoundError, MutationResult, PreconditionFailedError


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
        self._ring = self._build_ring()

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
        owner_id = self.owner_for_key(key)
        return self.node(owner_id).store.put(key, value, request_id=request_id, if_match=if_match)

    def delete(
        self,
        key: str,
        *,
        request_id: str | None = None,
        if_match: int | str | None = None,
    ) -> MutationResult:
        owner_id = self.owner_for_key(key)
        return self.node(owner_id).store.delete(key, request_id=request_id, if_match=if_match)

    def add_node(self, node_id: str, store: KVStore) -> None:
        with self._lock:
            if node_id in self._nodes:
                raise ValueError(f"node {node_id!r} already exists")

            self._nodes[node_id] = NodeRuntime(node_id=node_id, store=store)
            self._ring_version += 1
            self._ring = self._build_ring()

    def remove_node(self, node_id: str) -> None:
        with self._lock:
            if node_id not in self._nodes:
                return

            self._nodes[node_id].state = NodeState.DEAD
            self._ring_version += 1
            self._ring = self._build_ring()

    def mark_suspect(self, node_id: str) -> None:
        with self._lock:
            self._set_state(node_id, NodeState.SUSPECT)
            self._ring_version += 1
            self._ring = self._build_ring()

    def mark_dead(self, node_id: str) -> None:
        with self._lock:
            self._set_state(node_id, NodeState.DEAD)
            self._ring_version += 1
            self._ring = self._build_ring()

    def mark_healthy(self, node_id: str) -> None:
        with self._lock:
            self._set_state(node_id, NodeState.HEALTHY)
            self._ring_version += 1
            self._ring = self._build_ring()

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

    def heartbeat(self, node_id: str, *, timestamp: float | None = None) -> None:
        with self._lock:
            node = self.node(node_id)
            node.last_heartbeat = time.monotonic() if timestamp is None else timestamp
            if node.state != NodeState.HEALTHY:
                node.state = NodeState.HEALTHY
                self._ring_version += 1
                self._ring = self._build_ring()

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
            }

    def close(self) -> None:
        with self._lock:
            for node in self._nodes.values():
                node.store.close()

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
