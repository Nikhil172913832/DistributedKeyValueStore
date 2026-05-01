from __future__ import annotations

from bisect import bisect_right
from dataclasses import dataclass
from hashlib import blake2b
from typing import Sequence


@dataclass(frozen=True, slots=True)
class RingToken:
    position: int
    node_id: str


class ConsistentHashRing:
    def __init__(self, node_ids: Sequence[str], *, virtual_nodes: int = 64) -> None:
        unique_node_ids = tuple(sorted(dict.fromkeys(node_ids)))
        if not unique_node_ids:
            raise ValueError("ring requires at least one node")

        if virtual_nodes < 1:
            raise ValueError("virtual_nodes must be at least 1")

        self._node_ids = unique_node_ids
        self._virtual_nodes = virtual_nodes
        tokens: list[RingToken] = []
        for node_id in unique_node_ids:
            for vnode_index in range(virtual_nodes):
                tokens.append(RingToken(self._hash(f"{node_id}:{vnode_index}"), node_id))

        tokens.sort(key=lambda token: (token.position, token.node_id))
        self._tokens = tuple(tokens)
        self._positions = tuple(token.position for token in self._tokens)

    @property
    def node_ids(self) -> tuple[str, ...]:
        return self._node_ids

    @property
    def virtual_nodes(self) -> int:
        return self._virtual_nodes

    def owner_for(self, key: str) -> str:
        index = self._index_for_key(key)
        return self._tokens[index].node_id

    def replicas_for(self, key: str, replication_factor: int) -> tuple[str, ...]:
        if replication_factor < 1:
            raise ValueError("replication_factor must be at least 1")

        if replication_factor >= len(self._node_ids):
            return self._node_ids

        start_index = self._index_for_key(key)
        seen: set[str] = set()
        replicas: list[str] = []
        index = start_index
        while len(replicas) < replication_factor:
            node_id = self._tokens[index % len(self._tokens)].node_id
            if node_id not in seen:
                seen.add(node_id)
                replicas.append(node_id)
            index += 1
        return tuple(replicas)

    def _index_for_key(self, key: str) -> int:
        key_hash = self._hash(key)
        index = bisect_right(self._positions, key_hash)
        if index == len(self._tokens):
            return 0
        return index

    @staticmethod
    def _hash(value: str) -> int:
        digest = blake2b(value.encode("utf-8"), digest_size=8).digest()
        return int.from_bytes(digest, byteorder="big", signed=False)
