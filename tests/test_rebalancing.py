from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from distributed_kv_store import ClusterRuntime, ConsistentHashRing, KVStore, create_app


class RebalancingTests(unittest.TestCase):
    def test_joining_node_receives_moved_keys(self) -> None:
        old_ring = ConsistentHashRing(["node-a", "node-b"], virtual_nodes=8)
        new_ring = ConsistentHashRing(["node-a", "node-b", "node-c"], virtual_nodes=8)

        moving_key = None
        for index in range(5000):
            candidate = f"rebalance-{index}"
            if new_ring.owner_for(candidate) == "node-c" and old_ring.owner_for(candidate) != "node-c":
                moving_key = candidate
                break

        self.assertIsNotNone(moving_key)

        with tempfile.TemporaryDirectory() as tmpdir:
            cluster = ClusterRuntime.from_data_dirs(
                {
                    "node-a": Path(tmpdir) / "a",
                    "node-b": Path(tmpdir) / "b",
                },
                virtual_nodes=8,
                replication_factor=2,
            )
            app = create_app(cluster=cluster, node_id="node-a")
            client = app.test_client()

            put_response = client.put(f"/v1/keys/{moving_key}", json={"value": "migrated"})
            self.assertEqual(put_response.status_code, 201)
            cluster.flush_replication()

            cluster.add_node("node-c", KVStore.open(Path(tmpdir) / "c"))

            self.assertEqual(cluster.owner_for_key(moving_key), "node-c")
            self.assertEqual(cluster.node("node-c").store.get(moving_key).value, "migrated")

            cluster.close()


if __name__ == "__main__":
    unittest.main()
