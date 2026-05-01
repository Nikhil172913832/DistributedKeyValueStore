from __future__ import annotations

import sys
import tempfile
import time
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from distributed_kv_store import ClusterRuntime, KeyNotFoundError, NodeState, create_app


class ReplicationAndFailoverTests(unittest.TestCase):
    def test_replication_fan_out_and_tombstones(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            cluster = ClusterRuntime.from_data_dirs(
                {
                    "node-a": Path(tmpdir) / "a",
                    "node-b": Path(tmpdir) / "b",
                    "node-c": Path(tmpdir) / "c",
                },
                virtual_nodes=8,
                replication_factor=3,
            )
            app = create_app(cluster=cluster, node_id="node-b")
            client = app.test_client()

            put_response = client.put("/v1/keys/replicated", json={"value": {"answer": 7}})
            self.assertEqual(put_response.status_code, 201)
            cluster.flush_replication()

            owner_id = cluster.owner_for_key("replicated")
            owner_entry = cluster.node(owner_id).store.get("replicated")

            for node_id in cluster.node_ids:
                entry = cluster.node(node_id).store.get("replicated")
                self.assertEqual(entry.value, {"answer": 7})
                self.assertEqual(entry.sequence, owner_entry.sequence)
                self.assertEqual(entry.ring_version, owner_entry.ring_version)

            delete_response = client.delete("/v1/keys/replicated")
            self.assertEqual(delete_response.status_code, 204)
            cluster.flush_replication()

            for node_id in cluster.node_ids:
                with self.assertRaises(KeyNotFoundError):
                    cluster.node(node_id).store.get("replicated")

                tombstones = [entry for entry in cluster.node(node_id).store.iter_entries(include_deleted=True) if entry.key == "replicated"]
                self.assertEqual(len(tombstones), 1)
                self.assertTrue(tombstones[0].deleted)

            cluster.close()

    def test_sweep_failures_promotes_replica(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            cluster = ClusterRuntime.from_data_dirs(
                {
                    "node-a": Path(tmpdir) / "a",
                    "node-b": Path(tmpdir) / "b",
                    "node-c": Path(tmpdir) / "c",
                },
                virtual_nodes=8,
                replication_factor=3,
            )
            app = create_app(cluster=cluster, node_id="node-b")
            client = app.test_client()

            client.put("/v1/keys/failover", json={"value": "stable"})
            cluster.flush_replication()

            primary_id = cluster.owner_for_key("failover")
            cluster.node(primary_id).last_heartbeat = time.monotonic() - 10.0
            cluster.sweep_failures(now=time.monotonic(), suspect_after=2.0, dead_after=5.0)

            self.assertEqual(cluster.node(primary_id).state, NodeState.DEAD)

            new_primary_id = cluster.owner_for_key("failover")
            self.assertNotEqual(primary_id, new_primary_id)

            get_response = client.get("/v1/keys/failover")
            self.assertEqual(get_response.status_code, 200)
            self.assertEqual(get_response.get_json()["value"], "stable")

            put_response = client.put("/v1/keys/failover", json={"value": "after-failover"})
            self.assertIn(put_response.status_code, (200, 201))
            cluster.flush_replication()
            self.assertEqual(cluster.node(new_primary_id).store.get("failover").value, "after-failover")

            cluster.close()


if __name__ == "__main__":
    unittest.main()
