from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from distributed_kv_store import ClusterRuntime, KeyNotFoundError, create_app


class ClusterRoutingTests(unittest.TestCase):
    def test_cluster_routes_write_to_owner(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            data_dirs = {
                "node-a": Path(tmpdir) / "a",
                "node-b": Path(tmpdir) / "b",
            }
            cluster = ClusterRuntime.from_data_dirs(data_dirs, virtual_nodes=8, replication_factor=1)
            app = create_app(cluster=cluster, node_id="node-b")
            client = app.test_client()

            response = client.put("/v1/keys/alpha", json={"value": "routed"})
            self.assertEqual(response.status_code, 201)

            owner_id = cluster.owner_for_key("alpha")
            other_id = "node-a" if owner_id == "node-b" else "node-b"

            self.assertEqual(cluster.node(owner_id).store.get("alpha").value, "routed")
            with self.assertRaises(KeyNotFoundError):
                cluster.node(other_id).store.get("alpha")

            cluster.close()

    def test_ring_reports_replicas(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            data_dirs = {
                "node-a": Path(tmpdir) / "a",
                "node-b": Path(tmpdir) / "b",
                "node-c": Path(tmpdir) / "c",
            }
            cluster = ClusterRuntime.from_data_dirs(data_dirs, virtual_nodes=8, replication_factor=3)

            replicas = cluster.replicas_for_key("alpha")
            self.assertEqual(len(replicas), 3)
            self.assertEqual(len(set(replicas)), 3)
            self.assertIn(cluster.owner_for_key("alpha"), replicas)

            cluster.close()


if __name__ == "__main__":
    unittest.main()
