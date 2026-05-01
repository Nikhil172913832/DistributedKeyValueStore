from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from distributed_kv_store import KVStore, create_app


class KvStoreIntegrationTests(unittest.TestCase):
    def test_put_get_delete_cycle(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            app = create_app(tmpdir)
            client = app.test_client()

            put_response = client.put("/v1/keys/example", json={"value": {"answer": 42}})
            self.assertEqual(put_response.status_code, 201)
            self.assertEqual(put_response.get_json()["value"], {"answer": 42})
            self.assertEqual(put_response.headers["ETag"], '"1"')

            get_response = client.get("/v1/keys/example")
            self.assertEqual(get_response.status_code, 200)
            self.assertEqual(get_response.get_json()["value"], {"answer": 42})
            self.assertEqual(get_response.headers["ETag"], '"1"')

            delete_response = client.delete("/v1/keys/example")
            self.assertEqual(delete_response.status_code, 204)
            self.assertEqual(delete_response.headers["ETag"], '"2"')

            missing_response = client.get("/v1/keys/example")
            self.assertEqual(missing_response.status_code, 404)

            app.extensions["kv_store"].close()

    def test_wal_replay_survives_restart(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            first_store = KVStore.open(tmpdir)
            first_store.put("persisted", {"value": "kept"}, request_id="write-1")
            first_store.close()

            app = create_app(tmpdir)
            client = app.test_client()

            response = client.get("/v1/keys/persisted")
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.get_json()["value"], {"value": "kept"})
            self.assertEqual(response.headers["ETag"], '"1"')

            app.extensions["kv_store"].close()

    def test_if_match_rejects_stale_write(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            app = create_app(tmpdir)
            client = app.test_client()

            first = client.put("/v1/keys/versioned", json={"value": "v1"})
            self.assertEqual(first.status_code, 201)
            etag = first.headers["ETag"]

            second = client.put(
                "/v1/keys/versioned",
                json={"value": "v2"},
                headers={"If-Match": etag},
            )
            self.assertEqual(second.status_code, 200)

            stale = client.put(
                "/v1/keys/versioned",
                json={"value": "stale"},
                headers={"If-Match": etag},
            )
            self.assertEqual(stale.status_code, 412)

            app.extensions["kv_store"].close()

    def test_request_id_is_idempotent(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            app = create_app(tmpdir)
            client = app.test_client()

            headers = {"Idempotency-Key": "req-123"}
            first = client.put("/v1/keys/dedup", json={"value": "same"}, headers=headers)
            second = client.put("/v1/keys/dedup", json={"value": "same"}, headers=headers)

            self.assertEqual(first.status_code, 201)
            self.assertEqual(second.status_code, 201)
            self.assertEqual(first.get_json(), second.get_json())

            app.extensions["kv_store"].close()


if __name__ == "__main__":
    unittest.main()
