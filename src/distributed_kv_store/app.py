from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from flask import Flask, Response, jsonify, request
from werkzeug.exceptions import BadRequest

from .cluster import ClusterRuntime
from .store import KVStore, KeyNotFoundError, PreconditionFailedError, RequestConflictError


def create_app(
    data_dir: str | Path | None = None,
    *,
    store: KVStore | None = None,
    cluster: ClusterRuntime | None = None,
    node_id: str | None = None,
) -> Flask:
    app = Flask(__name__)
    if cluster is None:
        kv_store = store or KVStore.open(_resolve_data_dir(data_dir))
        resolved_node_id = node_id or "node-1"
        cluster = ClusterRuntime.single_node(resolved_node_id, kv_store)
    else:
        if node_id is None:
            node_id = cluster.node_ids[0]
        kv_store = cluster.node(node_id).store

    app.extensions["kv_store"] = kv_store
    app.extensions["cluster"] = cluster
    app.extensions["node_id"] = node_id or cluster.node_ids[0]

    @app.get("/healthz")
    def healthz() -> tuple[dict[str, str], int]:
        return {"status": "ok"}, 200

    @app.get("/v1/cluster/state")
    def cluster_state():
        return cluster.stats(), 200

    @app.get("/v1/keys/<path:key>")
    def read_key(key: str):
        _ensure_key_present(key)
        entry = cluster.get(key)
        return _entry_response(entry), 200

    @app.put("/v1/keys/<path:key>")
    def write_key(key: str):
        _ensure_key_present(key)
        payload = _json_body()
        if "value" not in payload:
            raise BadRequest("request body must contain a value field")

        result = cluster.put(
            key,
            payload["value"],
            request_id=_request_id(),
            if_match=_if_match(),
        )
        response = _entry_response(result.entry)
        response.status_code = 201 if not result.had_live_entry_before else 200
        return response

    @app.delete("/v1/keys/<path:key>")
    def delete_key(key: str):
        _ensure_key_present(key)
        result = cluster.delete(key, request_id=_request_id(), if_match=_if_match())
        response = Response(status=204)
        response.headers["ETag"] = _etag_for_version(result.entry.version)
        return response

    @app.errorhandler(KeyNotFoundError)
    def handle_missing_key(error: KeyNotFoundError):
        return {"error": "not_found", "message": str(error)}, 404

    @app.errorhandler(PreconditionFailedError)
    def handle_precondition_failure(error: PreconditionFailedError):
        return {"error": "precondition_failed", "message": str(error)}, 412

    @app.errorhandler(RequestConflictError)
    def handle_request_conflict(error: RequestConflictError):
        return {"error": "request_conflict", "message": str(error)}, 409

    @app.errorhandler(BadRequest)
    def handle_bad_request(error: BadRequest):
        return {"error": "bad_request", "message": error.description}, 400

    return app


def _resolve_data_dir(data_dir: str | Path | None) -> Path:
    if data_dir is not None:
        return Path(data_dir)

    env_dir = os.environ.get("KV_DATA_DIR")
    if env_dir:
        return Path(env_dir)

    return Path.cwd() / "var" / "data"


def _ensure_key_present(key: str) -> None:
    if not key or not key.strip():
        raise BadRequest("key must not be empty")


def _json_body() -> dict[str, Any]:
    payload = request.get_json(silent=True)
    if not isinstance(payload, dict):
        raise BadRequest("request body must be a JSON object")
    return payload


def _request_id() -> str | None:
    return request.headers.get("Idempotency-Key") or request.headers.get("X-Request-ID")


def _if_match() -> int | str | None:
    raw = request.headers.get("If-Match")
    if raw is None:
        return None

    normalized = raw.strip()
    if normalized == "*":
        return "*"

    if normalized.startswith("W/"):
        normalized = normalized[2:].strip()

    if len(normalized) >= 2 and normalized[0] == '"' and normalized[-1] == '"':
        normalized = normalized[1:-1]

    try:
        return int(normalized)
    except ValueError as error:
        raise BadRequest("If-Match must be an integer version or *") from error


def _etag_for_version(version: int) -> str:
    return f'"{version}"'


def _entry_response(entry) -> Response:
    response = jsonify(
        {
            "key": entry.key,
            "value": entry.value,
            "version": entry.version,
            "ring_version": entry.ring_version,
            "sequence": entry.sequence,
        }
    )
    response.headers["ETag"] = _etag_for_version(entry.version)
    return response
