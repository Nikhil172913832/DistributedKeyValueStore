from __future__ import annotations

import argparse
import os

from .app import create_app


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the distributed KV store HTTP service")
    parser.add_argument("--host", default=os.environ.get("KV_HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("KV_PORT", "8080")))
    parser.add_argument("--data-dir", default=os.environ.get("KV_DATA_DIR"))
    parser.add_argument("--node-id", default=os.environ.get("KV_NODE_ID"))
    parser.add_argument(
        "--debug",
        action="store_true",
        default=os.environ.get("KV_DEBUG", "false").lower() in {"1", "true", "yes"},
    )
    args = parser.parse_args()

    app = create_app(data_dir=args.data_dir, node_id=args.node_id)
    app.run(host=args.host, port=args.port, debug=args.debug)


if __name__ == "__main__":
    main()
