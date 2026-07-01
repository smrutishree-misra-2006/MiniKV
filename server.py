"""
HTTP server for ShardedKV.

Endpoints:
  GET    /key/<k>          -> 200 {"value": ...} | 404
  PUT    /key/<k>          -> body: {"value": ...}   -> 200 {"ok": true}
  DELETE /key/<k>          -> 200 {"ok": true} | 404
  POST   /snapshot         -> 200 {"ok": true}   (flush WAL into snapshot)
  GET    /stats            -> 200 {"keys": N, "shards": M}

Uses ThreadingHTTPServer so concurrent requests are handled in
parallel threads -- this is what actually lets the sharded locks
inside ShardedKV pay off.

Run:  python3 server.py --port 8000 --shards 8 --capacity 2000
"""

import argparse
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from sharded_kv import ShardedKV

store: ShardedKV = None  # set in main()


class Handler(BaseHTTPRequestHandler):
    # quiet down default per-request logging; uncomment for debugging
    def log_message(self, fmt, *args):
        pass

    def _send_json(self, status: int, payload: dict):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _key_from_path(self) -> str:
        # /key/<k>  -> <k>
        return urlparse(self.path).path.split("/key/", 1)[1]

    def do_GET(self):
        path = urlparse(self.path).path
        if path.startswith("/key/"):
            key = self._key_from_path()
            value = store.get(key)
            if value is None:
                self._send_json(404, {"error": "not found"})
            else:
                self._send_json(200, {"key": key, "value": value})
        elif path == "/stats":
            self._send_json(200, {"keys": store.total_keys(), "shards": store.num_shards})
        else:
            self._send_json(404, {"error": "unknown route"})

    def do_PUT(self):
        path = urlparse(self.path).path
        if not path.startswith("/key/"):
            self._send_json(404, {"error": "unknown route"})
            return
        key = self._key_from_path()
        length = int(self.headers.get("Content-Length", 0))
        raw = self.rfile.read(length) if length else b"{}"
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            self._send_json(400, {"error": "invalid json"})
            return
        store.put(key, data.get("value"))
        self._send_json(200, {"ok": True})

    def do_DELETE(self):
        path = urlparse(self.path).path
        if not path.startswith("/key/"):
            self._send_json(404, {"error": "unknown route"})
            return
        key = self._key_from_path()
        existed = store.delete(key)
        self._send_json(200 if existed else 404, {"ok": existed})

    def do_POST(self):
        if urlparse(self.path).path == "/snapshot":
            store.snapshot_all()
            self._send_json(200, {"ok": True})
        else:
            self._send_json(404, {"error": "unknown route"})


def main():
    global store
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--shards", type=int, default=8)
    parser.add_argument("--capacity", type=int, default=2000,
                         help="capacity per shard")
    parser.add_argument("--data-dir", type=str, default="./minikv_data")
    args = parser.parse_args()

    store = ShardedKV(num_shards=args.shards, capacity_per_shard=args.capacity,
                       data_dir=args.data_dir)

    server = ThreadingHTTPServer(("0.0.0.0", args.port), Handler)
    print(f"MiniKV server listening on :{args.port} "
          f"({args.shards} shards x {args.capacity} capacity)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        store.close()
        server.server_close()


if __name__ == "__main__":
    main()
