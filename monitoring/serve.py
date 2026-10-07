"""Serve the monitoring dashboard from live pipeline logs.

    python monitoring/serve.py

The page reads ``/api/runs``, which scans Airflow logs and, when MinIO is
reachable, the daily metrics JSON.
"""

from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from collect_runs import collect

HOST = "127.0.0.1"
PORT = 8765
PAGE = Path(__file__).resolve().parent / "dashboard.html"


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        path = self.path.split("?", 1)[0]
        if path == "/api/runs":
            body = json.dumps(collect()).encode("utf-8")
            self._send(200, "application/json; charset=utf-8", body)
            return
        if path in ("/", "/dashboard.html"):
            self._send(200, "text/html; charset=utf-8", PAGE.read_bytes())
            return
        self._send(404, "text/plain; charset=utf-8", b"Not found\n")

    def _send(self, status: int, content_type: str, body: bytes) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt: str, *args) -> None:
        print("[%s] %s" % (self.log_date_time_string(), fmt % args))


def main() -> None:
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"FinCore monitoring at http://{HOST}:{PORT}")
    server.serve_forever()


if __name__ == "__main__":
    main()
