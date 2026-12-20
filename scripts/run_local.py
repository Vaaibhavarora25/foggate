"""Local HTTP preview server forwarding requests to foggate.handlers.handle_api_request."""

from __future__ import annotations

import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from foggate.handlers import handle_api_request
from foggate.store import LocalFogStore

HOST = "127.0.0.1"
PORT = int(os.environ.get("FOGGATE_PORT", "8000"))
STORE = None if os.environ.get("FOGGATE_TABLE") else LocalFogStore(":memory:")


class PreviewHandler(BaseHTTPRequestHandler):
    def _dispatch(self, method: str) -> None:
        parsed = urlparse(self.path)
        qs = {k: v[0] for k, v in parse_qs(parsed.query).items() if v}
        length = int(self.headers.get("Content-Length", "0") or "0")
        body = self.rfile.read(length).decode("utf-8") if length > 0 else ""
        event = {
            "rawPath": parsed.path,
            "queryStringParameters": qs,
            "requestContext": {"http": {"method": method}},
            "headers": {k: v for k, v in self.headers.items()},
            "body": body,
        }
        resp = handle_api_request(event, store=STORE)
        payload = str(resp.get("body", "")).encode("utf-8")
        self.send_response(int(resp.get("statusCode", 200)))
        for k, v in (resp.get("headers") or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self) -> None:  # noqa: N802
        self._dispatch("GET")

    def do_POST(self) -> None:  # noqa: N802
        self._dispatch("POST")

    def do_OPTIONS(self) -> None:  # noqa: N802
        self._dispatch("OPTIONS")

    def log_message(self, format: str, *args: object) -> None:
        return


def main() -> None:
    server = ThreadingHTTPServer((HOST, PORT), PreviewHandler)
    print(f"FogGate local preview running at http://{HOST}:{PORT}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
