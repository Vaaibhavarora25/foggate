"""Vercel Python serverless entrypoint forwarding HTTP requests to FogGate."""

from __future__ import annotations

import os
import sys
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from urllib.parse import parse_qs, urlparse

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

os.environ.setdefault("FOGGATE_AWS_REGION", "ap-southeast-2")

from foggate.handlers import handle_api_request
from foggate.store import LocalFogStore

STORE = LocalFogStore(os.environ.get("FOGGATE_LOCAL_DB", "/tmp/foggate.db"))


class handler(BaseHTTPRequestHandler):  # noqa: N801
    def _dispatch(self, method: str) -> None:
        parsed = urlparse(self.path)
        raw_qs = parse_qs(parsed.query)
        fg_path_list = raw_qs.pop("__fg_path", None)
        qs = {k: v[0] for k, v in raw_qs.items() if v}

        req_path = parsed.path
        if fg_path_list and fg_path_list[0]:
            req_path = fg_path_list[0]
            if not req_path.startswith("/"):
                req_path = "/" + req_path
            if req_path.startswith("//"):
                req_path = "/" + req_path.lstrip("/")
        elif req_path == "/api/index.py":
            req_path = self.headers.get("x-matched-path") or "/"

        length = int(self.headers.get("Content-Length", "0") or "0")
        body = self.rfile.read(length).decode("utf-8") if length > 0 else ""
        event = {
            "rawPath": req_path,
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
