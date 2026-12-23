"""Simulated source REST API (stdlib HTTP server; runs in-process for tests or as `ins source-api`).

Supports API-key auth, page/page_size pagination with next_page, an inclusive `updated_since`
filter (change-feed semantics: a row per version of a record), and DETERMINISTIC fault injection (every Nth request 503,
every Mth request 429 + Retry-After) so retry behaviour is testable.
"""

from __future__ import annotations

import hmac
import json
import math
import re
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

ISO_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")
ROUTES = {"/v1/customers": "customers", "/v1/brokers": "brokers", "/v1/risk-assessments": "risk_assessments"}


def make_server(db_path: Path, api_key: str, host: str = "127.0.0.1", port: int = 0, fail_every: int = 0,
                rate_limit_every: int = 0) -> ThreadingHTTPServer:
    counter = {"n": 0}
    lock = threading.Lock()

    class H(BaseHTTPRequestHandler):
        def _send(self, code: int, body: dict, headers: dict | None = None):
            raw = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            for k, v in (headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):   # noqa: N802
            u = urlparse(self.path)
            if u.path == "/health":
                return self._send(200, {"status": "ok"})
            if u.path not in ROUTES:
                return self._send(404, {"detail": "not found"})
            with lock:
                counter["n"] += 1
                n = counter["n"]
            if fail_every and n % fail_every == 0:
                return self._send(503, {"detail": "simulated upstream failure"})
            if rate_limit_every and n % rate_limit_every == 0:
                return self._send(429, {"detail": "simulated rate limit"}, {"Retry-After": "0"})
            key = self.headers.get("X-API-Key")
            if not key or not hmac.compare_digest(key, api_key):
                return self._send(401, {"detail": "invalid or missing API key"})
            q = {k: v[0] for k, v in parse_qs(u.query).items()}
            try:
                page, size = int(q.get("page", 1)), int(q.get("page_size", 100))
                if page < 1 or not 1 <= size <= 1000:
                    raise ValueError
            except ValueError:
                return self._send(422, {"detail": "bad page/page_size"})
            since = q.get("updated_since")
            if since is not None and not ISO_RE.match(since):
                return self._send(422, {"detail": "updated_since must look like 2026-11-01T00:00:00Z"})
            table = ROUTES[u.path]
            con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
            con.row_factory = sqlite3.Row
            try:
                where, params = (" WHERE updated_at >= ?", [since]) if since else ("", [])
                total = con.execute(f"SELECT COUNT(*) FROM {table}{where}", params).fetchone()[0]
                rows = con.execute(f"SELECT * FROM {table}{where} ORDER BY updated_at, rowid LIMIT ? OFFSET ?",
                                   [*params, size, (page - 1) * size]).fetchall()
            except sqlite3.OperationalError:
                total, rows = 0, []
            finally:
                con.close()
            pages = max(1, math.ceil(total / size))
            self._send(200, {"data": [dict(r) for r in rows], "page": page, "page_size": size, "total_records": total,
                             "total_pages": pages, "next_page": page + 1 if page < pages else None})

        def log_message(self, *a):
            pass

    srv = ThreadingHTTPServer((host, port), H)
    srv.request_counter = counter   # type: ignore[attr-defined]
    return srv


def start_background(db_path: Path, api_key: str, **kw) -> tuple[ThreadingHTTPServer, str]:
    srv = make_server(db_path, api_key, **kw)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}"
