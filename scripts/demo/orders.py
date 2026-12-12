#!/usr/bin/env python3
"""The orders service of the demo's api-server.

It accepts an order only while fewer than max_connections requests are in
progress and otherwise answers 503 at once, which is the failure the demo
investigates. The setting is read once, at startup, from
/etc/orders/config.yaml. Every answer is appended to /var/log/orders/orders.log.
"""

import http.server
import os
import re
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

CONFIG = Path("/etc/orders/config.yaml")
LOG = Path("/var/log/orders/orders.log")
DEFAULT_MAX_CONNECTIONS = 64
WORK_SECONDS = 0.4

# The demo fixes the incident's clock so every run quotes the same 04:07-04:08
# window. Unset, the service logs the real time, as it does outside the demo.
_CLOCK_BASE = os.environ.get("DEMO_CLOCK_BASE")
_CLOCK_START = time.monotonic()
if _CLOCK_BASE:
    _BASE = datetime.fromisoformat(_CLOCK_BASE.replace("Z", "+00:00"))
else:
    _BASE = None


def now() -> datetime:
    if _BASE is None:
        return datetime.now(timezone.utc)
    return _BASE + timedelta(seconds=time.monotonic() - _CLOCK_START)


def read_max_connections() -> int:
    text = CONFIG.read_text(encoding="utf-8")
    match = re.search(r"^max_connections:\s*(\d+)\s*$", text, re.MULTILINE)
    if not match:
        return DEFAULT_MAX_CONNECTIONS
    return int(match.group(1))


def log(status: int, detail: str) -> None:
    stamp = now().strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    with LOG.open("a", encoding="utf-8") as handle:
        handle.write(f"{stamp} POST /orders {status} {detail}\n")


class Handler(http.server.BaseHTTPRequestHandler):
    max_connections = DEFAULT_MAX_CONNECTIONS
    slots = None

    def do_POST(self):  # noqa: N802 - BaseHTTPRequestHandler's name
        if self.path != "/orders":
            self.send_response(404)
            self.end_headers()
            return
        if not self.slots.acquire(blocking=False):
            log(503, f"connection pool exhausted (max_connections={self.max_connections})")
            self.send_response(503)
            self.end_headers()
            self.wfile.write(b"connection pool exhausted\n")
            return
        try:
            time.sleep(WORK_SECONDS)
            self.send_response(201)
            self.end_headers()
            self.wfile.write(b"created\n")
            log(201, "order created")
        finally:
            self.slots.release()

    def log_message(self, format, *args):  # noqa: A002 - the base's name
        return


def main() -> None:
    maximum = read_max_connections()
    Handler.max_connections = maximum
    Handler.slots = threading.BoundedSemaphore(maximum)
    LOG.parent.mkdir(parents=True, exist_ok=True)
    LOG.touch()
    server = http.server.ThreadingHTTPServer(("0.0.0.0", 8080), Handler)
    server.serve_forever()


if __name__ == "__main__":
    main()
