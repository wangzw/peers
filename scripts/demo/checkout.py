#!/usr/bin/env python3
"""The checkout service of the demo's web-server.

Every ten seconds it sends a batch of five orders to the orders service on
api-server and appends each answer to /var/log/checkout/checkout.log, which is
the log Alice reads in the demo.
"""

import http.client
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

API = "api-server"
PORT = 8080
BATCH = 5
INTERVAL_SECONDS = 10
LOG = Path("/var/log/checkout/checkout.log")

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


def stamp() -> str:
    return now().strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def send_one(results: list, index: int) -> None:
    body = f"order={index}".encode()
    try:
        conn = http.client.HTTPConnection(API, PORT, timeout=5)
        conn.request("POST", "/orders", body=body, headers={"content-type": "text/plain"})
        response = conn.getresponse()
        response.read()
        status = response.status
        conn.close()
    except OSError:
        status = 0
    results[index] = status


def batch() -> list:
    results = [0] * BATCH
    threads = [threading.Thread(target=send_one, args=(results, i)) for i in range(BATCH)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return results


def main() -> None:
    LOG.parent.mkdir(parents=True, exist_ok=True)
    LOG.touch()
    with LOG.open("a", encoding="utf-8") as handle:
        while True:
            for status in batch():
                label = f"{status}" if status else "error"
                handle.write(f"{stamp()} POST http://{API}:{PORT}/orders {label}\n")
            handle.flush()
            time.sleep(INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
