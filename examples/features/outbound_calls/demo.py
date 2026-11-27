"""Record outbound HTTP calls and LLM usage per run, then read them back.

    python demo.py

A small HTTP server on 127.0.0.1 stands in for the remote API, so nothing
leaves the machine. The tracked task runs in-process with `.apply()`.
Needs `requests` and `httpx` (both in the `dev` extra).
"""
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import requests
from celery import Celery

import celery_manager
from celery_manager import CeleryManagerConfig, record_llm_usage
from celery_manager.contrib import http as cm_http
from celery_manager.contrib import llm as cm_llm

DB_URL = os.environ.get("CM_EXAMPLE_DB_URL", "sqlite:///outbound_calls.db")
BROKER_URL = os.environ.get("CM_EXAMPLE_BROKER_URL", "memory://")

app = Celery("shop", broker=BROKER_URL)

config = CeleryManagerConfig(
    celery_app=app,
    db_url=DB_URL,
    secret_key="local-example-secret-change-me-0123456789",
    cookie_secure=False,
    external_calls_max_per_run=200,   # past it, calls are summed per target
    external_calls_flush_seconds=10,  # pending calls of a long run are written this often
    external_call_retention_days=30,
    llm_prices={"example-model": {"input": 3.0, "output": 15.0}},  # USD per million tokens
)
celery_manager.setup(config)

# Once per process, after setup(). requests and httpx are on by default;
# urllib3 and aiohttp are opt-in (requests runs on urllib3: do not enable both).
print("http clients patched:", cm_http.instrument(requests=True, httpx=True))
# Patches the anthropic / openai SDKs when installed; [] when neither is.
print("llm SDKs patched:    ", cm_llm.instrument())


class FakeApi(BaseHTTPRequestHandler):
    def do_GET(self):
        status = {"/ok": 200, "/missing": 404, "/busy": 429, "/broken": 500}.get(self.path.split("?")[0], 200)
        self.send_response(status)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"{}")

    def log_message(self, *args):
        pass


@app.task(bind=True, name="shop.sync_prices")
@celery_manager.track()
def sync_prices(self, base_url):
    session = requests.Session()
    for path in ("/ok", "/ok", "/ok?page=2", "/busy", "/broken", "/missing"):
        session.get(base_url + path, timeout=5)
    # A call made without an instrumented SDK: record it yourself.
    record_llm_usage("example-model", input_tokens=1200, output_tokens=300, provider="example")
    return "synced"


def main():
    from fastapi.testclient import TestClient

    from celery_manager.api.app import create_app
    from celery_manager.auth.users import create_user, get_user_role

    server = ThreadingHTTPServer(("127.0.0.1", 0), FakeApi)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base_url = f"http://127.0.0.1:{server.server_port}"
    result = sync_prices.apply(args=(base_url,))
    print("task:", result.status, result.result)
    server.shutdown()

    api, sessions = create_app(config)
    with sessions() as session:
        if get_user_role(session, "admin") is None:
            create_user(session, "admin", "admin-password", role="admin")
    client = TestClient(api, base_url="http://127.0.0.1")
    client.post("/api/auth/login", json={"username": "admin", "password": "admin-password"})

    print("\nGET /api/analytics/external?hours=24")
    for row in client.get("/api/analytics/external", params={"hours": 24}).json()["targets"]:
        print(" ", row)
    detail = client.get(f"/api/tasks/{result.id}").json()
    print("\nrun summary:", {k: v for k, v in detail.items() if k in ("external_calls", "llm")})
    usage = client.get("/api/llm/usage", params={"range": "24h"}).json()["totals"]
    print("LLM totals: ", {k: usage[k] for k in ("calls", "input_tokens", "output_tokens", "cost_usd")})


if __name__ == "__main__":
    main()
