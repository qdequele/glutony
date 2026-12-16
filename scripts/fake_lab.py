#!/usr/bin/env python3
"""A stand-in for the Meilisearch Lab (platform contract v2), for scripts/e2e.sh --lab.

    fake_lab.py PORT INSTANCE_ID INSTANCE_SECRET OUT [LLM_PORT]

POST /internal/events          checks X-Lab-Instance-Id, X-Lab-Timestamp (at most
                               300 s off) and X-Lab-Signature
                               (sha256=<hex HMAC-SHA256(secret, "<timestamp>.<body>")>),
                               rejects (400) a batch with an event missing a v2
                               key (a pre-v2 body), stores each event once by id
                               (appended to OUT), answers {"accepted": [ids]}.
GET  /internal/instances/me    this deployment: a hosted glutony engine.
GET  /internal/projects/{id}   every project is active and can spend.
GET  /internal/projects/{id}/ai[?rejected_key_id=]
                               the project's Gateway target: an OpenAI-compatible
                               base_url (http://127.0.0.1:LLM_PORT/v1, a mock the
                               script starts) and the fixed key AI_API_KEY. Only
                               served when LLM_PORT is given, else 404 (no Gateway).
GET  /events                   every stored event, as a JSON array.

The three /internal GETs require Authorization: Bearer <secret> and X-Lab-Instance-Id.
"""

import hashlib
import hmac
import json
import re
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT, INSTANCE_ID, SECRET, OUT = (
    int(sys.argv[1]),
    sys.argv[2],
    sys.argv[3].encode(),
    sys.argv[4],
)
LLM_PORT = int(sys.argv[5]) if len(sys.argv) > 5 else None
# The team's Gateway key, which scripts/e2e.sh expects the mock LLM to be called with.
AI_API_KEY = "e2e-lab-gateway-key"
AI_KEY_ID = "e2e-lab-key-1"
LAB_URL = f"http://127.0.0.1:{PORT}"
MAX_SKEW = 300
EVENTS: dict[str, dict] = {}
PROJECT = re.compile(r"^/internal/projects/([0-9a-f-]{36})$")
PROJECT_AI = re.compile(r"^/internal/projects/([0-9a-f-]{36})/ai$")
# Glutony's tenant is the Lab project: it sends project_id and never account_id.
ENVELOPE_KEYS = ("id", "type", "occurred_at", "project_id", "api_key_id", "product", "data")
# A stand-in team every project belongs to.
TEAM_ID = "00000000-0000-4000-8000-00000000e2e0"


def v2_error(event) -> str | None:
    """Why `event` is not a v2 Lab event, or None."""
    if not isinstance(event, dict):
        return "an event is not an object"
    missing = [k for k in ENVELOPE_KEYS if k not in event]
    if missing:
        return f"event {event.get('id')} lacks {missing}"
    if "account_id" in event:
        return f"event {event['id']} carries account_id: glutony's tenant is the project"
    if not isinstance(event["id"], str):
        return "an event id is not a string"
    data = event["data"]
    if not isinstance(data, dict):
        return f"event {event['id']} has no data object"
    if event["type"] == "usage.recorded":
        missing = [k for k in ("operation", "units") if k not in data]
        if missing:
            return f"usage event {event['id']} lacks data {missing} (pre-v2 body?)"
    return None


class Handler(BaseHTTPRequestHandler):
    def _json(self, status: int, body) -> None:
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _header(self, name: str) -> str:
        """The header, or "" when absent or not ASCII (compare_digest needs ASCII)."""
        value = self.headers.get(name, "")
        return value if value.isascii() else ""

    def _instance_ok(self) -> bool:
        return hmac.compare_digest(self._header("X-Lab-Instance-Id"), INSTANCE_ID)

    def _bearer_ok(self) -> bool:
        expected = "Bearer " + SECRET.decode()
        return self._instance_ok() and hmac.compare_digest(
            self._header("Authorization"), expected
        )

    def _batch_error(self, body: bytes) -> str | None:
        if not self._instance_ok():
            return "unknown instance"
        ts = self._header("X-Lab-Timestamp")
        if not re.fullmatch(r"[0-9]+", ts) or abs(time.time() - int(ts)) > MAX_SKEW:
            return "stale or missing timestamp"
        mac = hmac.new(SECRET, ts.encode() + b"." + body, hashlib.sha256)
        if not hmac.compare_digest(
            self._header("X-Lab-Signature"), "sha256=" + mac.hexdigest()
        ):
            return "bad signature"
        return None

    def do_POST(self):
        length = self._header("Content-Length")
        if not re.fullmatch(r"[0-9]+", length):
            return self._json(400, {"error": "Content-Length required"})
        body = self.rfile.read(int(length))
        if self.path != "/internal/events":
            return self._json(404, {"error": "not found"})
        error = self._batch_error(body)
        if error:
            print(f"rejected a batch: {error}", file=sys.stderr, flush=True)
            return self._json(401, {"error": error})
        try:
            events = json.loads(body)["events"]
            if not isinstance(events, list):
                raise TypeError("events is not a list")
        except (ValueError, KeyError, TypeError) as e:
            return self._json(400, {"error": f"malformed batch: {e}"})
        for event in events:
            error = v2_error(event)
            if error:
                print(f"rejected a batch: {error}", file=sys.stderr, flush=True)
                return self._json(400, {"error": error})
        accepted = []
        for event in events:
            if event["id"] not in EVENTS:
                EVENTS[event["id"]] = event
                with open(OUT, "a") as f:
                    f.write(json.dumps(event) + "\n")
            accepted.append(event["id"])
        self._json(200, {"accepted": accepted})

    def do_GET(self):
        if self.path == "/events":
            return self._json(200, list(EVENTS.values()))
        if not self.path.startswith("/internal/"):
            return self._json(404, {"error": "not found"})
        if not self._bearer_ok():
            return self._json(401, {"error": "unauthorized"})
        path = self.path.split("?", 1)[0]
        if path == "/internal/instances/me":
            return self._json(
                200,
                {
                    "instance_id": INSTANCE_ID,
                    "kind": "hosted",
                    "product": "glutony",
                    "region": "local",
                    "lab_url": LAB_URL,
                },
            )
        m = PROJECT_AI.match(path)
        if m:
            if LLM_PORT is None:
                return self._json(404, {"error": "no gateway"})
            return self._json(
                200,
                {
                    "base_url": f"http://127.0.0.1:{LLM_PORT}/v1",
                    "api_key": AI_API_KEY,
                    "key_id": AI_KEY_ID,
                    "default_model": "e2e-text-model",
                    "vision_model": "e2e-vision-model",
                    "cache_ttl": 30,
                },
            )
        m = PROJECT.match(path)
        if m:
            return self._json(
                200,
                {
                    "project_id": m.group(1),
                    "account_id": TEAM_ID,
                    "active": True,
                    "tier": "free",
                    "limits": {},
                    "balance_micro_usd": 100_000_000,
                    "can_spend": True,
                    "cache_ttl": 30,
                },
            )
        self._json(404, {"error": "not found"})

    def log_message(self, *_):
        pass


ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
