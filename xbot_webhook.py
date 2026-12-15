"""xbot_webhook: stdlib webhook receiver for the X Activity API.

Handles the CRC handshake (GET /webhook?crc_token=...) and event delivery
(POST /webhook) with signature verification. Responds 200 immediately and
processes the event in a background thread so it never misses the 10s limit.

X requires the public webhook URL to be HTTPS on port 443 with no explicit
port, so put this behind Cloudflare Tunnel (or any TLS reverse proxy) and bind
it locally on 127.0.0.1:8443.

Run: python3 xbot_webhook.py [--host 127.0.0.1] [--port 8443]
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import re
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import xbot_approval
import xbot_events
import xbot_rate_limit
import xbot_settings
import xbot_worker

MAX_BODY_BYTES = 1_048_576
SOCKET_TIMEOUT_SECONDS = 15


CRC_TOKEN_RE = re.compile(r"[A-Za-z0-9_-]{48}")


def crc_response(crc_token: str, secret: str) -> str:
    """HMAC a CRC token. X always sends a 48-char URL-safe base64 token."""
    if not secret:
        raise ValueError("missing webhook signing secret")
    if not CRC_TOKEN_RE.fullmatch(crc_token or ""):
        raise ValueError("invalid crc_token: expected 48 URL-safe base64 characters")
    digest = hmac.new(secret.encode("utf-8"), crc_token.encode("utf-8"), hashlib.sha256).digest()
    return "sha256=" + base64.b64encode(digest).decode("ascii")


def verify_signature(raw_body: bytes, header_value: str, secret: str) -> bool:
    if not isinstance(header_value, str) or not header_value or not secret:
        return False
    candidate = header_value.strip()
    if not candidate or not candidate.isascii():
        return False
    expected = "sha256=" + base64.b64encode(
        hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).digest()
    ).decode("ascii")
    return hmac.compare_digest(expected, candidate)


def _signing_secrets():
    """OAuth 2.0 client secret (preferred) and OAuth 1.0 consumer secret."""
    return (
        os.environ.get("XBOT_WEBHOOK_SECRET", ""),
        os.environ.get("XBOT_CONSUMER_SECRET", ""),
    )


def _signature_for(headers, oauth2_secret, legacy_secret):
    sig2 = headers.get("X-Twitter-Webhooks-Signature-OAuth2")
    if sig2:
        return oauth2_secret, sig2
    sig1 = headers.get("X-Twitter-Webhooks-Signature")
    if sig1:
        return legacy_secret, sig1
    return "", ""


def crc_answer(query, headers):
    """Validate a CRC request before signing it.

    X signs `crc_token=<token>&nonce=<nonce>` with the same headers it uses for
    event deliveries. Signing an arbitrary token would let anyone who knows the
    webhook URL forge a signed event, so anything that fails validation gets
    400/401 and no signature.
    """
    token = query.get("crc_token", "")
    nonce = query.get("nonce", "")
    if not CRC_TOKEN_RE.fullmatch(token or ""):
        return 400, {"error": "invalid crc_token"}
    oauth2_secret, legacy_secret = _signing_secrets()
    secret, signature = _signature_for(headers, oauth2_secret, legacy_secret)
    message = f"crc_token={token}&nonce={nonce}".encode("utf-8")
    if not (secret and signature) or not verify_signature(message, signature, secret):
        return 401, {"error": "invalid signature"}
    return 200, {"response_token": crc_response(token, secret)}


@xbot_rate_limit.scoped_profile_kwarg("profile_home")
def _process(event, settings=None, profile_home=None):
    try:
        if profile_home is None:
            profile_home = xbot_settings.default_profile_home()
        if settings is None:
            settings = xbot_settings.load_profile_config_settings(profile_home)
        cfg = xbot_worker.load_config(profile_home=profile_home)
        norm = xbot_events.normalize_event(event)
        result = xbot_events.handle_event(
            norm,
            cfg,
            bot_username=os.environ.get("XBOT_BOT_USERNAME", ""),
            settings=settings,
            profile_home=profile_home,
        )
        print(json.dumps({"event_type": norm["event_type"], "result": result}, ensure_ascii=False), flush=True)
    except Exception as exc:  # noqa: BLE001 - a webhook worker must not die silently
        print(
            json.dumps({"process_error": xbot_approval.safe_error(exc)}),
            file=sys.stderr,
            flush=True,
        )


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):  # keep the log quiet
        return

    def _json(self, code, payload):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        url = urlparse(self.path)
        if url.path.rstrip("/") != "/webhook":
            self._json(404, {"error": "not found"})
            return
        query = parse_qs(url.query)
        status, payload = crc_answer(
            {
                "crc_token": (query.get("crc_token") or [""])[0],
                "nonce": (query.get("nonce") or [""])[0],
            },
            self.headers,
        )
        self._json(status, payload)

    def do_POST(self):
        if urlparse(self.path).path.rstrip("/") != "/webhook":
            self._json(404, {"error": "not found"})
            return
        raw_length = self.headers.get("Content-Length")
        if raw_length is None:
            self._json(400, {"error": "missing Content-Length"})
            return
        try:
            length = int(str(raw_length).strip())
        except ValueError:
            self._json(400, {"error": "invalid Content-Length"})
            return
        if length < 0:
            self._json(400, {"error": "invalid Content-Length"})
            return
        if length > MAX_BODY_BYTES:
            self._json(413, {"error": "request body too large"})
            return
        try:
            self.connection.settimeout(SOCKET_TIMEOUT_SECONDS)
        except Exception:
            pass
        raw = self.rfile.read(length) if length else b""
        if len(raw) != length:
            self._json(400, {"error": "incomplete request body"})
            return
        oauth2_secret, legacy_secret = _signing_secrets()
        secret, signature = _signature_for(self.headers, oauth2_secret, legacy_secret)
        if not verify_signature(raw, signature, secret):
            self._json(401, {"error": "bad signature"})
            return
        # Acknowledge immediately, then process off-thread.
        self._json(200, {"ok": True})
        try:
            event = json.loads(raw.decode("utf-8"))
        except ValueError:
            return
        threading.Thread(target=_process, args=(event,), daemon=True).start()


def serve(host=None, port=None):
    host = host or os.environ.get("XBOT_WEBHOOK_HOST", "127.0.0.1")
    port = int(port or os.environ.get("XBOT_WEBHOOK_PORT", "8443"))
    server = ThreadingHTTPServer((host, port), Handler)
    print(json.dumps({"webhook_listening": f"http://{host}:{port}/webhook"}), flush=True)
    server.serve_forever()


def main(argv=None):
    argv = argv if argv is not None else sys.argv[1:]
    host = argv[argv.index("--host") + 1] if "--host" in argv else None
    port = argv[argv.index("--port") + 1] if "--port" in argv else None
    serve(host=host, port=port)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
