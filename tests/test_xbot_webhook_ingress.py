"""Fail-first contract tests for the stateless webhook ingress (#33).

Offline, deterministic tests: temporary profile directories, injected env,
loopback HTTP servers on ephemeral ports, stdlib unittest only.  The receiver
must authenticate the raw request (CRC or OAuth2/legacy HMAC-SHA256) and
durably enqueue via #29 ``xbot_ingress`` into the #30 ``xbot.sqlite3`` ledger
before answering 200.
"""
from __future__ import annotations

import base64
import concurrent.futures
import contextlib
import hashlib
import hmac
import io
import json
import logging
import os
import select
import socket
import sqlite3
import sys
import tempfile
import threading
import time
import types
import unittest
from http.server import ThreadingHTTPServer
from unittest import mock
from urllib.parse import quote

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_activity  # noqa: E402
import xbot_approval  # noqa: E402
import xbot_events  # noqa: E402
import xbot_webhook  # noqa: E402
import xbot_worker  # noqa: E402
import xbot_xapi  # noqa: E402

try:
    import xbot_ingress  # noqa: E402
except Exception as exc:  # pragma: no cover - fail-first before #29 lands
    xbot_ingress = None
    _INGRESS_IMPORT_ERROR = exc
else:
    _INGRESS_IMPORT_ERROR = None

try:
    import xbot_store  # noqa: E402
except Exception as exc:  # pragma: no cover - fail-first before #30 lands
    xbot_store = None
    _STORE_IMPORT_ERROR = exc
else:
    _STORE_IMPORT_ERROR = None


TOKEN = "A" * 48
TOKEN2 = "B" * 48
NONCE = "nonce-1234567890"
CLIENT_SECRET = "client-secret-SENTINEL-webtest-0001"
CONSUMER_SECRET = "consumer-secret-SENTINEL-webtest-0002"
WEBHOOK_SECRET = "webhook-secret-SENTINEL-webtest-0003"
BEARER_SECRET = "bearer-token-SENTINEL-webtest-0004"
USER_SECRET = "user-token-SENTINEL-webtest-0005"
OAUTH2_HEADER = "X-Twitter-Webhooks-Signature-OAuth2"
LEGACY_HEADER = "X-Twitter-Webhooks-Signature"
TWEET_TEXT_SENTINEL = "UNTRUSTED-TWEET-SENTINEL-DO-NOT-LOG"

EVT1 = "11111111-1111-4111-8111-111111111111"
EVT2 = "22222222-2222-4222-8222-222222222222"
EVT3 = "33333333-3333-4333-8333-333333333333"
EVT4 = "44444444-4444-4444-8444-444444444444"
TWEET1 = "1234567890123456789"
TWEET2 = "1234567890123456790"
AUTHOR_ID = "42"
AUTHOR_NAME = "alice"

# Known HMAC-SHA256 vectors (X signature format sha256=<base64>).
CRC_TOKEN_VECTOR = "sha256=q1kbtYBOLq8I4lHMXGsUzOMP+ZRMWEUvdhdUSv3BoPw="
CRC_MESSAGE_VECTOR = "sha256=icK6nVxG/tHMn9aRFvBR1/97bbTwAlL6yH204K9OTfc="
BODY_VECTOR = "sha256=Vj7arPCcnwo5CgajeOhoEcpgHParhvP6ALEYTF8y1RM="


def _sig(data: bytes, secret: str) -> str:
    digest = hmac.new(secret.encode("utf-8"), data, hashlib.sha256).digest()
    return "sha256=" + base64.b64encode(digest).decode("ascii")


def _message(token=TOKEN, nonce=NONCE) -> bytes:
    return f"crc_token={token}&nonce={nonce}".encode("utf-8")


def _event(
    event_type="post.mention.create",
    *,
    event_uuid=EVT1,
    tweet_id=TWEET1,
    author_id=AUTHOR_ID,
    author_name=AUTHOR_NAME,
    text="hello @bot",
) -> dict:
    return {
        "data": {
            "event_type": event_type,
            "event_uuid": event_uuid,
            "filter": {"user_id": "999"},
            "payload": {
                "id": str(tweet_id),
                "author_id": str(author_id),
                "text": text,
                "conversation_id": str(tweet_id),
            },
            "includes": {
                "users": [{"id": str(author_id), "username": author_name}],
                "tweets": [],
                "media": [],
            },
        }
    }


def _json_bytes(obj) -> bytes:
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


class Response:
    __slots__ = ("status", "headers", "body", "raw", "head")

    def __init__(self, status, headers, body, raw, head=b""):
        self.status = status
        self.headers = headers
        self.body = body
        self.raw = raw
        self.head = head

    def json(self):
        return json.loads(self.body.decode("utf-8") or "{}")


def _read_response(sock: socket.socket, timeout: float = 3.0) -> Response:
    sock.settimeout(timeout)
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = sock.recv(65536)
        if not chunk:
            break
        buf += chunk
    if b"\r\n\r\n" not in buf:
        return Response(None, {}, b"", buf)
    head, rest = buf.split(b"\r\n\r\n", 1)
    lines = head.split(b"\r\n")
    status = None
    parts = lines[0].split()
    if len(parts) >= 2 and parts[1].isdigit():
        status = int(parts[1])
    headers = {}
    for line in lines[1:]:
        if b":" in line:
            key, value = line.split(b":", 1)
            headers[key.decode("latin1").strip().lower()] = value.decode("latin1").strip()
    if status == 100:
        # An interim response must be surfaced, not treated as a final refusal.
        return Response(100, headers, b"", buf)
    content_length = headers.get("content-length")
    if content_length is not None:
        try:
            need = max(0, int(content_length))
        except ValueError:
            need = 0
        while len(rest) < need:
            chunk = sock.recv(65536)
            if not chunk:
                break
            rest += chunk
        body = rest[:need]
    else:
        while True:
            try:
                chunk = sock.recv(65536)
            except socket.timeout:
                break
            if not chunk:
                break
            rest += chunk
        body = rest
    return Response(status, headers, body, head + b"\r\n\r\n" + rest, head)


class _Server:
    def __init__(self, server, host, port):
        self.server = server
        self.host = host
        self.port = port

    @property
    def state_dir(self):
        return None

    def send_raw(self, raw: bytes, *, timeout: float = 4.0) -> Response:
        sock = socket.create_connection((self.host, self.port), timeout=timeout)
        try:
            sock.settimeout(timeout)
            sock.sendall(raw)
            return _read_response(sock, timeout=timeout)
        except (OSError, socket.timeout):
            return Response(None, {}, b"", b"")
        finally:
            with contextlib.suppress(Exception):
                sock.close()

    def open_raw(self, raw: bytes, *, timeout: float = 4.0) -> socket.socket:
        sock = socket.create_connection((self.host, self.port), timeout=timeout)
        sock.settimeout(timeout)
        sock.sendall(raw)
        return sock


def _raw(method, target, headers=None, body=b"", *, version="HTTP/1.1"):
    lines = [f"{method} {target} {version}", "Host: 127.0.0.1"]
    for key, value in (headers or {}).items():
        if isinstance(value, (list, tuple)):
            for item in value:
                lines.append(f"{key}: {item}")
        else:
            lines.append(f"{key}: {value}")
    raw = ("\r\n".join(lines) + "\r\n\r\n").encode("latin1")
    return raw + (body or b"")


def _build_server(profile_home: str):
    for name in ("create_server", "make_server", "build_server", "new_server"):
        factory = getattr(xbot_webhook, name, None)
        if not callable(factory):
            continue
        attempts = (
            {"host": "127.0.0.1", "port": 0, "profile_home": profile_home},
            {"host": "127.0.0.1", "port": 0},
            ("127.0.0.1", 0),
        )
        for args in attempts:
            try:
                if isinstance(args, dict):
                    server = factory(**args)
                else:
                    server = factory(*args)
                if server is not None:
                    return server
            except TypeError:
                continue
    server_cls = getattr(xbot_webhook, "WebhookHTTPServer", None) or getattr(
        xbot_webhook, "ThreadingHTTPServer", ThreadingHTTPServer
    )
    return server_cls(("127.0.0.1", 0), xbot_webhook.Handler)


class _LogCapture(logging.Handler):
    def __init__(self):
        super().__init__(level=logging.DEBUG)
        self.records = []

    def emit(self, record):
        try:
            self.records.append(self.format(record))
        except Exception:
            self.records.append(str(record.msg))


class WebhookTestBase(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.profile_home = os.path.realpath(self._td.name)
        self._saved_env = {
            key: os.environ[key]
            for key in list(os.environ)
            if key.startswith("XBOT_") or key == "HERMES_HOME"
        }
        for key in list(self._saved_env):
            os.environ.pop(key, None)
        self._env = mock.patch.dict(
            os.environ,
            {
                "HERMES_HOME": self.profile_home,
                "XBOT_CLIENT_SECRET": CLIENT_SECRET,
                "XBOT_CONSUMER_SECRET": CONSUMER_SECRET,
                "XBOT_APP_BEARER_TOKEN": BEARER_SECRET,
                "XBOT_USER_ACCESS_TOKEN": USER_SECRET,
                "XBOT_DRY_RUN": "1",
                "XBOT_ALLOWLIST": AUTHOR_NAME,
                "XBOT_BOT_USERNAME": "testbot",
            },
            clear=False,
        )
        self._env.start()

    def tearDown(self):
        self._env.stop()
        for key in list(os.environ):
            if key.startswith("XBOT_") or key == "HERMES_HOME":
                os.environ.pop(key, None)
        os.environ.update(self._saved_env)
        self._td.cleanup()

    # ── environment / dependencies ──────────────────────────────────────────
    def _require_ingress(self):
        if xbot_ingress is None:
            self.fail(f"xbot_ingress.py is not implemented yet (fail-first): {_INGRESS_IMPORT_ERROR!r}")
        return xbot_ingress

    def _require_store(self):
        if xbot_store is None:
            self.fail(f"xbot_store.py is not implemented yet (fail-first): {_STORE_IMPORT_ERROR!r}")
        return xbot_store

    def _state_dir(self) -> str:
        return os.path.join(self.profile_home, "xbot")

    def _db_path(self) -> str:
        return os.path.join(self._state_dir(), "xbot.sqlite3")

    def _ensure_store(self):
        self._require_store()
        return xbot_store.open_store(profile_home=self.profile_home)

    def _connect_db(self):
        path = self._db_path()
        if not os.path.exists(path):
            return None
        conn = sqlite3.connect(path)
        conn.row_factory = sqlite3.Row
        return conn

    def _table_exists(self, table: str) -> bool:
        conn = self._connect_db()
        if conn is None:
            return False
        try:
            row = conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name=?", (table,)
            ).fetchone()
            return row is not None
        finally:
            conn.close()

    def _rows(self, table: str):
        conn = self._connect_db()
        if conn is None:
            return []
        try:
            if conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name=?", (table,)
            ).fetchone() is None:
                return []
            return [dict(row) for row in conn.execute(f"SELECT * FROM {table}").fetchall()]
        finally:
            conn.close()

    def _audit_rows(self):
        rows = []
        conn = self._connect_db()
        if conn is None:
            return rows
        try:
            names = [
                str(row[0])
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE '%audit%'"
                ).fetchall()
            ]
            for name in names:
                try:
                    for row in conn.execute(f"SELECT * FROM {name}").fetchall():
                        rows.append(dict(row))
                except sqlite3.Error:
                    continue
        finally:
            conn.close()
        return rows

    def _audit_count(self) -> int:
        return len(self._audit_rows())

    # ── server contexts ─────────────────────────────────────────────────────
    @contextlib.contextmanager
    def _server(self):
        server = _build_server(self.profile_home)
        with contextlib.suppress(Exception):
            server.daemon_threads = True
        with contextlib.suppress(Exception):
            server.request_queue_size = 128
        thread = threading.Thread(
            target=server.serve_forever,
            kwargs={"poll_interval": 0.02},
            name="xbot-webhook-test-server",
            daemon=True,
        )
        thread.start()
        host, port = server.server_address[:2]
        harness = _Server(server, host, port)
        try:
            yield harness
        finally:
            with contextlib.suppress(Exception):
                server.shutdown()
            with contextlib.suppress(Exception):
                server.server_close()
            thread.join(timeout=5)

    # ── request builders ───────────────────────────────────────────────────
    def _crc_path(self, token=TOKEN, nonce=NONCE, extra=""):
        path = f"/webhook?crc_token={token}&nonce={nonce}"
        return path + extra

    def _crc_headers(self, token=TOKEN, nonce=NONCE, *, secret=None, header=OAUTH2_HEADER,
                     signature=None, extra_headers=None):
        if secret is None:
            secret = CLIENT_SECRET if header == OAUTH2_HEADER else CONSUMER_SECRET
        headers = {"Connection": "close"}
        if signature is False:
            pass
        elif signature is not None:
            headers[header] = signature
        elif secret is not False:
            headers[header] = _sig(_message(token, nonce), secret)
        if extra_headers:
            headers.update(extra_headers)
        return headers

    def _crc(self, server, token=TOKEN, nonce=NONCE, *, secret=None, header=OAUTH2_HEADER,
             signature=None, extra_headers=None, path=None, method="GET", body=b"",
             response_headers=None):
        headers = self._crc_headers(
            token,
            nonce,
            secret=secret,
            header=header,
            signature=signature,
            extra_headers=extra_headers,
        )
        if response_headers:
            headers.update(response_headers)
        if body:
            headers.setdefault("Content-Length", str(len(body)))
        raw = _raw(method, path or self._crc_path(token, nonce), headers, body)
        return server.send_raw(raw, timeout=4.0)

    def _post_headers(self, body: bytes, *, secret=None, header=OAUTH2_HEADER,
                      signature=None, extra_headers=None):
        if secret is None and signature is None:
            secret = CLIENT_SECRET if header == OAUTH2_HEADER else CONSUMER_SECRET
        headers = {
            "Connection": "close",
            "Content-Type": "application/json",
            "Content-Length": str(len(body)),
        }
        if signature is False:
            pass
        elif signature is not None:
            headers[header] = signature
        elif secret is not False:
            headers[header] = _sig(body, secret)
        if extra_headers:
            headers.update(extra_headers)
        return headers

    def _post(self, server, body: bytes, *, secret=None, header=OAUTH2_HEADER,
              signature=None, extra_headers=None, target="/webhook", method="POST",
              timeout=4.0):
        headers = self._post_headers(
            body,
            secret=secret,
            header=header,
            signature=signature,
            extra_headers=extra_headers,
        )
        raw = _raw(method, target, headers, body)
        return server.send_raw(raw, timeout=timeout)

    def _post_event(self, server, event, **kwargs):
        return self._post(server, _json_bytes(event), **kwargs)

    # ── enqueue spies ──────────────────────────────────────────────────────
    @contextlib.contextmanager
    def _spy_enqueue(self, side_effect=None, return_value=None):
        ingress = self._require_ingress()
        mock_obj = mock.MagicMock(name="enqueue_activity_event")
        if side_effect is not None:
            mock_obj.side_effect = side_effect
        if return_value is not None:
            mock_obj.return_value = return_value
        patched = set()
        targets = [(ingress, "enqueue_activity_event")]
        if hasattr(xbot_webhook, "enqueue_activity_event"):
            targets.append((xbot_webhook, "enqueue_activity_event"))
        with contextlib.ExitStack() as stack:
            for target, attr in targets:
                marker = (id(target), attr)
                if marker in patched:
                    continue
                patched.add(marker)
                stack.enter_context(mock.patch.object(target, attr, new=mock_obj))
            yield mock_obj

    def _enqueue_kwargs(self, call):
        args, kwargs = call
        out = dict(kwargs)
        if "event" not in out and args:
            out["event"] = args[0]
        return out


class PureHmacTest(unittest.TestCase):
    def test_crc_response_known_vector_and_token_validation(self):
        self.assertEqual(xbot_webhook.crc_response(TOKEN, "topsecret"), CRC_TOKEN_VECTOR)
        for bad in ("", "abc", "A" * 47, "A" * 49, "A" * 47 + "+", "A" * 47 + "/", "A" * 47 + "\n"):
            with self.assertRaises(ValueError):
                xbot_webhook.crc_response(bad, "topsecret")
        with self.assertRaises(ValueError):
            xbot_webhook.crc_response(TOKEN, "")

    def test_crc_message_known_vector(self):
        self.assertEqual(_sig(_message(TOKEN, "n1"), "client_secret"), CRC_MESSAGE_VECTOR)

    def test_verify_signature_known_vector_and_raw_bytes(self):
        body = b'{"data":{"event_type":"post.mention.create"}}'
        self.assertEqual(_sig(body, "client_secret"), BODY_VECTOR)
        self.assertTrue(xbot_webhook.verify_signature(body, BODY_VECTOR, "client_secret"))
        self.assertFalse(xbot_webhook.verify_signature(body + b" ", BODY_VECTOR, "client_secret"))
        self.assertFalse(xbot_webhook.verify_signature(body, BODY_VECTOR, "wrong"))
        self.assertFalse(xbot_webhook.verify_signature(body, "", "client_secret"))
        self.assertFalse(xbot_webhook.verify_signature(body, BODY_VECTOR, ""))
        self.assertFalse(xbot_webhook.verify_signature(body, "sha256=\xe9", "client_secret"))

    def test_verify_signature_uses_raw_bytes_not_reencoded_json(self):
        raw = b'{ "data" : { "event_type" : "post.mention.create" } }'
        compact = b'{"data":{"event_type":"post.mention.create"}}'
        self.assertTrue(xbot_webhook.verify_signature(raw, _sig(raw, CLIENT_SECRET), CLIENT_SECRET))
        self.assertFalse(xbot_webhook.verify_signature(raw, _sig(compact, CLIENT_SECRET), CLIENT_SECRET))


class CrcHttpTest(WebhookTestBase):
    def test_valid_oauth2_crc_returns_exact_hmac_and_no_secrets(self):
        with self._server() as srv:
            resp = self._crc(srv, TOKEN, "nonce-1")
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.json(), {"response_token": _sig(TOKEN.encode(), CLIENT_SECRET)})
        text = resp.raw.decode("latin1")
        for secret in (CLIENT_SECRET, CONSUMER_SECRET, BEARER_SECRET, USER_SECRET):
            self.assertNotIn(secret, text)
        self.assertNotIn(TOKEN, text)

    def test_webhook_secret_is_preferred_over_client_secret(self):
        with mock.patch.dict(os.environ, {"XBOT_WEBHOOK_SECRET": WEBHOOK_SECRET}, clear=False):
            with self._server() as srv:
                ok = self._crc(srv, TOKEN, "n-override", secret=WEBHOOK_SECRET)
                stale = self._crc(srv, TOKEN, "n-override", secret=CLIENT_SECRET)
        self.assertEqual(ok.status, 200)
        self.assertEqual(
            ok.json()["response_token"],
            _sig(TOKEN.encode(), WEBHOOK_SECRET),
        )
        self.assertEqual(stale.status, 401)
        self.assertNotIn("response_token", stale.json())

    def test_oauth2_header_presence_wins_and_never_downgrades(self):
        with self._server() as srv:
            with mock.patch.object(
                xbot_webhook, "crc_response", side_effect=AssertionError("must not sign")
            ) as crc_response:
                bad_oauth2_valid_legacy = self._crc(
                    srv,
                    TOKEN,
                    "n1",
                    signature="sha256=wrong",
                    extra_headers={
                        LEGACY_HEADER: _sig(_message(TOKEN, "n1"), CONSUMER_SECRET)
                    },
                )
                empty_oauth2_valid_legacy = self._crc(
                    srv,
                    TOKEN,
                    "n1",
                    signature="",
                    extra_headers={
                        LEGACY_HEADER: _sig(_message(TOKEN, "n1"), CONSUMER_SECRET)
                    },
                )
                dup_oauth2 = self._crc(
                    srv,
                    TOKEN,
                    "n1",
                    extra_headers={
                        OAUTH2_HEADER: [
                            _sig(_message(TOKEN, "n1"), CLIENT_SECRET),
                            _sig(_message(TOKEN, "n1"), CONSUMER_SECRET),
                        ],
                        LEGACY_HEADER: _sig(_message(TOKEN, "n1"), CONSUMER_SECRET),
                    },
                )
                dup_legacy = self._crc(
                    srv,
                    TOKEN,
                    "n1",
                    extra_headers={
                        OAUTH2_HEADER: _sig(_message(TOKEN, "n1"), CLIENT_SECRET),
                        LEGACY_HEADER: [
                            _sig(_message(TOKEN, "n1"), CONSUMER_SECRET),
                            _sig(_message(TOKEN, "n1"), CONSUMER_SECRET),
                        ],
                    },
                )
            for response in (
                bad_oauth2_valid_legacy,
                empty_oauth2_valid_legacy,
                dup_oauth2,
                dup_legacy,
            ):
                self.assertGreaterEqual(response.status or 0, 400, response.raw)
                self.assertNotIn(b"response_token", response.body)
            crc_response.assert_not_called()

            # Presence wins when both headers are valid: OAuth2/client is used.
            both_valid = self._crc(
                srv,
                TOKEN,
                "n-both",
                extra_headers={
                    LEGACY_HEADER: _sig(_message(TOKEN, "n-both"), CONSUMER_SECRET)
                },
            )
        self.assertEqual(both_valid.status, 200)
        self.assertEqual(
            both_valid.json()["response_token"],
            _sig(TOKEN.encode(), CLIENT_SECRET),
        )

    def test_legacy_header_only_uses_consumer_secret(self):
        with self._server() as srv:
            ok = self._crc(srv, TOKEN, "n-legacy", header=LEGACY_HEADER)
            wrong = self._crc(srv, TOKEN, "n-legacy", header=LEGACY_HEADER, secret=CLIENT_SECRET)
        self.assertEqual(ok.status, 200)
        self.assertEqual(
            ok.json()["response_token"],
            _sig(TOKEN.encode(), CONSUMER_SECRET),
        )
        self.assertEqual(wrong.status, 401)

    def test_empty_and_duplicate_signature_headers_reject_without_signing(self):
        # Sent separately through raw HTTP to exercise duplicate header parsing.
        with self._server() as srv:
            with mock.patch.object(
                xbot_webhook, "crc_response", side_effect=AssertionError("must not sign")
            ) as crc_response:
                empty_legacy_only = srv.send_raw(
                    _raw(
                        "GET",
                        self._crc_path(TOKEN, "n-dup"),
                        {
                            "Connection": "close",
                            LEGACY_HEADER: "",
                        },
                    )
                )
                duplicate_both_valid = srv.send_raw(
                    (
                        f"GET {self._crc_path(TOKEN, 'n-dup')} HTTP/1.1\r\n"
                        "Host: 127.0.0.1\r\n"
                        "Connection: close\r\n"
                        f"{OAUTH2_HEADER}: {_sig(_message(TOKEN, 'n-dup'), CLIENT_SECRET)}\r\n"
                        f"{OAUTH2_HEADER}: {_sig(_message(TOKEN, 'n-dup'), CLIENT_SECRET)}\r\n"
                        "\r\n"
                    ).encode("latin1")
                )
            for response in (empty_legacy_only, duplicate_both_valid):
                self.assertGreaterEqual(response.status or 0, 400, response.raw)
                self.assertNotIn(b"response_token", response.body)
            crc_response.assert_not_called()

    def test_bearer_user_tokens_never_used_as_hmac_secrets(self):
        env = {
            "XBOT_CLIENT_SECRET": "",
            "XBOT_CONSUMER_SECRET": "",
            "XBOT_WEBHOOK_SECRET": "",
            "XBOT_APP_BEARER_TOKEN": BEARER_SECRET,
            "XBOT_USER_ACCESS_TOKEN": USER_SECRET,
        }
        with mock.patch.dict(os.environ, env, clear=False):
            with self._server() as srv:
                with mock.patch.object(
                    xbot_webhook, "crc_response", side_effect=AssertionError("must not sign")
                ) as crc_response:
                    bearer = self._crc(srv, TOKEN, "n-bearer", secret=BEARER_SECRET)
                    user = self._crc(
                        srv,
                        TOKEN,
                        "n-user",
                        header=LEGACY_HEADER,
                        secret=USER_SECRET,
                    )
        for response in (bearer, user):
            self.assertGreaterEqual(response.status or 0, 400, response.raw)
            self.assertNotIn(b"response_token", response.body)
        crc_response.assert_not_called()

    def test_bad_query_token_nonce_missing_signature_reject_without_signing(self):
        cases = [
            # token invalid formats (short, long, control, URL-unsafe)
            ("/webhook?crc_token=abc123&nonce=n1", _sig(b"crc_token=abc123&nonce=n1", CLIENT_SECRET)),
            ("/webhook?crc_token=" + "A" * 47 + "&nonce=n1", _sig(("crc_token=" + "A" * 47 + "&nonce=n1").encode(), CLIENT_SECRET)),
            ("/webhook?crc_token=" + "A" * 49 + "&nonce=n1", _sig(("crc_token=" + "A" * 49 + "&nonce=n1").encode(), CLIENT_SECRET)),
            ("/webhook?crc_token=" + "A" * 48 + "%0A&nonce=n1", _sig(("crc_token=" + "A" * 48 + "%0A&nonce=n1").encode(), CLIENT_SECRET)),
            # missing nonce, duplicate params, extra params, missing query
            (f"/webhook?crc_token={TOKEN}", _sig(f"crc_token={TOKEN}&nonce=".encode(), CLIENT_SECRET)),
            (
                f"/webhook?crc_token={TOKEN}&crc_token={TOKEN}&nonce=n1",
                _sig(_message(TOKEN, "n1"), CLIENT_SECRET),
            ),
            (
                f"/webhook?crc_token={TOKEN}&nonce=n1&nonce=n2",
                _sig(_message(TOKEN, "n1"), CLIENT_SECRET),
            ),
            (
                f"/webhook?crc_token={TOKEN}&nonce=n1&extra=1",
                _sig(_message(TOKEN, "n1"), CLIENT_SECRET),
            ),
            ("/webhook", _sig(b"", CLIENT_SECRET)),
            # nonce control / oversized
            (f"/webhook?crc_token={TOKEN}&nonce=n%00x", _sig(f"crc_token={TOKEN}&nonce=n%00x".encode(), CLIENT_SECRET)),
            (
                f"/webhook?crc_token={TOKEN}&nonce=" + "n" * 5000,
                _sig((f"crc_token={TOKEN}&nonce=" + "n" * 5000).encode(), CLIENT_SECRET),
            ),
            # wrong-input signatures: missing, token-only, swapped order, wrong secret, non-ascii
            (f"/webhook?crc_token={TOKEN}&nonce=n1", False),
            (f"/webhook?crc_token={TOKEN}&nonce=n1", _sig(f"crc_token={TOKEN}".encode(), CLIENT_SECRET)),
            (f"/webhook?crc_token={TOKEN}&nonce=n1", _sig(f"nonce=n1&crc_token={TOKEN}".encode(), CLIENT_SECRET)),
            (f"/webhook?crc_token={TOKEN}&nonce=n1", _sig(_message(TOKEN, "n1"), "wrong-secret")),
            (f"/webhook?crc_token={TOKEN}&nonce=n1", "sha256=\xe9"),
        ]
        with self._server() as srv:
            with mock.patch.object(
                xbot_webhook, "crc_response", side_effect=AssertionError("must not sign")
            ) as crc_response:
                responses = []
                for path, signature in cases:
                    headers = {"Connection": "close"}
                    if signature is not False:
                        headers[OAUTH2_HEADER] = signature
                    responses.append(srv.send_raw(_raw("GET", path, headers), timeout=4.0))
                # GET with a body must also be rejected.
                get_body = srv.send_raw(
                    _raw(
                        "GET",
                        self._crc_path(TOKEN, "n1"),
                        {
                            "Connection": "close",
                            "Content-Length": "1",
                            OAUTH2_HEADER: _sig(_message(TOKEN, "n1"), CLIENT_SECRET),
                        },
                        b"x",
                    )
                )
            for response in responses + [get_body]:
                self.assertGreaterEqual(response.status or 0, 400, response.raw)
                self.assertNotIn(b"response_token", response.body)
            crc_response.assert_not_called()

    def test_crc_requires_exact_webhook_path_and_rejects_other_methods(self):
        with self._server() as srv:
            with mock.patch.object(
                xbot_webhook, "crc_response", side_effect=AssertionError("must not sign")
            ) as crc_response:
                trailing = srv.send_raw(
                    _raw(
                        "GET",
                        f"/webhook/?crc_token={TOKEN}&nonce=n1",
                        {"Connection": "close", OAUTH2_HEADER: _sig(_message(TOKEN, "n1"), CLIENT_SECRET)},
                    )
                )
                other = srv.send_raw(
                    _raw(
                        "GET",
                        f"/other?crc_token={TOKEN}&nonce=n1",
                        {"Connection": "close", OAUTH2_HEADER: _sig(_message(TOKEN, "n1"), CLIENT_SECRET)},
                    )
                )
            self.assertEqual(trailing.status, 404)
            self.assertEqual(other.status, 404)
            for method in ("PUT", "DELETE", "PATCH"):
                resp = srv.send_raw(_raw(method, "/webhook", {"Connection": "close", "Content-Length": "0"}))
                self.assertEqual(resp.status, 405, (method, resp.raw))
            crc_response.assert_not_called()


class PostSignatureAndEnvelopeTest(WebhookTestBase):
    def test_raw_body_hmac_verified_before_json_and_never_reserialized(self):
        event = _event()
        raw = json.dumps(event, indent=2).encode("utf-8")
        compact = _json_bytes(event)
        with self._server() as srv:
            with self._spy_enqueue(return_value={"status": "enqueued", "queue_id": "q1"}) as enqueue:
                good = self._post(srv, raw, signature=_sig(raw, CLIENT_SECRET))
                reencoded = self._post(srv, raw, signature=_sig(compact, CLIENT_SECRET))
                bad_sig_bad_json = self._post(srv, b"{not json", signature="sha256=bad")
                good_sig_bad_json = self._post(srv, b"{not json", signature=_sig(b"{not json", CLIENT_SECRET))
                legacy_sig = self._post(
                    srv,
                    compact,
                    header=LEGACY_HEADER,
                    signature=_sig(compact, CONSUMER_SECRET),
                )
        self.assertEqual(good.status, 200, good.raw)
        self.assertEqual(reencoded.status, 401, reencoded.raw)
        self.assertEqual(bad_sig_bad_json.status, 401, bad_sig_bad_json.raw)
        self.assertEqual(good_sig_bad_json.status, 400, good_sig_bad_json.raw)
        self.assertEqual(legacy_sig.status, 200, legacy_sig.raw)
        self.assertEqual(enqueue.call_count, 2)

    def test_oauth2_post_presence_wins_no_downgrade(self):
        body = _json_bytes(_event(event_uuid=EVT1))
        with self._server() as srv:
            with self._spy_enqueue(return_value={"status": "enqueued", "queue_id": "q1"}) as enqueue:
                bad_oauth2_valid_legacy = self._post(
                    srv,
                    body,
                    signature="sha256=bad",
                    extra_headers={LEGACY_HEADER: _sig(body, CONSUMER_SECRET)},
                )
                empty_oauth2_valid_legacy = self._post(
                    srv,
                    body,
                    signature="",
                    extra_headers={LEGACY_HEADER: _sig(body, CONSUMER_SECRET)},
                )
                duplicate_oauth2 = self._post(
                    srv,
                    body,
                    extra_headers={
                        OAUTH2_HEADER: [_sig(body, CLIENT_SECRET), _sig(body, CLIENT_SECRET)],
                        LEGACY_HEADER: _sig(body, CONSUMER_SECRET),
                    },
                )
        for response in (bad_oauth2_valid_legacy, empty_oauth2_valid_legacy, duplicate_oauth2):
            self.assertGreaterEqual(response.status or 0, 400, response.raw)
        enqueue.assert_not_called()

    def test_bearer_user_tokens_rejected_for_post_signature(self):
        body = _json_bytes(_event())
        env = {
            "XBOT_CLIENT_SECRET": "",
            "XBOT_CONSUMER_SECRET": "",
            "XBOT_WEBHOOK_SECRET": "",
            "XBOT_APP_BEARER_TOKEN": BEARER_SECRET,
            "XBOT_USER_ACCESS_TOKEN": USER_SECRET,
        }
        with mock.patch.dict(os.environ, env, clear=False):
            with self._server() as srv:
                with self._spy_enqueue() as enqueue:
                    b = self._post(srv, body, secret=BEARER_SECRET)
                    u = self._post(srv, body, header=LEGACY_HEADER, secret=USER_SECRET)
        self.assertGreaterEqual(b.status or 0, 400)
        self.assertGreaterEqual(u.status or 0, 400)
        enqueue.assert_not_called()

    def test_valid_signed_post_calls_enqueue_contract_and_acknowledges_result(self):
        event = _event(text=TWEET_TEXT_SENTINEL)
        body = _json_bytes(event)
        with self._server() as srv:
            with self._spy_enqueue(return_value={"status": "enqueued", "queue_id": "q-1"}) as enqueue:
                first = self._post(srv, body)
            with self._spy_enqueue(
                return_value={"status": "duplicate", "queue_id": "q-1", "reason": "duplicate event"}
            ) as dup:
                second = self._post(srv, body)
        self.assertEqual(first.status, 200, first.raw)
        self.assertEqual(second.status, 200, second.raw)
        self.assertEqual(enqueue.call_count, 1)
        self.assertEqual(dup.call_count, 1)
        kwargs = self._enqueue_kwargs(enqueue.call_args)
        self.assertEqual(kwargs.get("event"), event)
        self.assertEqual(kwargs.get("source"), "webhook")
        self.assertEqual(os.path.realpath(kwargs.get("profile_home")), self.profile_home)
        self.assertIsInstance(kwargs.get("queue_timeout_ms"), (int, float))
        self.assertGreater(kwargs.get("queue_timeout_ms"), 0)
        self.assertLessEqual(kwargs.get("queue_timeout_ms"), 5000)
        self.assertIsNotNone(kwargs.get("now"))

    def test_200_is_not_returned_until_enqueue_call_returns(self):
        body = _json_bytes(_event())
        entered = threading.Event()
        release = threading.Event()

        def blocking_enqueue(*args, **kwargs):
            entered.set()
            release.wait(5)
            return {"status": "enqueued", "queue_id": "q-block"}

        with self._server() as srv:
            with self._spy_enqueue(side_effect=blocking_enqueue):
                headers = self._post_headers(body)
                raw = _raw("POST", "/webhook", headers, body)
                sock = srv.open_raw(raw, timeout=5.0)
                try:
                    self.assertTrue(entered.wait(2.0), "webhook never called enqueue")
                    sock.settimeout(0.3)
                    with self.assertRaises(socket.timeout):
                        sock.recv(1)
                    release.set()
                    response = _read_response(sock, timeout=3.0)
                    self.assertEqual(response.status, 200, response.raw)
                finally:
                    release.set()
                    with contextlib.suppress(Exception):
                        sock.close()

    def test_signed_post_durably_commits_row_and_audit_before_200(self):
        self._ensure_store()
        self.assertTrue(self._table_exists("ingress_events"))
        baseline_audit = self._audit_count()
        event = _event(text=TWEET_TEXT_SENTINEL)
        body = _json_bytes(event)
        sig = _sig(body, CLIENT_SECRET)
        with self._server() as srv:
            resp = self._post(srv, body)
            dup = self._post(srv, body)
        self.assertEqual(resp.status, 200, resp.raw)
        self.assertEqual(dup.status, 200, dup.raw)
        rows = self._rows("ingress_events")
        self.assertEqual(len(rows), 1, rows)
        row = rows[0]
        self.assertEqual(str(row.get("event_uuid")), EVT1)
        self.assertEqual(str(row.get("tweet_id")), TWEET1)
        self.assertEqual(str(row.get("event_type")), "post.mention.create")
        self.assertEqual(str(row.get("source")), "webhook")
        self.assertIn(str(row.get("status")), ("pending", "queued"))
        self.assertGreater(self._audit_count(), baseline_audit)
        audit_text = json.dumps(self._audit_rows(), default=str)
        for sensitive in (CLIENT_SECRET, CONSUMER_SECRET, USER_SECRET, BEARER_SECRET, sig):
            self.assertNotIn(sensitive, audit_text)
        self.assertNotIn(TWEET_TEXT_SENTINEL, audit_text)

    def test_non_actionable_event_returns_200_with_no_enqueue(self):
        self._ensure_store()
        baseline_audit = self._audit_count()
        event = _event("post.like.create")
        body = _json_bytes(event)
        with self._server() as srv:
            with self._spy_enqueue() as enqueue:
                resp = self._post(srv, body)
        self.assertEqual(resp.status, 200, resp.raw)
        enqueue.assert_not_called()
        self.assertEqual(self._rows("ingress_events"), [])
        self.assertGreater(self._audit_count(), baseline_audit)

    def test_malformed_signed_bodies_return_400_no_enqueue(self):
        self._ensure_store()
        baseline_audit = self._audit_count()
        cases = [
            b"{",
            b"\xff\xfe",
            b"null",
            b"[]",
            b'"string"',
            b'{"data":{"event_type":"post.mention.create","event_type":"post.mention.create"}}',
            b'{"data":{"event_type":"post.mention.create","payload":{"id":"1","n":NaN}}}',
            b'{"data":{"event_type":"post.mention.create","payload":{"id":"1","n":Infinity}}}',
            _json_bytes(_event() | {"data": {"event_type": "post.mention.create"}}),
            _json_bytes(
                {
                    "data": {
                        "event_type": "post.mention.create",
                        "event_uuid": EVT1,
                        "payload": {"id": "not-a-number", "author_id": AUTHOR_ID},
                    }
                }
            ),
            _json_bytes(
                {
                    "data": {
                        "event_type": "post.mention.create",
                        "event_uuid": "x" * 5000,
                        "payload": {"id": TWEET1, "author_id": AUTHOR_ID},
                    }
                }
            ),
        ]
        deep = b'{"data":{"event_type":"post.mention.create","payload":{"id":"1","x":' + b"[" * 1500 + b"]" * 1500 + b"}}}"
        cases.append(deep)
        with self._server() as srv:
            with self._spy_enqueue() as enqueue:
                responses = [self._post(srv, body) for body in cases]
        for body, response in zip(cases, responses):
            self.assertEqual(response.status, 400, (body[:80], response.raw))
            self.assertNotIn(b"UNTRUSTED", response.body)
        enqueue.assert_not_called()
        self.assertEqual(self._rows("ingress_events"), [])
        self.assertGreater(self._audit_count(), baseline_audit)

    def test_success_and_duplicate_audits_are_transactional_with_request_correlation(self):
        self._ensure_store()
        event = _event(text=TWEET_TEXT_SENTINEL)
        body = _json_bytes(event)
        with self._server() as srv:
            first = self._post(srv, body)
            second = self._post(srv, body)
        self.assertEqual(first.status, 200, first.raw)
        self.assertEqual(second.status, 200, second.raw)
        rows = {str(row.get("action")): row for row in self._rows("ingress_audit")}
        self.assertIn("webhook_enqueued", rows)
        self.assertIn("webhook_duplicate", rows)
        for response, action in (
            (first, "webhook_enqueued"),
            (second, "webhook_duplicate"),
        ):
            request_id = response.headers.get("x-request-id")
            self.assertTrue(request_id, response.raw)
            row = rows[action]
            self.assertEqual(str(row.get("source")), "webhook")
            self.assertEqual(str(row.get("event_uuid")), EVT1)
            self.assertIn(f"request_id={request_id}", str(row.get("detail") or ""))
        audit_text = json.dumps(self._audit_rows(), default=str)
        for secret in (CLIENT_SECRET, CONSUMER_SECRET, BEARER_SECRET, USER_SECRET):
            self.assertNotIn(secret, audit_text)
        self.assertNotIn(TWEET_TEXT_SENTINEL, audit_text)

    def test_audit_store_failure_rolls_back_ingress_and_returns_503(self):
        ingress = self._require_ingress()
        store_mod = self._require_store()
        self._ensure_store()
        body = _json_bytes(_event(text=TWEET_TEXT_SENTINEL))
        with self._server() as srv:
            with mock.patch.object(
                ingress.IngressQueue,
                "audit_enqueue_tx",
                side_effect=store_mod.StoreError("audit failure"),
            ):
                failed = self._post(srv, body)
            self.assertEqual(failed.status, 503, failed.raw)
            self.assertEqual(self._rows("ingress_events"), [])
            self.assertEqual(self._rows("ingress_dedupe"), [])
            self.assertFalse(
                any(
                    str(row.get("action")) == "webhook_enqueued"
                    for row in self._rows("ingress_audit")
                )
            )
            recovered = self._post(srv, body)
        self.assertEqual(recovered.status, 200, recovered.raw)
        self.assertEqual(len(self._rows("ingress_events")), 1)

    def test_lone_surrogates_in_json_strings_and_keys_are_rejected(self):
        self._ensure_store()
        baseline = self._audit_count()
        body_text_surrogate = (
            '{"data":{"event_type":"post.mention.create","event_uuid":"'
            + EVT1
            + '","payload":{"id":"'
            + TWEET1
            + '","text":"\\ud800"}}}'
        ).encode("utf-8")
        body_key_surrogate = (
            '{"data":{"event_type":"post.mention.create","event_uuid":"'
            + EVT1
            + '","payload":{"id":"'
            + TWEET1
            + '","\\udfff":"x"}}}'
        ).encode("utf-8")
        with self._server() as srv:
            with self._spy_enqueue() as enqueue:
                responses = [
                    self._post(srv, body_text_surrogate),
                    self._post(srv, body_key_surrogate),
                ]
        for response in responses:
            self.assertEqual(response.status, 400, response.raw)
        enqueue.assert_not_called()
        self.assertEqual(self._rows("ingress_events"), [])
        self.assertGreaterEqual(self._audit_count(), baseline + 2)

    def test_non_actionable_malformed_and_events_do_not_touch_worker_llm_x_or_state_json(self):
        self._ensure_store()
        event = _event()
        body = _json_bytes(event)
        with self._server() as srv:
            with self._spy_enqueue(return_value={"status": "enqueued", "queue_id": "q1"}):
                patches = [
                    mock.patch.object(xbot_worker, "load_config", side_effect=AssertionError),
                    mock.patch.object(xbot_worker, "generate_reply", side_effect=AssertionError),
                    mock.patch.object(xbot_events, "handle_event", side_effect=AssertionError),
                    mock.patch.object(xbot_approval, "submit_reply_request", side_effect=AssertionError),
                    mock.patch.object(xbot_xapi, "request", side_effect=AssertionError),
                ]
                with contextlib.ExitStack() as stack:
                    for patcher in patches:
                        stack.enter_context(patcher)
                    if hasattr(xbot_webhook, "_process"):
                        stack.enter_context(
                            mock.patch.object(xbot_webhook, "_process", side_effect=AssertionError)
                        )
                    before_threads = set(threading.enumerate())
                    resp = self._post(srv, body)
                    after_threads = set(threading.enumerate()) - before_threads
                    settle_deadline = time.monotonic() + 1.0
                    while after_threads and time.monotonic() < settle_deadline:
                        time.sleep(0.02)
                        after_threads = set(threading.enumerate()) - before_threads
        self.assertEqual(resp.status, 200, resp.raw)
        self.assertEqual(after_threads, set())
        self.assertFalse(os.path.exists(os.path.join(self._state_dir(), "state.json")))
        files = set(os.listdir(self._state_dir())) if os.path.isdir(self._state_dir()) else set()
        allowed = {
            "xbot.sqlite3",
            "xbot.sqlite3-wal",
            "xbot.sqlite3-shm",
            ".xbot_store.open.lock",
        }
        self.assertTrue(files <= allowed, files)
        self.assertFalse(any(name.endswith(".sqlite3") and name != "xbot.sqlite3" for name in files))

    def test_signed_post_rejects_malformed_documented_envelope_fields(self):
        self._ensure_store()
        baseline_audit = self._audit_count()

        mutations = []

        def case(label, mutate):
            mutations.append((label, mutate))

        case("missing event_uuid", lambda d: d.pop("event_uuid"))
        case("non-string event_uuid", lambda d: d.update(event_uuid=123))
        case("empty event_uuid", lambda d: d.update(event_uuid=""))
        case("non-dict filter", lambda d: d.update(filter=[]))
        case("list filter user_id", lambda d: d["filter"].update(user_id=["999"]))
        case("integer filter user_id", lambda d: d["filter"].update(user_id=999))
        case("non-numeric filter user_id", lambda d: d["filter"].update(user_id="abc"))
        case("missing author_id", lambda d: d["payload"].pop("author_id"))
        case("list author_id", lambda d: d["payload"].update(author_id=["42"]))
        case("integer author_id", lambda d: d["payload"].update(author_id=42))
        case("non-numeric author_id", lambda d: d["payload"].update(author_id="alice"))
        case("dict conversation_id", lambda d: d["payload"].update(conversation_id={"id": TWEET1}))
        case("integer conversation_id", lambda d: d["payload"].update(conversation_id=123))
        case("non-numeric conversation_id", lambda d: d["payload"].update(conversation_id="not-numeric"))
        case("list entities", lambda d: d["payload"].update(entities=[]))
        case("list note_tweet", lambda d: d["payload"].update(note_tweet=[]))
        case(
            "scalar note_tweet text",
            lambda d: d["payload"].update(note_tweet={"text": []}),
        )
        case(
            "list note_tweet entities",
            lambda d: d["payload"].update(note_tweet={"entities": []}),
        )
        case("scalar referenced_tweets", lambda d: d["payload"].update(referenced_tweets=7))
        case("scalar referenced_tweets item", lambda d: d["payload"].update(referenced_tweets=[7]))
        case(
            "referenced_tweets missing id",
            lambda d: d["payload"].update(referenced_tweets=[{"type": "replied_to"}]),
        )
        case(
            "referenced_tweets wrong type",
            lambda d: d["payload"].update(
                referenced_tweets=[{"type": 7, "id": TWEET1}]
            ),
        )
        case(
            "referenced_tweets bad id",
            lambda d: d["payload"].update(
                referenced_tweets=[{"type": "replied_to", "id": "bad"}]
            ),
        )
        case("list in_reply_to_tweet_id", lambda d: d["payload"].update(in_reply_to_tweet_id=[]))
        case("integer in_reply_to_tweet_id", lambda d: d["payload"].update(in_reply_to_tweet_id=7))
        case("dict in_reply_to_user_id", lambda d: d["payload"].update(in_reply_to_user_id={"id": "1"}))
        case("string edit_history_tweet_ids", lambda d: d["payload"].update(edit_history_tweet_ids="123"))
        case("bad edit_history_tweet_ids item", lambda d: d["payload"].update(edit_history_tweet_ids=["bad"]))
        case("string display_text_range", lambda d: d["payload"].update(display_text_range="0-5"))
        case("one-element display_text_range", lambda d: d["payload"].update(display_text_range=[0]))
        case("reversed display_text_range", lambda d: d["payload"].update(display_text_range=[5, 0]))
        case("string display_text_range item", lambda d: d["payload"].update(display_text_range=[0, "5"]))
        case("bool display_text_range item", lambda d: d["payload"].update(display_text_range=[True, 2]))
        case("scalar attachments", lambda d: d["payload"].update(attachments=7))
        case(
            "non-list media_keys",
            lambda d: d["payload"].update(attachments={"media_keys": "3_1"}),
        )
        case(
            "non-string media_keys item",
            lambda d: d["payload"].update(attachments={"media_keys": [7]}),
        )
        case(
            "nested malformed referenced_tweets",
            lambda d: d["includes"].update(
                tweets=[
                    {
                        "id": "2080761390344937796",
                        "author_id": "77",
                        "text": "parent",
                        "referenced_tweets": 7,
                    }
                ]
            ),
        )
        case(
            "malformed included media url",
            lambda d: d["includes"].update(
                media=[{"media_key": "3_1", "url": 7}]
            ),
        )

        with self._server() as srv:
            with self._spy_enqueue(return_value={"status": "enqueued", "queue_id": "q"}) as enqueue:
                for label, mutate in mutations:
                    event = json.loads(json.dumps(_event(text=TWEET_TEXT_SENTINEL)))
                    mutate(event["data"])
                    response = self._post(srv, _json_bytes(event))
                    self.assertEqual(response.status, 400, (label, response.raw))
                    self.assertNotIn(TWEET_TEXT_SENTINEL.encode(), response.raw)
        enqueue.assert_not_called()
        self.assertEqual(self._rows("ingress_events"), [])
        self.assertGreaterEqual(self._audit_count(), baseline_audit + len(mutations))

    def test_signed_post_rejects_padded_ids_and_event_uuid(self):
        self._ensure_store()
        baseline_audit = self._audit_count()
        mutations = []

        def case(label, mutate):
            mutations.append((label, mutate))

        case("padded payload id", lambda d: d["payload"].update(id=" " + TWEET1))
        case("trailing padded payload id", lambda d: d["payload"].update(id=TWEET1 + " "))
        case("padded author_id", lambda d: d["payload"].update(author_id=" " + AUTHOR_ID))
        case("trailing padded author_id", lambda d: d["payload"].update(author_id=AUTHOR_ID + "\t"))
        case("padded event_uuid", lambda d: d.update(event_uuid=" " + EVT1))
        case("trailing padded event_uuid", lambda d: d.update(event_uuid=EVT1 + " "))
        case(
            "padded conversation_id",
            lambda d: d["payload"].update(conversation_id=" " + TWEET1),
        )
        case("padded filter user_id", lambda d: d["filter"].update(user_id=" " + AUTHOR_ID))
        case(
            "padded included user id",
            lambda d: d["includes"]["users"][0].update(id=" " + AUTHOR_ID),
        )
        case(
            "padded referenced tweet id",
            lambda d: d["payload"].update(
                referenced_tweets=[{"type": "replied_to", "id": " " + TWEET1}]
            ),
        )
        case(
            "padded attachment media key",
            lambda d: d["payload"].update(
                attachments={"media_keys": [" 3_1"]}
            ),
        )
        case("integer payload id", lambda d: d["payload"].update(id=123))
        case("leading-zero payload id", lambda d: d["payload"].update(id="000123"))
        case("leading-zero author_id", lambda d: d["payload"].update(author_id="0042"))
        case(
            "integer included tweet id",
            lambda d: d["includes"].update(
                tweets=[{"id": 123, "author_id": AUTHOR_ID, "text": "parent"}]
            ),
        )
        case(
            "leading-zero included tweet id",
            lambda d: d["includes"].update(
                tweets=[{"id": "000123", "author_id": AUTHOR_ID, "text": "parent"}]
            ),
        )
        with self._server() as srv:
            with self._spy_enqueue(return_value={"status": "enqueued", "queue_id": "q"}) as enqueue:
                for label, mutate in mutations:
                    event = json.loads(json.dumps(_event(text=TWEET_TEXT_SENTINEL)))
                    mutate(event["data"])
                    response = self._post(srv, _json_bytes(event))
                    self.assertEqual(response.status, 400, (label, response.raw))
        enqueue.assert_not_called()
        self.assertEqual(self._rows("ingress_events"), [])
        self.assertEqual(self._rows("ingress_dedupe"), [])
        self.assertGreaterEqual(self._audit_count(), baseline_audit + len(mutations))

    def test_signed_non_actionable_event_rejects_malformed_payload(self):
        self._ensure_store()
        baseline_audit = self._audit_count()
        mutations = [
            ("scalar referenced_tweets", lambda d: d["payload"].update(referenced_tweets=7)),
            ("malformed payload id", lambda d: d["payload"].update(id="not-a-number")),
            ("malformed included user id", lambda d: d["includes"]["users"][0].update(id=" 42")),
        ]
        with self._server() as srv:
            with self._spy_enqueue() as enqueue:
                for label, mutate in mutations:
                    event = json.loads(json.dumps(_event("post.like.create")))
                    mutate(event["data"])
                    response = self._post(srv, _json_bytes(event))
                    self.assertEqual(response.status, 400, (label, response.raw))
        enqueue.assert_not_called()
        self.assertEqual(self._rows("ingress_events"), [])
        self.assertGreaterEqual(self._audit_count(), baseline_audit + len(mutations))

    def test_signed_post_accepts_valid_documented_envelope_fields(self):
        event = json.loads(json.dumps(_event()))
        data = event["data"]
        parent_id = "2080761390344937796"
        payload = data["payload"]
        payload.update(
            {
                "entities": {
                    "mentions": [
                        {
                            "start": 4,
                            "end": 10,
                            "username": AUTHOR_NAME,
                            "id": AUTHOR_ID,
                        }
                    ]
                },
                "referenced_tweets": [{"type": "replied_to", "id": parent_id}],
                "in_reply_to_tweet_id": parent_id,
                "in_reply_to_user_id": "999",
                "edit_history_tweet_ids": [TWEET1],
                "display_text_range": [0, len(payload["text"])],
                "attachments": {"media_keys": ["3_1"]},
                "note_tweet": {
                    "text": "long body with https://example.com",
                    "entities": {"urls": []},
                },
            }
        )
        data["includes"]["tweets"] = [
            {
                "id": parent_id,
                "author_id": "77",
                "text": "parent post",
                "conversation_id": parent_id,
            }
        ]
        data["includes"]["users"].append({"id": "77", "username": "parentuser"})
        data["includes"]["media"] = [
            {
                "media_key": "3_1",
                "type": "photo",
                "url": "https://pbs.twimg.com/media/example.jpg",
                "preview_image_url": "https://pbs.twimg.com/media/example.jpg",
                "alt_text": "example image",
                "variants": [
                    {
                        "content_type": "video/mp4",
                        "bit_rate": 256000,
                        "url": "https://video.twimg.com/example.mp4",
                    }
                ],
            }
        ]
        body = _json_bytes(event)
        with self._server() as srv:
            with self._spy_enqueue(return_value={"status": "enqueued", "queue_id": "q"}) as enqueue:
                response = self._post(srv, body)
        self.assertEqual(response.status, 200, response.raw)
        enqueue.assert_called_once()
        self.assertEqual(self._enqueue_kwargs(enqueue.call_args).get("event"), event)
        normalized = xbot_events.normalize_event(event)
        self.assertEqual(normalized["parent_tweet_id"], parent_id)
        self.assertEqual(normalized["conversation_id"], TWEET1)
        self.assertEqual(
            normalized["text"], "long body with https://example.com"
        )


class PostEnqueueFailureTest(WebhookTestBase):
    def test_queue_full_is_audited_once_and_counted_once(self):
        ingress = self._require_ingress()
        self._ensure_store()
        with mock.patch.dict(
            os.environ, {"XBOT_INGRESS_MAX_PENDING": "1"}, clear=False
        ):
            seed = _event(event_uuid=EVT2, tweet_id=TWEET2)
            seeded = ingress.enqueue_activity_event(
                event=seed,
                source="poll",
                profile_home=self.profile_home,
                queue_timeout_ms=2000,
                now=int(time.time()),
            )
            self.assertEqual(seeded.get("status"), "enqueued", seeded)
            body = _json_bytes(_event(event_uuid=EVT1, tweet_id=TWEET1))
            with self._server() as srv:
                response = self._post(srv, body)
            self.assertEqual(response.status, 503, response.raw)
            audits = self._rows("ingress_audit")
            overflow = [
                row
                for row in audits
                if str(row.get("action")) == "enqueue_overflow"
                and str(row.get("reason_code")) == "queue_full"
            ]
            self.assertEqual(len(overflow), 1, audits)
            self.assertFalse(
                any(str(row.get("action")) == "enqueue_error" for row in audits)
            )
            self.assertEqual(len(self._rows("ingress_events")), 1)
            metrics = ingress.IngressQueue(
                profile_home=self.profile_home, queue_timeout_ms=2000
            ).metrics()
            self.assertEqual(int(metrics.get("queue_full", 0)), 1)
            self.assertEqual(int(metrics.get("errors", 0)), 1)

    def test_payload_too_large_rejected_and_audited_once(self):
        ingress = self._require_ingress()
        with mock.patch.dict(
            os.environ, {"XBOT_INGRESS_MAX_PAYLOAD_BYTES": "1024"}, clear=False
        ):
            self._ensure_store()
            body = _json_bytes(_event(text="x" * 4096))
            with self._server() as srv:
                response = self._post(srv, body)
            self.assertEqual(response.status, 413, response.raw)
            self.assertEqual(self._rows("ingress_events"), [])
            audits = self._rows("ingress_audit")
            rejects = [
                row
                for row in audits
                if str(row.get("reason_code")) == "payload_too_large"
            ]
            self.assertEqual(len(rejects), 1, audits)
            self.assertEqual(str(rejects[0].get("action")), "reject")
            self.assertFalse(
                any(str(row.get("action")) == "enqueue_rejected" for row in audits)
            )
            metrics = ingress.IngressQueue(
                profile_home=self.profile_home, queue_timeout_ms=2000
            ).metrics()
            self.assertEqual(int(metrics.get("rejects", 0)), 1)

    def test_queue_full_unavailable_store_and_timeout_are_non_200_no_partial_row(self):
        ingress = self._require_ingress()
        store_mod = self._require_store()
        self._ensure_store()
        body = _json_bytes(_event())
        excs = [
            (ingress.QueueFullError("queue full"), 503),
            (ingress.QueueUnavailableError("queue unavailable"), 503),
            (store_mod.StoreError("store lock timeout"), 503),
            (TimeoutError("enqueue timeout"), None),
        ]
        with self._server() as srv:
            for exc, expected in excs:
                with self._spy_enqueue(side_effect=exc):
                    resp = self._post(srv, body)
                if expected is not None:
                    self.assertEqual(resp.status, expected, (type(exc).__name__, resp.raw))
                else:
                    self.assertNotEqual(resp.status, 200, resp.raw)
                self.assertGreaterEqual(resp.status or 0, 500, resp.raw)
                self.assertEqual(self._rows("ingress_events"), [])
                self.assertNotIn(CLIENT_SECRET.encode(), resp.raw)
                self.assertNotIn(b"sha256=", resp.body)

    def test_unknown_enqueue_failure_status_does_not_acknowledge_200(self):
        ingress = self._require_ingress()
        self._ensure_store()
        body = _json_bytes(_event())
        with self._server() as srv:
            with self._spy_enqueue(
                return_value={"status": "error", "reason": "unexpected"}
            ) as enqueue:
                resp = self._post(srv, body)
        enqueue.assert_called_once()
        self.assertNotEqual(resp.status, 200, resp.raw)
        self.assertEqual(self._rows("ingress_events"), [])


class ReplicaAndDedupeTest(WebhookTestBase):
    def test_two_replicas_duplicate_delivery_collapses_to_one_row(self):
        self._require_ingress()
        self._ensure_store()
        body = _json_bytes(_event(event_uuid=EVT1))
        with self._server() as srv_a, self._server() as srv_b:
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                fut_a = pool.submit(self._post, srv_a, body)
                fut_b = pool.submit(self._post, srv_b, body)
                resp_a = fut_a.result(timeout=8)
                resp_b = fut_b.result(timeout=8)
            third = self._post(srv_a, body)
        self.assertEqual(resp_a.status, 200, resp_a.raw)
        self.assertEqual(resp_b.status, 200, resp_b.raw)
        self.assertEqual(third.status, 200, third.raw)
        rows = self._rows("ingress_events")
        self.assertEqual(len(rows), 1, rows)
        self.assertEqual(str(rows[0]["event_uuid"]), EVT1)

    def test_preexisting_stream_and_poll_keys_collapse_webhook_duplicates(self):
        ingress = self._require_ingress()
        self._ensure_store()
        stream_event = _event(event_uuid=EVT2, tweet_id=TWEET1)
        poll_event = _event(event_uuid=EVT3, tweet_id=TWEET2)
        store = self._ensure_store()
        lease_name = ingress.stream_lease_name()
        lease = store.acquire_lease(lease_name, "webhook-test-stream", 60, now=int(time.time()))
        self.assertIsNotNone(lease)
        fence = ingress.LeaseFence(
            lease_name=lease_name,
            owner=lease.owner,
            fencing_token=lease.fencing_token,
        )
        queue = ingress.IngressQueue(
            profile_home=self.profile_home,
            store=store,
            now=int(time.time()),
            queue_timeout_ms=2000,
        )
        res_stream = queue.enqueue(
            stream_event,
            source="stream",
            lease_fence=fence,
        )
        res_poll = ingress.enqueue_activity_event(
            event=poll_event,
            source="poll",
            profile_home=self.profile_home,
            queue_timeout_ms=2000,
            now=int(time.time()),
        )
        self.assertEqual(res_stream.get("status"), "enqueued", res_stream)
        self.assertEqual(res_poll.get("status"), "enqueued", res_poll)

        webhook_same = _json_bytes(stream_event)
        webhook_poll_overlap = _json_bytes(_event(event_uuid=EVT4, tweet_id=TWEET2))
        with self._server() as srv:
            r1 = self._post(srv, webhook_same)
            r2 = self._post(srv, webhook_poll_overlap)
        self.assertEqual(r1.status, 200, r1.raw)
        self.assertEqual(r2.status, 200, r2.raw)
        rows = self._rows("ingress_events")
        self.assertEqual(len(rows), 2, rows)
        by_tweet = {}
        for row in rows:
            by_tweet.setdefault(str(row["tweet_id"]), []).append(row)
        self.assertEqual(len(by_tweet[TWEET1]), 1)
        self.assertEqual(len(by_tweet[TWEET2]), 1)

    def test_real_non_actionable_and_malformed_do_not_add_rows(self):
        self._require_ingress()
        self._ensure_store()
        with self._server() as srv:
            non_actionable = self._post(srv, _json_bytes(_event("users.follow", event_uuid=EVT1)))
            malformed = self._post(srv, b'{"data":')
        self.assertEqual(non_actionable.status, 200, non_actionable.raw)
        self.assertEqual(malformed.status, 400, malformed.raw)
        self.assertEqual(self._rows("ingress_events"), [])

    def test_completed_duplicate_does_not_resurrect(self):
        ingress = self._require_ingress()
        self._ensure_store()
        event = _event(event_uuid=EVT1)
        body = _json_bytes(event)
        with self._server() as srv:
            first = self._post(srv, body)
        self.assertEqual(first.status, 200, first.raw)
        self._require_store()
        conn = sqlite3.connect(self._db_path())
        try:
            conn.execute(
                "UPDATE ingress_events SET status='completed', completed_at=?, updated_at=? WHERE event_uuid=?",
                (int(time.time()), int(time.time()), EVT1),
            )
            conn.commit()
        finally:
            conn.close()
        with self._server() as srv:
            dup = self._post(srv, body)
            overlap = self._post(srv, _json_bytes(_event(event_uuid=EVT2, tweet_id=TWEET1)))
        self.assertEqual(dup.status, 200, dup.raw)
        self.assertEqual(overlap.status, 200, overlap.raw)
        self.assertEqual(len(self._rows("ingress_events")), 1)


class ReceiverLimitsTest(WebhookTestBase):
    def _blocking_enqueue(self, entered: threading.Event, release: threading.Event, counter=None):
        lock = threading.Lock()

        def _fn(**kwargs):
            with lock:
                if counter is not None:
                    counter.append(kwargs)
            entered.set()
            release.wait(8)
            return {"status": "enqueued", "queue_id": "q"}

        return _fn

    def test_queue_timeout_always_clamps_to_remaining_deadline(self):
        with mock.patch.object(xbot_webhook.time, "monotonic", return_value=100.0):
            self.assertEqual(xbot_webhook._queue_timeout_ms(99.5), 0)
            self.assertEqual(xbot_webhook._queue_timeout_ms(100.0), 0)
            self.assertEqual(xbot_webhook._queue_timeout_ms(100.0005), 0)
            self.assertEqual(xbot_webhook._queue_timeout_ms(100.0015), 1)
            self.assertEqual(xbot_webhook._queue_timeout_ms(100.5), 500)
            self.assertEqual(xbot_webhook._queue_timeout_ms(105.0), 2000)

    def test_get_content_length_boundary_and_huge_digits_are_rejected(self):
        def handler_for(value):
            handler = object.__new__(xbot_webhook.Handler)
            handler.headers = xbot_webhook._Headers([("Content-Length", value)])
            return handler

        self.assertEqual(handler_for("0" * 20)._check_get_body(), (200, ""))
        for value in ("0" * 21, "9" * 5000, "0" * 5000):
            with self.subTest(value=value[:21] + f"...len={len(value)}"):
                self.assertEqual(
                    handler_for(value)._check_get_body(),
                    (400, "invalid Content-Length"),
                )
        with self._server() as srv:
            with mock.patch.object(
                xbot_webhook, "crc_response", side_effect=AssertionError("must not sign")
            ) as crc_response:
                raw = _raw(
                    "GET",
                    self._crc_path(TOKEN, "n-huge-cl"),
                    {
                        "Connection": "close",
                        "Content-Length": "0" * 5000,
                        OAUTH2_HEADER: _sig(_message(TOKEN, "n-huge-cl"), CLIENT_SECRET),
                    },
                )
                response = srv.send_raw(raw, timeout=4.0)
        self.assertEqual(response.status, 400, response.raw)
        self.assertEqual(response.json(), {"error": "invalid request"})
        crc_response.assert_not_called()

    def test_malformed_header_and_obs_fold_headers_rejected(self):
        with self._server() as srv:
            with self._spy_enqueue() as enqueue:
                obs_fold = srv.send_raw(
                    (
                        f"GET {self._crc_path(TOKEN, 'n-fold')} HTTP/1.1\r\n"
                        "Host: 127.0.0.1\r\n"
                        "Connection: close\r\n"
                        f"{OAUTH2_HEADER}: {_sig(_message(TOKEN, 'n-fold'), CLIENT_SECRET)}\r\n"
                        " folded\r\n"
                        "\r\n"
                    ).encode("latin1")
                )
                no_colon = srv.send_raw(
                    (
                        "POST /webhook HTTP/1.1\r\n"
                        "Host: 127.0.0.1\r\n"
                        "BadHeader\r\n"
                        "Connection: close\r\n"
                        "Content-Length: 0\r\n"
                        "\r\n"
                    ).encode("latin1")
                )
        self.assertEqual(obs_fold.status, 400, obs_fold.raw)
        self.assertEqual(no_colon.status, 400, no_colon.raw)
        enqueue.assert_not_called()

    def test_content_length_missing_invalid_duplicate_and_oversize(self):
        body = _json_bytes(_event())
        with self._server() as srv:
            with self._spy_enqueue(return_value={"status": "enqueued", "queue_id": "q"}) as enqueue:
                missing = srv.send_raw(
                    _raw(
                        "POST",
                        "/webhook",
                        {"Connection": "close", "Content-Type": "application/json"},
                        b"",
                    )
                )
                negative = srv.send_raw(
                    _raw(
                        "POST",
                        "/webhook",
                        {"Connection": "close", "Content-Length": "-1"},
                    )
                )
                invalid = srv.send_raw(
                    _raw(
                        "POST",
                        "/webhook",
                        {"Connection": "close", "Content-Length": "abc"},
                    )
                )
                fractional = srv.send_raw(
                    _raw(
                        "POST",
                        "/webhook",
                        {"Connection": "close", "Content-Length": "1.5"},
                    )
                )
                duplicate_cl = srv.send_raw(
                    (
                        "POST /webhook HTTP/1.1\r\n"
                        "Host: 127.0.0.1\r\n"
                        "Connection: close\r\n"
                        "Content-Length: 5\r\n"
                        "Content-Length: 5\r\n"
                        "\r\n"
                        "{}"
                    ).encode()
                )
                oversize = srv.send_raw(
                    (
                        "POST /webhook HTTP/1.1\r\n"
                        "Host: 127.0.0.1\r\n"
                        "Connection: close\r\n"
                        f"Content-Length: {xbot_webhook.MAX_BODY_BYTES + 1}\r\n"
                        "\r\n"
                    ).encode(),
                    timeout=2.0,
                )
            self.assertEqual(missing.status, 400, missing.raw)
            self.assertEqual(negative.status, 400, negative.raw)
            self.assertEqual(invalid.status, 400, invalid.raw)
            self.assertEqual(fractional.status, 400, fractional.raw)
            self.assertEqual(duplicate_cl.status, 400, duplicate_cl.raw)
            self.assertEqual(oversize.status, 413, oversize.raw)
            enqueue.assert_not_called()

    def test_transfer_encoding_content_encoding_and_expect_100_continue(self):
        body = _json_bytes(_event())
        chunked_body = b"5\r\nhello\r\n0\r\n\r\n"
        with self._server() as srv:
            with self._spy_enqueue(return_value={"status": "enqueued", "queue_id": "q"}) as enqueue:
                chunked = srv.send_raw(
                    _raw(
                        "POST",
                        "/webhook",
                        {
                            "Connection": "close",
                            "Transfer-Encoding": "chunked",
                            "Content-Type": "application/json",
                            "Content-Length": str(len(chunked_body)),
                            OAUTH2_HEADER: _sig(chunked_body, CLIENT_SECRET),
                        },
                        chunked_body,
                    )
                )
                gzip_body = srv.send_raw(
                    _raw(
                        "POST",
                        "/webhook",
                        {
                            "Connection": "close",
                            "Content-Encoding": "gzip",
                            "Content-Length": str(len(body)),
                        },
                        body,
                    )
                )
                br_body = srv.send_raw(
                    _raw(
                        "POST",
                        "/webhook",
                        {
                            "Connection": "close",
                            "Content-Encoding": "br",
                            "Content-Length": str(len(body)),
                        },
                        body,
                    )
                )
                expect = srv.send_raw(
                    _raw(
                        "POST",
                        "/webhook",
                        {
                            "Connection": "close",
                            "Expect": "100-continue",
                            "Content-Length": str(len(body)),
                            "Content-Type": "application/json",
                            OAUTH2_HEADER: _sig(body, CLIENT_SECRET),
                        },
                        body,
                    )
                )
                identity = self._post(
                    srv,
                    body,
                    extra_headers={"Content-Encoding": "identity"},
                )
            for response in (chunked, gzip_body, br_body):
                self.assertEqual(response.status, 400, response.raw)
                self.assertEqual(response.json(), {"error": "invalid request"})
            self.assertEqual(expect.status, 400, expect.raw)
            self.assertEqual(expect.json(), {"error": "invalid request"})
            self.assertEqual(identity.status, 200, identity.raw)
            self.assertEqual(enqueue.call_count, 1)

        handler = object.__new__(xbot_webhook.Handler)
        handler.headers = xbot_webhook._Headers(
            [("Transfer-Encoding", "chunked"), ("Content-Length", "5")]
        )
        self.assertEqual(
            handler._validate_post_headers_before_read(),
            (400, "invalid transfer encoding"),
        )

    def test_request_line_header_bytes_and_header_count_caps(self):
        body = _json_bytes(_event())
        sig = _sig(body, CLIENT_SECRET)
        with self._server() as srv:
            with self._spy_enqueue(return_value={"status": "enqueued", "queue_id": "q"}) as enqueue:
                long_line = srv.send_raw(
                    _raw(
                        "GET",
                        "/webhook?crc_token=" + TOKEN + "&nonce=n1&pad=" + ("a" * 9000),
                        {
                            "Connection": "close",
                            OAUTH2_HEADER: _sig(_message(TOKEN, "n1"), CLIENT_SECRET),
                        },
                    ),
                    timeout=3.0,
                )
                big_header = srv.send_raw(
                    _raw(
                        "POST",
                        "/webhook",
                        {
                            "Connection": "close",
                            "Content-Type": "application/json",
                            "Content-Length": str(len(body)),
                            OAUTH2_HEADER: sig,
                            "X-Fill": "v" * 17000,
                        },
                        body,
                    ),
                    timeout=3.0,
                )
                many_headers = srv.send_raw(
                    _raw(
                        "POST",
                        "/webhook",
                        {
                            "Connection": "close",
                            "Content-Type": "application/json",
                            "Content-Length": str(len(body)),
                            OAUTH2_HEADER: sig,
                            **{f"X-H-{i}": "v" for i in range(70)},
                        },
                        body,
                    ),
                    timeout=3.0,
                )
            self.assertEqual(long_line.status, 400, long_line.raw)
            self.assertEqual(long_line.json(), {"error": "request line too long"})
            self.assertEqual(big_header.status, 431, big_header.raw)
            self.assertEqual(big_header.json(), {"error": "headers too large"})
            self.assertEqual(many_headers.status, 431, many_headers.raw)
            self.assertEqual(many_headers.json(), {"error": "too many headers"})
            enqueue.assert_not_called()

    def test_request_line_header_bytes_and_header_count_boundaries(self):
        def parse(raw_head):
            handler = object.__new__(xbot_webhook.Handler)
            handler._json = mock.Mock()
            result = handler._parse_request_head(raw_head)
            return handler, result

        suffix = " HTTP/1.1"
        path_len = xbot_webhook.MAX_REQUEST_LINE_BYTES - len("GET ") - len(suffix)
        path_max = "/" + "a" * (path_len - 1)
        line_max = f"GET {path_max}{suffix}".encode("ascii")
        self.assertEqual(len(line_max), xbot_webhook.MAX_REQUEST_LINE_BYTES)
        handler, ok = parse(line_max)
        self.assertTrue(ok)
        handler._json.assert_not_called()
        self.assertEqual(handler.path, path_max)

        path_over = "/" + "a" * path_len
        line_over = f"GET {path_over}{suffix}".encode("ascii")
        self.assertEqual(len(line_over), xbot_webhook.MAX_REQUEST_LINE_BYTES + 1)
        handler, ok = parse(line_over)
        self.assertFalse(ok)
        handler._json.assert_called_once_with(400, {"error": "request line too long"})

        def headers_raw(count):
            headers = [f"X-{i}: v" for i in range(count)]
            return ("GET /webhook HTTP/1.1\r\n" + "\r\n".join(headers)).encode("ascii")

        handler, ok = parse(headers_raw(xbot_webhook.MAX_HEADER_COUNT))
        self.assertTrue(ok)
        handler._json.assert_not_called()
        handler, ok = parse(headers_raw(xbot_webhook.MAX_HEADER_COUNT + 1))
        self.assertFalse(ok)
        handler._json.assert_called_once_with(431, {"error": "too many headers"})

        base = "X-Big: "
        value_bytes = xbot_webhook.MAX_HEADER_BYTES - 2 - len(base)
        at_limit = f"GET /webhook HTTP/1.1\r\n{base}" + ("v" * value_bytes)
        handler, ok = parse(at_limit.encode("ascii"))
        self.assertTrue(ok)
        handler._json.assert_not_called()
        handler, ok = parse((at_limit + "v").encode("ascii"))
        self.assertFalse(ok)
        handler._json.assert_called_once_with(431, {"error": "headers too large"})

    def test_post_target_query_trailing_slash_and_unsupported_methods(self):
        body = _json_bytes(_event())
        with self._server() as srv:
            with self._spy_enqueue(return_value={"status": "enqueued", "queue_id": "q"}) as enqueue:
                query = self._post(srv, body, target="/webhook?x=1")
                trailing = self._post(srv, body, target="/webhook/")
                other = self._post(srv, body, target="/other")
            self.assertGreaterEqual(query.status or 0, 400, query.raw)
            self.assertEqual(trailing.status, 404, trailing.raw)
            self.assertEqual(other.status, 404, other.raw)
            for method in ("PUT", "DELETE", "PATCH"):
                resp = srv.send_raw(
                    _raw(method, "/webhook", {"Connection": "close", "Content-Length": "0"})
                )
                self.assertEqual(resp.status, 405, (method, resp.raw))
            enqueue.assert_not_called()

    def test_incomplete_and_slow_body_and_headers_fail_closed_within_deadline(self):
        body = _json_bytes(_event())
        patches = []
        for name, value in (
            ("SOCKET_TIMEOUT_SECONDS", 0.4),
            ("REQUEST_DEADLINE_SECONDS", 1.0),
            ("OVERALL_DEADLINE_SECONDS", 1.0),
            ("REQUEST_TIMEOUT_SECONDS", 0.4),
        ):
            if hasattr(xbot_webhook, name):
                patches.append(mock.patch.object(xbot_webhook, name, value))
        with contextlib.ExitStack() as stack:
            for p in patches:
                stack.enter_context(p)
            with self._server() as srv:
                with self._spy_enqueue(return_value={"status": "enqueued", "queue_id": "q"}) as enqueue:
                    # Without patching constants a default implementation must still be <10s.
                    started = time.monotonic()
                    # Rebuild a request with Content-Length but only a partial body.
                    partial = (
                        "POST /webhook HTTP/1.1\r\n"
                        "Host: 127.0.0.1\r\n"
                        f"Content-Length: {len(body)}\r\n"
                        "Connection: close\r\n"
                        f"{OAUTH2_HEADER}: {_sig(body, CLIENT_SECRET)}\r\n"
                        "\r\n"
                    ).encode("latin1") + body[:5]
                    sock = srv.open_raw(partial, timeout=8.0)
                    try:
                        try:
                            incomplete = _read_response(sock, timeout=8.0)
                        except (OSError, socket.timeout) as exc:
                            self.fail(f"incomplete body request was not rejected with 400/408: {exc}")
                    finally:
                        with contextlib.suppress(Exception):
                            sock.close()
                    self.assertIn(incomplete.status, (400, 408), incomplete.raw)
                    self.assertLess(time.monotonic() - started, 9.5)

                    # Partial headers that never terminate.
                    started = time.monotonic()
                    sock = srv.open_raw(b"POST /webhook HTTP/1.1\r\nHost: 127.0.0.1\r\n", timeout=8.0)
                    try:
                        slow_headers = _read_response(sock, timeout=8.0)
                        self.assertIn(slow_headers.status, (400, 408), slow_headers.raw)
                    except (OSError, socket.timeout):
                        self.fail("slow/incomplete headers did not fail closed with 400/408")
                    finally:
                        with contextlib.suppress(Exception):
                            sock.close()
                    self.assertLess(time.monotonic() - started, 9.5)
                enqueue.assert_not_called()

    def test_overall_request_deadline_aborts_slow_drip_body(self):
        # Drip bytes slowly so a per-read socket timeout never fires; only an
        # overall deadline (<10s, target 5s) can terminate the request.
        expected_deadline = 5.0
        patches = []
        if hasattr(xbot_webhook, "REQUEST_DEADLINE_SECONDS"):
            expected_deadline = 1.0
            patches.append(mock.patch.object(xbot_webhook, "REQUEST_DEADLINE_SECONDS", 1.0))
        elif hasattr(xbot_webhook, "OVERALL_DEADLINE_SECONDS"):
            expected_deadline = 1.0
            patches.append(mock.patch.object(xbot_webhook, "OVERALL_DEADLINE_SECONDS", 1.0))
        if hasattr(xbot_webhook, "SOCKET_TIMEOUT_SECONDS"):
            patches.append(mock.patch.object(xbot_webhook, "SOCKET_TIMEOUT_SECONDS", 10.0))
        body = _json_bytes(_event())
        with contextlib.ExitStack() as stack:
            for p in patches:
                stack.enter_context(p)
            with self._server() as srv:
                with self._spy_enqueue(return_value={"status": "enqueued", "queue_id": "q"}) as enqueue:
                    partial = (
                        "POST /webhook HTTP/1.1\r\n"
                        "Host: 127.0.0.1\r\n"
                        f"Content-Length: {len(body)}\r\n"
                        f"{OAUTH2_HEADER}: {_sig(body, CLIENT_SECRET)}\r\n"
                        "\r\n"
                    ).encode("latin1")
                    sock = srv.open_raw(partial + body[:1], timeout=3.0)
                    response = None
                    started = time.monotonic()
                    idx = 1
                    hard_stop = expected_deadline + 2.5
                    try:
                        while time.monotonic() - started < hard_stop and idx < len(body):
                            if select.select([sock], [], [], 0)[0]:
                                response = _read_response(sock, timeout=2.0)
                                break
                            sock.sendall(body[idx:idx + 1])
                            idx += 1
                            time.sleep(0.15)
                        elapsed = time.monotonic() - started
                        if response is None and select.select([sock], [], [], 0)[0]:
                            response = _read_response(sock, timeout=2.0)
                            elapsed = time.monotonic() - started
                    finally:
                        with contextlib.suppress(Exception):
                            sock.close()
                    self.assertIsNotNone(response, "slow-drip request was never aborted by deadline")
                    self.assertIn(response.status, (400, 408), response.raw)
                    self.assertLess(elapsed, min(9.5, hard_stop))
            enqueue.assert_not_called()

    def test_deadline_expiry_after_slow_parse_returns_408_without_enqueue(self):
        self._ensure_store()
        body = _json_bytes(_event(text=TWEET_TEXT_SENTINEL))
        real_parse = xbot_webhook._parse_json_body

        def slow_parse(raw):
            time.sleep(1.2)
            return real_parse(raw)

        patches = [
            mock.patch.object(xbot_webhook, "REQUEST_DEADLINE_SECONDS", 1.0),
            mock.patch.object(xbot_webhook, "OVERALL_DEADLINE_SECONDS", 1.0),
            mock.patch.object(xbot_webhook, "SOCKET_TIMEOUT_SECONDS", 10.0),
            mock.patch.object(xbot_webhook, "_parse_json_body", side_effect=slow_parse),
        ]
        with contextlib.ExitStack() as stack:
            for patcher in patches:
                stack.enter_context(patcher)
            with self._server() as srv:
                with self._spy_enqueue(return_value={"status": "enqueued", "queue_id": "q"}) as enqueue:
                    response = self._post(srv, body, timeout=5.0)
        self.assertEqual(response.status, 408, response.raw)
        self.assertEqual(response.json(), {"error": "request timeout"})
        enqueue.assert_not_called()
        self.assertEqual(self._rows("ingress_events"), [])
        self.assertNotIn(TWEET_TEXT_SENTINEL.encode(), response.raw)
        self.assertNotIn(CLIENT_SECRET.encode(), response.raw)
        audit_text = json.dumps(self._audit_rows(), default=str)
        self.assertIn("request_timeout", audit_text)

    def test_concurrency_cap_rejects_33rd_request_with_503(self):
        body = _json_bytes(_event())
        release = threading.Event()
        entered_count = []
        condition = threading.Condition()

        def blocking_enqueue(*args, **kwargs):
            with condition:
                entered_count.append(kwargs)
                condition.notify_all()
            release.wait(10)
            return {"status": "enqueued", "queue_id": "q"}

        with self._server() as srv:
            with self._spy_enqueue(side_effect=blocking_enqueue) as enqueue:
                headers = self._post_headers(body)
                raw = _raw("POST", "/webhook", headers, body)

                def one_request():
                    return srv.send_raw(raw, timeout=10.0)

                pool = concurrent.futures.ThreadPoolExecutor(max_workers=40)
                futures = [pool.submit(one_request) for _ in range(32)]
                try:
                    deadline = time.monotonic() + 6.0
                    with condition:
                        while len(entered_count) < 32 and time.monotonic() < deadline:
                            condition.wait(timeout=0.05)
                    self.assertEqual(
                        len(entered_count),
                        32,
                        f"expected 32 concurrent requests in enqueue, saw {len(entered_count)}",
                    )
                    extra = srv.send_raw(raw, timeout=3.0)
                    self.assertEqual(extra.status, 503, extra.raw)
                    with condition:
                        self.assertEqual(len(entered_count), 32)
                    release.set()
                    statuses = [fut.result(timeout=10) for fut in futures]
                finally:
                    release.set()
                    pool.shutdown(wait=True)
            for response in statuses:
                self.assertEqual(response.status, 200, response.raw)
            self.assertEqual(enqueue.call_count, 32)


class SecretHygieneAndAuditTest(WebhookTestBase):
    def test_logs_responses_and_audits_never_leak_secrets_or_payloads(self):
        self._ensure_store()
        event = _event(event_uuid=EVT1, tweet_id=TWEET1, text=TWEET_TEXT_SENTINEL)
        body = _json_bytes(event)
        signature = _sig(body, CLIENT_SECRET)
        crc_msg = _message(TOKEN2, "nonce-hygiene")
        crc_sig = _sig(crc_msg, CLIENT_SECRET)
        out, err = io.StringIO(), io.StringIO()
        capture = _LogCapture()
        loggers = [logging.getLogger(), logging.getLogger("xbot_webhook"), logging.getLogger("plugins.platforms.xbot.webhook")]
        for logger in loggers:
            logger.addHandler(capture)
        try:
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                with self._server() as srv:
                    good_crc = self._crc(srv, TOKEN2, "nonce-hygiene")
                    bad_crc = self._crc(srv, TOKEN2, "nonce-hygiene", signature="sha256=bad")
                    good_post = self._post(srv, body)
                    bad_post = self._post(srv, body, signature="sha256=bad")
                    malformed = self._post(srv, b'{"data":', signature=_sig(b'{"data":', CLIENT_SECRET))
        finally:
            for logger in loggers:
                logger.removeHandler(capture)
        self.assertEqual(good_crc.status, 200, good_crc.raw)
        self.assertEqual(good_post.status, 200, good_post.raw)
        self.assertGreaterEqual(bad_crc.status or 0, 400)
        self.assertGreaterEqual(bad_post.status or 0, 400)
        self.assertEqual(malformed.status, 400, malformed.raw)

        logs = out.getvalue() + err.getvalue() + "\n".join(capture.records)
        responses = b"\n".join(
            r.raw for r in (good_crc, bad_crc, good_post, bad_post, malformed)
        ).decode("latin1")
        for secret in (CLIENT_SECRET, CONSUMER_SECRET, BEARER_SECRET, USER_SECRET):
            self.assertNotIn(secret, logs)
            self.assertNotIn(secret, responses)
        self.assertNotIn(TOKEN2, logs)
        self.assertNotIn("nonce-hygiene", logs)
        self.assertNotIn(crc_sig, logs)
        self.assertNotIn(signature, logs)
        self.assertNotIn(signature, good_post.body.decode("latin1"))
        self.assertNotIn(signature, bad_post.body.decode("latin1"))
        self.assertNotIn(TWEET_TEXT_SENTINEL, logs)
        self.assertNotIn(TWEET_TEXT_SENTINEL, responses)
        for response in (bad_crc, bad_post, malformed):
            body_text = response.raw.decode("latin1")
            for forbidden in (CLIENT_SECRET, CONSUMER_SECRET, TOKEN2, "nonce-hygiene", signature, TWEET_TEXT_SENTINEL):
                self.assertNotIn(forbidden, body_text)

        audit_rows = self._audit_rows()
        self.assertTrue(audit_rows, "expected reject/enqueue audit records")
        audit_text = json.dumps(audit_rows, default=str)
        for secret in (CLIENT_SECRET, CONSUMER_SECRET, BEARER_SECRET, USER_SECRET, TOKEN2, "nonce-hygiene", signature):
            self.assertNotIn(secret, audit_text)
        self.assertNotIn(TWEET_TEXT_SENTINEL, audit_text)
        self.assertNotIn(TOKEN2, json.dumps(self._rows("ingress_events"), default=str))

    def test_structured_request_logging_emits_actual_info_record(self):
        self._ensure_store()
        event = _event(event_uuid=EVT1, tweet_id=TWEET1, text=TWEET_TEXT_SENTINEL)
        body = _json_bytes(event)
        signature = _sig(body, CLIENT_SECRET)
        buf = io.StringIO()
        handler = xbot_webhook.configure_logging(stream=buf)
        logger = logging.getLogger("xbot_webhook")
        try:
            self.assertTrue(logger.isEnabledFor(logging.INFO))
            with self._server() as srv:
                response = self._post(srv, body)
        finally:
            logger.removeHandler(handler)
        self.assertEqual(response.status, 200, response.raw)
        records = [
            json.loads(line)
            for line in buf.getvalue().splitlines()
            if line.strip()
        ]
        request_records = [
            record for record in records if record.get("event") == "webhook_request"
        ]
        self.assertTrue(request_records, buf.getvalue())
        record = request_records[-1]
        self.assertTrue(record.get("request_id"))
        self.assertEqual(record.get("method"), "POST")
        self.assertEqual(record.get("outcome"), "ok")
        self.assertEqual(record.get("status"), 200)
        self.assertIsInstance(record.get("duration_ms"), int)
        output = buf.getvalue()
        for secret in (CLIENT_SECRET, CONSUMER_SECRET, BEARER_SECRET, USER_SECRET, signature):
            self.assertNotIn(secret, output)
        self.assertNotIn(TWEET_TEXT_SENTINEL, output)

    def test_bad_crc_and_bad_signature_are_audited(self):
        self._ensure_store()
        baseline = self._audit_count()
        counts_before = xbot_webhook.unauth_reject_counts()
        capture = _LogCapture()
        logger = logging.getLogger("xbot_webhook")
        logger.addHandler(capture)
        body = _json_bytes(_event())
        try:
            with self._server() as srv:
                bad_crc = self._crc(srv, TOKEN, "n-audit", signature="sha256=bad")
                bad_sig = self._post(srv, body, signature="sha256=bad")
                missing_sig = self._post(srv, body, signature=False)
        finally:
            logger.removeHandler(capture)
        for resp in (bad_crc, bad_sig, missing_sig):
            self.assertGreaterEqual(resp.status or 0, 400, resp.raw)
        # Unauthenticated rejections must not write to the shared SQLite ledger.
        self.assertEqual(self._audit_count(), baseline)
        counts_after = xbot_webhook.unauth_reject_counts()
        self.assertGreaterEqual(
            sum(counts_after.values()), sum(counts_before.values()) + 3
        )
        rejected = [
            json.loads(raw)
            for raw in capture.records
            if '"webhook_rejected"' in raw
        ]
        self.assertGreaterEqual(len(rejected), 3, capture.records)
        for entry in rejected:
            self.assertIs(entry.get("authenticated"), False)

    def test_failed_reject_and_error_audits_emit_bounded_structured_logs(self):
        ingress = self._require_ingress()
        self._ensure_store()
        capture = _LogCapture()
        logger = logging.getLogger("xbot_webhook")
        logger.addHandler(capture)
        try:
            with mock.patch.object(
                ingress.IngressQueue,
                "record_reject",
                side_effect=RuntimeError(f"audit failure {CLIENT_SECRET}"),
            ), mock.patch.object(
                ingress.IngressQueue,
                "record_error",
                side_effect=RuntimeError(f"audit failure {CLIENT_SECRET}"),
            ):
                with self._server() as srv:
                    malformed = self._post(
                        srv,
                        b"{not-valid-json",
                    )
                    ignored = self._post(
                        srv,
                        _json_bytes(_event("post.like.create", event_uuid=EVT2)),
                    )
                    with self._spy_enqueue(
                        side_effect=ingress.QueueFullError("queue full")
                    ):
                        queue_full = self._post(
                            srv,
                            _json_bytes(_event(event_uuid=EVT3, tweet_id=TWEET2)),
                        )
        finally:
            logger.removeHandler(capture)
        self.assertEqual(malformed.status, 400, malformed.raw)
        self.assertEqual(ignored.status, 200, ignored.raw)
        self.assertEqual(queue_full.status, 503, queue_full.raw)
        records = []
        for raw_record in capture.records:
            try:
                record = json.loads(raw_record)
            except ValueError:
                continue
            if record.get("event") == "webhook_audit_failure":
                records.append(record)
        for response, expected_reason in (
            (malformed, "malformed_json"),
            (ignored, "unsupported_event_type"),
            (queue_full, "queue_full"),
        ):
            request_id = response.headers.get("x-request-id")
            self.assertTrue(request_id, response.raw)
            matching = [r for r in records if r.get("request_id") == request_id]
            self.assertEqual(len(matching), 1, (expected_reason, records))
            self.assertEqual(matching[0].get("reason_code"), expected_reason)
            self.assertIn(matching[0].get("audit"), ("reject", "error"))
            for key in ("event", "audit", "request_id", "reason_code"):
                self.assertIsInstance(matching[0].get(key), str)
        log_text = "\n".join(capture.records)
        for secret in (
            CLIENT_SECRET,
            CONSUMER_SECRET,
            BEARER_SECRET,
            USER_SECRET,
            TWEET_TEXT_SENTINEL,
        ):
            self.assertNotIn(secret, log_text)


class FailClosedSecretTest(WebhookTestBase):
    def test_missing_secret_rejects_all_signing_or_fails_startup(self):
        env = {
            "XBOT_CLIENT_SECRET": "",
            "XBOT_CONSUMER_SECRET": "",
            "XBOT_WEBHOOK_SECRET": "",
            "XBOT_APP_BEARER_TOKEN": BEARER_SECRET,
            "XBOT_USER_ACCESS_TOKEN": USER_SECRET,
        }
        with mock.patch.dict(os.environ, env, clear=False):
            with mock.patch.object(
                xbot_webhook,
                "create_server",
                side_effect=AssertionError("serve must fail before binding"),
            ) as create:
                with self.assertRaises(xbot_webhook.WebhookConfigError):
                    xbot_webhook.serve(host="127.0.0.1", port=0)
                create.assert_not_called()
            stderr = io.StringIO()
            with contextlib.redirect_stderr(stderr):
                self.assertEqual(
                    xbot_webhook.main(["--host", "127.0.0.1", "--port", "0"]), 1
                )
            self.assertIn("signing secret", stderr.getvalue())
            with self._server() as srv:
                with mock.patch.object(
                    xbot_webhook, "crc_response", side_effect=AssertionError("must not sign")
                ) as crc_response:
                    crc = self._crc(srv, TOKEN, "n-nosecret", secret=BEARER_SECRET)
                    post = self._post(srv, _json_bytes(_event()), secret=USER_SECRET)
                self.assertGreaterEqual(crc.status or 0, 400, crc.raw)
                self.assertNotIn(b"response_token", crc.body)
                self.assertGreaterEqual(post.status or 0, 400, post.raw)
                self.assertNotEqual(post.status, 200, post.raw)
                crc_response.assert_not_called()

    def test_tokenless_crc_cli_uses_shared_secret_resolution_and_is_not_llm_tool(self):
        try:
            import xbot_tools
        except Exception as exc:  # pragma: no cover
            self.skipTest(f"xbot_tools unavailable: {exc}")
        self.assertFalse(hasattr(xbot_tools, "_tool_webhook_crc"))
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = xbot_webhook.main(["crc", TOKEN])
        self.assertEqual(rc, 0)
        result = json.loads(out.getvalue())
        self.assertEqual(result["response_token"], _sig(TOKEN.encode(), CLIENT_SECRET))
        out2 = io.StringIO()
        with mock.patch.dict(os.environ, {"XBOT_WEBHOOK_SECRET": WEBHOOK_SECRET}, clear=False):
            with contextlib.redirect_stdout(out2):
                rc2 = xbot_webhook.main(["crc", TOKEN])
        self.assertEqual(rc2, 0)
        result2 = json.loads(out2.getvalue())
        self.assertEqual(result2["response_token"], _sig(TOKEN.encode(), WEBHOOK_SECRET))
        err = io.StringIO()
        with mock.patch.dict(
            os.environ,
            {"XBOT_WEBHOOK_SECRET": "", "XBOT_CLIENT_SECRET": "", "XBOT_CONSUMER_SECRET": ""},
            clear=False,
        ):
            with contextlib.redirect_stderr(err):
                rc3 = xbot_webhook.main(["crc", TOKEN])
        self.assertEqual(rc3, 1)
        self.assertTrue(err.getvalue().startswith("error:"), err.getvalue())
        err_empty = io.StringIO()
        with contextlib.redirect_stderr(err_empty):
            rc_empty = xbot_webhook.main(["crc"])
        self.assertEqual(rc_empty, 1)
        self.assertIn("crc_token is required", err_empty.getvalue())
        err_short = io.StringIO()
        with contextlib.redirect_stderr(err_short):
            rc_short = xbot_webhook.main(["crc", "short"])
        self.assertEqual(rc_short, 1)
        self.assertIn("invalid crc_token", err_short.getvalue())

    def test_process_request_drops_connection_when_busy_reject_slots_exhausted(self):
        srv = object.__new__(xbot_webhook.WebhookHTTPServer)
        srv.shutdown_request = mock.Mock()
        req = mock.Mock()
        sem = mock.Mock()
        sem.acquire.return_value = False
        with mock.patch.object(xbot_webhook, "_try_acquire_request", return_value=False), mock.patch.object(
            xbot_webhook, "_BUSY_REJECT_SLOTS", sem
        ), mock.patch.object(xbot_webhook.threading, "Thread") as thread_cls:
            srv.process_request(req, ("127.0.0.1", 12345))
        req.settimeout.assert_called_once()
        thread_cls.assert_not_called()
        srv.shutdown_request.assert_called_once_with(req)

    def test_process_request_releases_slots_and_reraises_on_thread_start_failure(self):
        srv = object.__new__(xbot_webhook.WebhookHTTPServer)
        srv.shutdown_request = mock.Mock()
        req = mock.Mock()
        sem = mock.Mock()
        sem.acquire.return_value = True
        with mock.patch.object(xbot_webhook, "_try_acquire_request", return_value=False), mock.patch.object(
            xbot_webhook, "_BUSY_REJECT_SLOTS", sem
        ), mock.patch.object(
            xbot_webhook.threading, "Thread", side_effect=RuntimeError("no threads")
        ):
            with self.assertRaises(RuntimeError):
                srv.process_request(req, ("127.0.0.1", 12345))
        sem.release.assert_called_once()
        srv.shutdown_request.assert_called_once_with(req)

        srv2 = object.__new__(xbot_webhook.WebhookHTTPServer)
        srv2.shutdown_request = mock.Mock()
        req2 = mock.Mock()
        with mock.patch.object(xbot_webhook, "_try_acquire_request", return_value=True), mock.patch.object(
            xbot_webhook, "_release_request"
        ) as release_req, mock.patch.object(
            xbot_webhook.threading, "Thread", side_effect=RuntimeError("no threads")
        ):
            with self.assertRaises(RuntimeError):
                srv2.process_request(req2, ("127.0.0.1", 12346))
        release_req.assert_called_once()
        srv2.shutdown_request.assert_called_once_with(req2)


class ActivityManagementAndDocsTest(WebhookTestBase):
    def _assert_app_call(self, mock_obj, method, path):
        args, kwargs = mock_obj.call_args
        got_method = args[0] if args else kwargs.get("method")
        got_path = args[1] if len(args) > 1 else kwargs.get("path")
        self.assertEqual((got_method, got_path), (method, path))

    def _run_cli(self, argv):
        out, err = io.StringIO(), io.StringIO()
        try:
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                rc = xbot_activity.main(argv)
        except SystemExit as exc:
            rc = exc.code if isinstance(exc.code, int) else 1
        return rc, out.getvalue(), err.getvalue()

    def test_register_webhook_url_hardening_rejects_non_https_ports_and_userinfo(self):
        bad_urls = [
            "http://example.com/webhook",
            "https://example.com:443/webhook",
            "https://example.com:8443/webhook",
            "https://user:pass@example.com/webhook",
            "https://user@example.com/webhook",
            "",
        ]
        with mock.patch.object(xbot_activity, "_app_request") as app_request:
            for url in bad_urls:
                with self.subTest(url=url):
                    with self.assertRaises(xbot_activity.ActivityError):
                        xbot_activity.register_webhook(url)
            app_request.assert_not_called()
            out = xbot_activity.register_webhook("https://example.com/webhook")
        app_request.assert_called_once()
        self._assert_app_call(app_request, "POST", "/webhooks")
        args, kwargs = app_request.call_args
        payload = args[2] if len(args) > 2 else kwargs.get("body")
        self.assertEqual(payload, {"url": "https://example.com/webhook"})

    def test_webhook_list_delete_validate_cli_endpoints(self):
        with mock.patch.object(
            xbot_activity, "_app_request", return_value={"data": [{"id": "1234567890", "valid": True}]}
        ) as app_request:
            rc, out_text, _ = self._run_cli(["webhook-list"])
            self.assertEqual(rc, 0)
            self._assert_app_call(app_request, "GET", "/webhooks")
            self.assertIn("1234567890", out_text)

        with mock.patch.object(xbot_activity, "_app_request", return_value={"deleted": True}) as app_request:
            rc, _, _ = self._run_cli(["webhook-delete", "1234567890"])
            self.assertEqual(rc, 0)
            self._assert_app_call(app_request, "DELETE", "/webhooks/1234567890")

        with mock.patch.object(xbot_activity, "_app_request", return_value={"valid": True}) as app_request:
            rc, _, _ = self._run_cli(["webhook-validate", "1234567890"])
            self.assertEqual(rc, 0)
            self._assert_app_call(app_request, "PUT", "/webhooks/1234567890")

        for cmd in ("webhook-delete", "webhook-validate"):
            for bad_id in ("../admin", "123/456", " 123", "123 456"):
                with self.subTest(cmd=cmd, bad_id=bad_id):
                    with mock.patch.object(xbot_activity, "_app_request") as app_request:
                        rc, _, _ = self._run_cli([cmd, bad_id])
                        self.assertNotEqual(rc, 0)
                        app_request.assert_not_called()

    def test_webhook_cli_register_rejects_bad_url_before_network(self):
        with mock.patch.object(xbot_activity, "_app_request") as app_request:
            rc, _, _ = self._run_cli(["webhook-register", "--url", "http://example.com/webhook"])
        self.assertNotEqual(rc, 0)
        app_request.assert_not_called()

    def test_no_auto_webhook_registration_on_import_receiver_or_adapter(self):
        with mock.patch.object(xbot_activity, "register_webhook", side_effect=AssertionError("auto registration")) as register:
            with self._server() as srv:
                self._crc(srv, TOKEN, "n-auto")
                self._post(srv, _json_bytes(_event()))
            # Adapter trigger mode helper must have no webhook mode.
            adapter = self._load_adapter()
            for raw, expected in (("poll", "poll"), ("stream", "stream"), ("webhook", "poll"), ("", "poll"), ("bogus", "poll")):
                with mock.patch.dict(os.environ, {"XBOT_TRIGGER_MODE": raw}, clear=False):
                    self.assertEqual(adapter._trigger_mode(), expected)
            register.assert_not_called()

    def _load_adapter(self):
        saved = {}
        names = [
            "adapter",
            "gateway",
            "gateway.config",
            "gateway.platforms",
            "gateway.platforms.base",
            "gateway.platforms.event",
        ]
        try:
            import adapter as imported
            return imported
        except Exception:
            pass
        for name in names:
            saved[name] = sys.modules.get(name)
        try:
            gateway = types.ModuleType("gateway")
            config_mod = types.ModuleType("gateway.config")
            platforms_mod = types.ModuleType("gateway.platforms")
            base_mod = types.ModuleType("gateway.platforms.base")
            event_mod = types.ModuleType("gateway.platforms.event")

            class Platform:
                def __init__(self, value="x"):
                    self.value = value

            class PlatformConfig:
                def __init__(self, *args, **kwargs):
                    self.extra = {}

            class SendResult:
                def __init__(self, success=False, message_id=None, error=None, **kwargs):
                    self.success = success
                    self.message_id = message_id
                    self.error = error
                    self.extra = kwargs

            class BasePlatformAdapter:
                def __init__(self, config=None, platform=None):
                    self.config = config
                    self.platform = platform
                    self._connected = False

                def _mark_connected(self):
                    self._connected = True

                def _mark_disconnected(self):
                    self._connected = False

                @classmethod
                def supports_exec_approval_buttons(cls):
                    return False

            class MessageEvent:
                pass

            class MessageType:
                pass

            class SessionSource:
                pass

            config_mod.Platform = Platform
            config_mod.PlatformConfig = PlatformConfig
            base_mod.BasePlatformAdapter = BasePlatformAdapter
            base_mod.SendResult = SendResult
            event_mod.MessageEvent = MessageEvent
            event_mod.MessageType = MessageType
            event_mod.SessionSource = SessionSource
            gateway.config = config_mod
            gateway.platforms = platforms_mod
            platforms_mod.base = base_mod
            platforms_mod.event = event_mod
            sys.modules.update(
                {
                    "gateway": gateway,
                    "gateway.config": config_mod,
                    "gateway.platforms": platforms_mod,
                    "gateway.platforms.base": base_mod,
                    "gateway.platforms.event": event_mod,
                }
            )
            import importlib

            if "adapter" in sys.modules:
                del sys.modules["adapter"]
            adapter_mod = importlib.import_module("adapter")
            return adapter_mod
        finally:
            for name, old in saved.items():
                if old is None:
                    sys.modules.pop(name, None)
                else:
                    sys.modules[name] = old
            if "adapter" in sys.modules and getattr(sys.modules["adapter"], "__name__", "") == "adapter":
                # Keep the successfully loaded module available; its references
                # are to the stub classes but _trigger_mode needs none of them.
                pass

    def test_systemd_unit_uses_dedicated_minimal_webhook_env_and_manifest_host_port(self):
        with open(os.path.join(HERE, "systemd", "xbot-webhook.service"), encoding="utf-8") as fh:
            unit = fh.read()
        env_lines = [
            line.strip()
            for line in unit.splitlines()
            if line.strip().startswith("EnvironmentFile=")
        ]
        self.assertEqual(env_lines, ["EnvironmentFile=%h/.hermes/xbot-webhook.env"])
        self.assertNotIn("EnvironmentFile=%h/.hermes/.env", unit)
        self.assertIn("mode-600", unit)
        self.assertIn("only the webhook signing secret(s)", unit)
        self.assertIn("never the full bot environment", unit)
        with open(os.path.join(HERE, "plugin.yaml"), encoding="utf-8") as fh:
            manifest = fh.read()
        self.assertIn("XBOT_WEBHOOK_HOST", manifest)
        self.assertIn("XBOT_WEBHOOK_PORT", manifest)
        with open(os.path.join(HERE, "README.md"), encoding="utf-8") as fh:
            readme = fh.read()
        for needle in (
            "XBOT_WEBHOOK_HOST",
            "XBOT_WEBHOOK_PORT",
            "xbot-webhook.env",
            "mode-600",
        ):
            self.assertIn(needle, readme)
        for relative in (
            "README.md",
            "SECURITY.md",
            os.path.join("skills", "operate", "SKILL.md"),
        ):
            with open(os.path.join(HERE, relative), encoding="utf-8") as fh:
                text = fh.read().lower()
            self.assertIn("%h/.hermes/xbot-webhook.env", text, relative)
            self.assertIn("mode-600", text, relative)
            self.assertIn("only webhook signing secret(s)", text, relative)

    def test_webhook_rollback_and_secret_custody_documented(self):
        def read(relative):
            with open(os.path.join(HERE, relative), encoding="utf-8") as fh:
                return fh.read()

        readme = read("README.md")
        webhook_start = readme.index("#### Webhook ingress")
        webhook_end = readme.index("\n## ", webhook_start)
        webhook_section = readme[webhook_start:webhook_end].lower()
        for needle in (
            "dedicated minimal mode-600 env file",
            "only webhook signing secret(s)",
            "never the full bot environment",
            "environmentfile=%h/.hermes/xbot-webhook.env",
            "public https url",
            "without an explicit port",
            "answer within 10 seconds",
        ):
            self.assertIn(needle, webhook_section, "README webhook section")

        rollback_start = readme.index("**Rollback runbook (optional webhook):**")
        rollback_end = readme.index("\n\n", rollback_start)
        rollback = readme[rollback_start:rollback_end].lower()
        for needle in (
            "stop the webhook replicas",
            "remove the load-balancer/tunnel route",
            "webhook-delete <webhook_id>",
            "webhook-list",
            "re-subscribe the activity stream",
            "resume poll mode",
            "verify the stream/poll baseline",
            "no automatic registration",
        ):
            self.assertIn(needle, rollback, "README rollback runbook")

        security = read("SECURITY.md")
        bullet_start = security.index("- **Webhook deliveries.**")
        bullet_end = security.find("\n- **", bullet_start + 1)
        bullet = security[bullet_start : bullet_end if bullet_end != -1 else None].lower()
        for needle in (
            "dedicated minimal mode-600 env file",
            "only webhook signing secret(s)",
            "not the full bot environment",
            "webhook-delete",
            "webhook-list",
            "webhook-validate",
            "without an explicit port",
            "rollback stops webhook replicas",
            "stream/poll baseline",
        ):
            self.assertIn(needle, bullet, "SECURITY webhook bullet")

        skill = read(os.path.join("skills", "operate", "SKILL.md"))
        skill_lines = skill.splitlines()
        skill_bullet = next(
            line
            for line in skill_lines
            if line.startswith("- Optional stateless webhook ingress")
        ).lower()
        for needle in (
            "mode-600",
            "%h/.hermes/xbot-webhook.env",
            "only webhook signing secret(s)",
            "webhook-delete",
            "webhook-validate",
            "rollback",
            "stream/poll baseline",
        ):
            self.assertIn(needle, skill_bullet, "operate skill webhook bullet")


if __name__ == "__main__":
    unittest.main()
