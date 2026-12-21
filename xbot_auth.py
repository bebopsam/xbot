"""xbot_auth: OAuth 2.0 Authorization Code + PKCE login for the bot account.

Run this on your desktop, logged into the browser as the BOT account:

    XBOT_CLIENT_ID=... XBOT_CLIENT_SECRET=... python3 xbot_auth.py login

It opens the authorize URL, captures the loopback callback, exchanges the code,
and stores access + refresh tokens in ~/.hermes/xbot/oauth2.json.

Scopes default to: tweet.read tweet.write users.read like.read like.write offline.access
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import secrets
import sys
import tempfile
import webbrowser
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, quote, urlencode, urlparse
from urllib.request import Request, urlopen

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import xbot_oauth2

AUTH_URL = os.environ.get("XBOT_OAUTH2_AUTH_URL", "https://x.com/i/oauth2/authorize")
DEFAULT_SCOPES = "tweet.read tweet.write users.read like.read like.write offline.access"


def challenge_for(verifier: str) -> str:
    digest = hashlib.sha256(verifier.encode("utf-8")).digest()
    return base64.urlsafe_b64encode(digest).decode("ascii").rstrip("=")


def pkce_pair():
    verifier = secrets.token_urlsafe(64)[:128]
    return verifier, challenge_for(verifier)


def authorize_url(client_id, redirect_uri, scopes, state, challenge):
    query = {
        "response_type": "code",
        "client_id": client_id,
        "redirect_uri": redirect_uri,
        "scope": scopes,
        "state": state,
        "code_challenge": challenge,
        "code_challenge_method": "S256",
    }
    return AUTH_URL + "?" + urlencode(query, quote_via=quote)


def exchange(client_id, client_secret, code, redirect_uri, verifier):
    body = {
        "grant_type": "authorization_code",
        "code": code,
        "redirect_uri": redirect_uri,
        "code_verifier": verifier,
    }
    headers = {
        "Content-Type": "application/x-www-form-urlencoded",
        "Accept": "application/json",
    }
    if client_secret:
        raw = f"{client_id}:{client_secret}".encode()
        headers["Authorization"] = "Basic " + base64.b64encode(raw).decode("ascii")
    else:
        body["client_id"] = client_id
    data = urlencode(body).encode("utf-8")
    req = Request(xbot_oauth2.TOKEN_URL, data=data, headers=headers, method="POST")
    try:
        with urlopen(req, timeout=30) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
    except HTTPError as exc:
        raw = exc.read()
        detail = "[redacted]"
        try:
            payload = json.loads(raw.decode("utf-8"))
            code = payload.get("error") if isinstance(payload, dict) else None
            if isinstance(code, str) and code in xbot_oauth2._OAUTH_ERROR_CODES:
                detail = f"{code} [redacted]"
        except (UnicodeError, ValueError, TypeError):
            pass
        raise SystemExit(f"token exchange failed: HTTP {exc.code} {detail}")
    except URLError as exc:
        raise SystemExit(f"token exchange network error: {type(exc.reason).__name__}")
    xbot_oauth2.store_response(payload, client_id)
    return payload


def login(client_id, client_secret, redirect_uri, scopes, port):
    verifier, challenge = pkce_pair()
    state = secrets.token_urlsafe(16)
    url = authorize_url(client_id, redirect_uri, scopes, state, challenge)
    print("Open this URL while logged in as the BOT account:\n\n" + url + "\n", flush=True)
    try:
        webbrowser.open(url)
    except Exception:  # noqa: BLE001, S110 - headless is fine
        pass

    captured = {}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def do_GET(self):
            params = parse_qs(urlparse(self.path).query, keep_blank_values=True)
            state_values = params.get("state") or []
            code_values = params.get("code") or []
            received_state = state_values[0] if len(state_values) == 1 else ""
            if not received_state or not hmac.compare_digest(
                received_state.encode("utf-8"), state.encode("utf-8")
            ):
                self.send_response(400)
                self.end_headers()
                self.wfile.write(b"state mismatch")
                return
            captured["code"] = code_values[0] if len(code_values) == 1 else ""
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.end_headers()
            self.wfile.write(b"<h1>Authorized</h1><p>You can close this window.</p>")

    server = HTTPServer(("127.0.0.1", port), Handler)
    try:
        server.handle_request()
    finally:
        server.server_close()
    if not captured.get("code"):
        raise SystemExit("no authorization code received")
    payload = exchange(client_id, client_secret, captured["code"], redirect_uri, verifier)
    print(json.dumps({"saved": xbot_oauth2.token_path(), "scope": payload.get("scope", "")}, indent=2))


def _is_http_url(text: str) -> bool:
    return text.lower().startswith(("http://", "https://"))


def parse_code(pasted: str) -> str:
    """Accept a full redirect URL or a bare authorization code."""
    pasted = (pasted or "").strip()
    if _is_http_url(pasted):
        codes = parse_qs(urlparse(pasted).query, keep_blank_values=True).get("code") or []
        return codes[0] if len(codes) == 1 else ""
    return pasted


def pending_path() -> str:
    return os.environ.get(
        "XBOT_OAUTH2_PENDING",
        os.path.join(os.path.expanduser("~"), ".hermes", "xbot", "oauth2-pending.json"),
    )


def login_start(client_id: str, redirect_uri: str, scopes: str, path: str = "") -> None:
    """Print the authorize URL and persist PKCE state for a later finish step."""
    verifier, challenge = pkce_pair()
    state = secrets.token_urlsafe(16)
    url = authorize_url(client_id, redirect_uri, scopes, state, challenge)
    target = path or pending_path()
    parent = os.path.dirname(target) or "."
    existed = os.path.exists(parent)
    os.makedirs(parent, mode=0o700, exist_ok=True)
    if not existed:
        try:
            os.chmod(parent, 0o700)
        except OSError:
            pass
    fd, tmp = tempfile.mkstemp(dir=parent, prefix=".oauth2-pending-", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            os.fchmod(fh.fileno(), 0o600)
            json.dump(
                {"verifier": verifier, "state": state, "redirect_uri": redirect_uri, "scopes": scopes},
                fh,
            )
            fh.flush()
        os.replace(tmp, target)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    print(url, flush=True)


def login_finish(pasted: str, path: str = "") -> None:
    """Exchange a pasted redirect URL/code; uses the client id/secret from the environment."""
    target = path or pending_path()
    with open(target, encoding="utf-8") as fh:
        pending = json.load(fh)
    pasted = (pasted or "").strip()
    if not _is_http_url(pasted):
        if any(ch in pasted for ch in ("?", "=", "/", "\\", "&")) or ":" in pasted:
            raise SystemExit("state mismatch")
    code = parse_code(pasted)
    if not code:
        raise SystemExit("no authorization code in input")
    if _is_http_url(pasted):
        expected_state = str(pending.get("state") or "")
        state_values = parse_qs(urlparse(pasted).query, keep_blank_values=True).get("state") or []
        state = state_values[0] if len(state_values) == 1 else ""
        if (
            not expected_state
            or not state
            or not hmac.compare_digest(state.encode("utf-8"), expected_state.encode("utf-8"))
        ):
            raise SystemExit("state mismatch")
    client_id = os.environ.get("XBOT_CLIENT_ID", "")
    client_secret = os.environ.get("XBOT_CLIENT_SECRET", "")
    if not client_id:
        raise SystemExit("XBOT_CLIENT_ID is not set")
    payload = exchange(
        client_id, client_secret, code, pending["redirect_uri"], pending["verifier"]
    )
    os.remove(target)
    print(json.dumps({"saved": xbot_oauth2.token_path(), "scope": payload.get("scope", "")}, indent=2))


def _flag(argv, name):
    if name in argv:
        index = argv.index(name)
        if index + 1 < len(argv):
            return argv[index + 1]
    return ""


def main(argv=None):
    argv = argv if argv is not None else sys.argv[1:]
    port = int(os.environ.get("XBOT_OAUTH2_PORT", "8721"))
    redirect_uri = os.environ.get("XBOT_REDIRECT_URI", f"http://127.0.0.1:{port}/callback")
    scopes = os.environ.get("XBOT_SCOPES", DEFAULT_SCOPES)
    if argv and argv[0] == "login-start":
        client_id = _flag(argv, "--client-id") or os.environ.get("XBOT_AUTH_CLIENT_ID", "")
        if not client_id:
            print("usage: python3 xbot_auth.py login-start --client-id <real client id>")
            return 2
        login_start(client_id, redirect_uri, scopes, _flag(argv, "--pending"))
        return 0
    if argv and argv[0] == "login-finish":
        pasted = _flag(argv, "--redirect") or sys.stdin.readline().strip()
        login_finish(pasted, _flag(argv, "--pending"))
        return 0
    if not argv or argv[0] != "login":
        print(
            "usage: python3 xbot_auth.py login | login-start --client-id <id> | login-finish --redirect <url>"
        )
        return 2
    client_id = os.environ.get("XBOT_CLIENT_ID", "")
    client_secret = os.environ.get("XBOT_CLIENT_SECRET", "")
    if not client_id:
        print("set XBOT_CLIENT_ID first")
        return 2
    login(client_id, client_secret, redirect_uri, scopes, port)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
