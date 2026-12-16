"""xbot_oauth2: OAuth 2.0 user-context tokens for the X API.

New X apps cannot use OAuth 1.0a (disabled for newly created apps; cutoff
already in effect; retires 2027-03-31), so posting and mention reads go through
an OAuth 2.0 user access token with automatic refresh. Legacy OAuth 1.0a remains
only for existing apps; its removal is a future focused cleanup tracked in
issue #17.

Token storage: XBOT_TOKEN_FILE or ~/.hermes/xbot/oauth2.json, written atomically.
Env fallbacks: XBOT_USER_ACCESS_TOKEN, XBOT_USER_REFRESH_TOKEN,
XBOT_CLIENT_ID, XBOT_CLIENT_SECRET.
"""
from __future__ import annotations

import base64
import json
import os
import socket
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

import xbot_approval
import xbot_quoted

API_BASE = os.environ.get("XBOT_API_BASE", "https://api.x.com/2")
TOKEN_URL = os.environ.get("XBOT_OAUTH2_TOKEN_URL", "https://api.x.com/2/oauth2/token")
TIMEOUT = float(os.environ.get("XBOT_HTTP_TIMEOUT", "20"))
USER_AGENT = "hermes-xbot/0.5.19"


class OAuth2Error(Exception):
    def __init__(self, message, status=None):
        super().__init__(message)
        self.status = status


def token_path() -> str:
    configured = os.environ.get("XBOT_TOKEN_FILE")
    if configured:
        return os.path.expanduser(configured)
    return os.path.join(os.path.expanduser("~"), ".hermes", "xbot", "oauth2.json")


def load_tokens() -> dict:
    try:
        with open(token_path(), "r", encoding="utf-8") as fh:
            data = json.load(fh)
        return data if isinstance(data, dict) else {}
    except (FileNotFoundError, ValueError, OSError):
        return {}


def save_tokens(tokens: dict) -> None:
    path = token_path()
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=directory, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(tokens, fh, indent=2, sort_keys=True)
        os.replace(tmp, path)
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
    finally:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except OSError:
                pass


def has_user_token() -> bool:
    if os.environ.get("XBOT_USER_ACCESS_TOKEN"):
        return True
    return bool(load_tokens().get("access_token"))


def get_app_bearer_token() -> str:
    return os.environ.get("XBOT_APP_BEARER_TOKEN", "").strip()


def has_app_bearer_token() -> bool:
    return bool(get_app_bearer_token())


def _client():
    return os.environ.get("XBOT_CLIENT_ID", ""), os.environ.get("XBOT_CLIENT_SECRET", "")


def _basic_auth(client_id: str, client_secret: str) -> str:
    raw = f"{client_id}:{client_secret}".encode("utf-8")
    return "Basic " + base64.b64encode(raw).decode("ascii")


def get_access_token() -> str:
    env_token = os.environ.get("XBOT_USER_ACCESS_TOKEN")
    if env_token:
        return env_token
    tokens = load_tokens()
    token = tokens.get("access_token", "")
    if not token:
        return ""
    expires_at = tokens.get("expires_at") or 0
    if expires_at and time.time() > expires_at - 120:
        try:
            token = refresh()
        except Exception:  # noqa: BLE001 - caller will surface the 401
            pass
    return token


def refresh() -> str:
    tokens = load_tokens()
    refresh_token = tokens.get("refresh_token") or os.environ.get("XBOT_USER_REFRESH_TOKEN", "")
    client_id, client_secret = _client()
    if not refresh_token or not client_id:
        raise OAuth2Error("cannot refresh: need XBOT_CLIENT_ID and a refresh_token (run xbot_auth.py login)")
    body = {"grant_type": "refresh_token", "refresh_token": refresh_token}
    headers = {
        "Content-Type": "application/x-www-form-urlencoded",
        "Accept": "application/json",
        "User-Agent": USER_AGENT,
    }
    if client_secret:
        # Confidential clients authenticate at the token endpoint with Basic.
        headers["Authorization"] = _basic_auth(client_id, client_secret)
    else:
        body["client_id"] = client_id
    data = urlencode(body).encode("utf-8")
    req = Request(TOKEN_URL, data=data, headers=headers, method="POST")
    try:
        with urlopen(req, timeout=TIMEOUT) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
    except HTTPError as exc:
        body = xbot_approval.safe_error(exc.read().decode(errors="replace"))
        raise OAuth2Error(f"refresh HTTP {exc.code}: {body}", status=exc.code)
    except (TimeoutError, socket.timeout):
        raise OAuth2Error("timeout during OAuth 2.0 token refresh")
    except URLError as exc:
        if xbot_quoted.is_timeout_reason(exc.reason):
            raise OAuth2Error("timeout during OAuth 2.0 token refresh")
        raise OAuth2Error(f"refresh network error: {xbot_approval.safe_error(exc.reason)}")
    store_response(payload, client_id)
    return payload.get("access_token", "")


def store_response(payload: dict, client_id: str = "") -> None:
    tokens = load_tokens()
    if payload.get("access_token"):
        tokens["access_token"] = payload["access_token"]
    if payload.get("refresh_token"):
        tokens["refresh_token"] = payload["refresh_token"]
    if payload.get("expires_in"):
        tokens["expires_at"] = int(time.time()) + int(payload["expires_in"])
    if payload.get("scope"):
        tokens["scope"] = payload["scope"]
    if client_id:
        tokens["client_id"] = client_id
    save_tokens(tokens)


def _do(method, path, query, json_body, token):
    base = API_BASE.rstrip("/") + path
    params = {k: v for k, v in (query or {}).items() if v is not None}
    url = base + ("?" + urlencode(params, quote_via=quote) if params else "")
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json", "User-Agent": USER_AGENT}
    data = None
    if json_body is not None:
        data = json.dumps(json_body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = Request(url, data=data, headers=headers, method=method.upper())
    try:
        with urlopen(req, timeout=TIMEOUT) as resp:
            return json.loads(resp.read().decode("utf-8") or "{}")
    except HTTPError as exc:
        body = xbot_approval.safe_error(
            exc.read().decode("utf-8", errors="replace")
        )
        raise OAuth2Error(f"HTTP {exc.code} on {method} {path}: {body}", status=exc.code)
    except (TimeoutError, socket.timeout):
        raise OAuth2Error(f"timeout on {method} {path}")
    except URLError as exc:
        if xbot_quoted.is_timeout_reason(exc.reason):
            raise OAuth2Error(f"timeout on {method} {path}")
        raise OAuth2Error(f"network error on {method} {path}: {xbot_approval.safe_error(exc.reason)}")


def request(method, path, query=None, json_body=None):
    token = get_access_token()
    if not token:
        raise OAuth2Error("no OAuth 2.0 user token; run `python3 xbot_auth.py login`")
    try:
        return _do(method, path, query, json_body, token)
    except OAuth2Error as exc:
        if getattr(exc, "status", None) != 401 and "HTTP 401" not in str(exc):
            raise
        try:
            token = refresh()  # one retry after a refresh
        except OAuth2Error:
            # Preserve the initial 401 even when refresh is impossible (e.g.
            # missing client id/refresh token). Never propagate raw error bodies.
            raise OAuth2Error(
                f"HTTP 401 on {method} {path} (token refresh failed)",
                status=401,
            ) from None
        return _do(method, path, query, json_body, token)
