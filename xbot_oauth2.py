"""xbot_oauth2: OAuth 2.0 user-context tokens for the X API.

New X apps cannot use OAuth 1.0a (disabled for newly created apps; cutoff
already in effect; retires 2027-03-31), so posting and mention reads go through
an OAuth 2.0 user access token with automatic refresh. Legacy OAuth 1.0a remains
only for existing apps; its removal is a future focused cleanup tracked in
issue #17.

This module exposes a status/header-preserving transport (``send_api``) used by
``xbot_xapi.request``'s single guarded attempt loop. It performs no hidden 401
retry of API calls: every attempt reserves/observes through the shared rate
limiter, and the caller refreshes once explicitly.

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
        if status is None:
            status = xbot_quoted.extract_http_status(message)
        self.status = status


class OAuth2NetworkError(OAuth2Error):
    """Transport failure with no HTTP response (safe redacted reason)."""


class RawResponse:
    """Status/header/body-preserving HTTP result for the guarded loop."""

    __slots__ = ("status", "headers", "body")

    def __init__(self, status, headers=None, body=""):
        self.status = int(status or 0)
        self.headers = dict(headers or {})
        self.body = body or ""

    def __repr__(self):  # pragma: no cover - debug helper, never secrets
        return f"RawResponse(status={self.status}, headers={len(self.headers)})"


def _headers_dict(headers) -> dict:
    out = {}
    if headers is None:
        return out
    items = None
    if hasattr(headers, "items"):
        try:
            items = list(headers.items())
        except Exception:  # noqa: BLE001
            items = None
    for key, value in items or []:
        if value is None:
            continue
        out[str(key).strip().lower()] = str(value).strip()
    return out


def _raw_http(req, timeout=None):
    try:
        with urlopen(req, timeout=TIMEOUT if timeout is None else timeout) as resp:
            status = getattr(resp, "status", None)
            if status is None:
                try:
                    status = resp.getcode()
                except Exception:  # noqa: BLE001
                    status = None
            if status is None:
                status = 200
            headers = _headers_dict(getattr(resp, "headers", None))
            raw = resp.read()
            if isinstance(raw, (bytes, bytearray)):
                body = bytes(raw).decode("utf-8", errors="replace")
            else:
                body = str(raw or "")
            return RawResponse(int(status), headers, body)
    except HTTPError as exc:
        headers = _headers_dict(getattr(exc, "headers", None))
        try:
            raw = exc.read()
        except Exception:  # noqa: BLE001
            raw = b""
        if isinstance(raw, (bytes, bytearray)):
            body = bytes(raw).decode("utf-8", errors="replace")
        else:
            body = str(raw or "")
        return RawResponse(int(exc.code), headers, body)
    except URLError as exc:
        reason = getattr(exc, "reason", exc)
        text = xbot_approval.safe_error(str(reason), 200)
        if isinstance(reason, (TimeoutError, socket.timeout)) or xbot_quoted.is_timeout_reason(reason):
            raise OAuth2NetworkError(f"timeout: {text}") from None
        raise OAuth2NetworkError(f"network error: {text}") from None
    except (TimeoutError, OSError) as exc:
        text = xbot_approval.safe_error(str(exc), 200)
        if isinstance(exc, (TimeoutError, socket.timeout)) or xbot_quoted.is_timeout_reason(exc):
            raise OAuth2NetworkError(f"timeout: {text}") from None
        raise OAuth2NetworkError(f"network error: {text}") from None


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


def get_access_token(*, refresh_expired: bool = True) -> str:
    env_token = os.environ.get("XBOT_USER_ACCESS_TOKEN")
    if env_token:
        return env_token
    tokens = load_tokens()
    token = tokens.get("access_token", "")
    if not token:
        return ""
    expires_at = tokens.get("expires_at") or 0
    if refresh_expired and expires_at and time.time() > expires_at - 120:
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
    raw = _raw_http(req, TIMEOUT)
    if raw.status < 200 or raw.status >= 300:
        safe_body = xbot_approval.safe_error(raw.body)
        raise OAuth2Error(
            f"refresh HTTP {raw.status}: {safe_body}", status=raw.status
        )
    try:
        payload = json.loads(raw.body or "{}")
    except (TypeError, ValueError):
        raise OAuth2Error("refresh returned invalid JSON")
    if not isinstance(payload, dict):
        raise OAuth2Error("refresh returned invalid payload")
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
    """Compatibility single-attempt helper preserving HTTP status on errors."""
    base = API_BASE.rstrip("/") + path
    params = {k: v for k, v in (query or {}).items() if v is not None}
    url = base + ("?" + urlencode(params, quote_via=quote) if params else "")
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "User-Agent": USER_AGENT,
    }
    data = None
    if json_body is not None:
        data = json.dumps(json_body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = Request(url, data=data, headers=headers, method=method.upper())
    raw = _raw_http(req, TIMEOUT)
    if raw.status < 200 or raw.status >= 300:
        safe_body = xbot_approval.safe_error(raw.body)
        raise OAuth2Error(
            f"HTTP {raw.status} on {method} {path}: {safe_body}",
            status=raw.status,
        )
    try:
        return json.loads(raw.body or "{}")
    except (TypeError, ValueError):
        raise OAuth2Error(
            f"invalid JSON on {method} {path}", status=raw.status
        ) from None


def send_api(method, path, query=None, json_body=None, token=None):
    """Perform one API request and preserve status/headers/body (no retry)."""
    if token is None:
        token = get_access_token(refresh_expired=False)
    if not token:
        raise OAuth2Error("no OAuth 2.0 user token; run `python3 xbot_auth.py login`")
    base = API_BASE.rstrip("/") + path
    params = {k: v for k, v in (query or {}).items() if v is not None}
    url = base + ("?" + urlencode(params, quote_via=quote) if params else "")
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "User-Agent": USER_AGENT,
    }
    data = None
    if json_body is not None:
        data = json.dumps(json_body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = Request(url, data=data, headers=headers, method=method.upper())
    return _raw_http(req, TIMEOUT)


def request(method, path, query=None, json_body=None):
    """Compatibility entry point: delegate to the single guarded xapi loop."""
    import xbot_xapi

    return xbot_xapi.request(method, path, query, json_body, auth="oauth2")
