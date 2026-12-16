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
import contextlib
import fcntl
import json
import math
import os
import socket
import tempfile
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

import xbot_approval
import xbot_quoted

API_BASE = os.environ.get("XBOT_API_BASE", "https://api.x.com/2")
TOKEN_URL = os.environ.get("XBOT_OAUTH2_TOKEN_URL", "https://api.x.com/2/oauth2/token")
TIMEOUT = float(os.environ.get("XBOT_HTTP_TIMEOUT", "20"))
USER_AGENT = "hermes-xbot/0.6.0"
MAX_TOKEN_LIFETIME_SECONDS = 366 * 24 * 3600
MAX_TOKEN_EXPIRES_AT = 4102444800  # 2100-01-01T00:00:00Z




class OAuth2Error(Exception):
    def __init__(self, message, status=None):
        super().__init__(message)
        if status is None:
            status = xbot_quoted.extract_http_status(message)
        self.status = status


class OAuth2NetworkError(OAuth2Error):
    """Transport failure with no HTTP response (safe redacted reason)."""


def _validate_expires_in(value, message):
    if isinstance(value, bool):
        raise OAuth2Error(message)
    try:
        seconds = int(value)
    except (TypeError, ValueError, OverflowError):
        raise OAuth2Error(message) from None
    if seconds < 0 or seconds > MAX_TOKEN_LIFETIME_SECONDS:
        raise OAuth2Error(message)
    return seconds


def _validate_expires_at(value):
    if isinstance(value, bool):
        raise OAuth2Error("malformed OAuth 2.0 token store")
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        raise OAuth2Error("malformed OAuth 2.0 token store") from None
    if not math.isfinite(parsed) or parsed < 0 or parsed > MAX_TOKEN_EXPIRES_AT:
        raise OAuth2Error("malformed OAuth 2.0 token store")
    return parsed


class RawResponse:
    """Status/header/body-preserving HTTP result for the guarded loop."""

    __slots__ = ("status", "headers", "body", "raw_body")

    def __init__(self, status, headers=None, body="", raw_body=None):
        self.status = int(status or 0)
        self.headers = dict(headers or {})
        self.body = body or ""
        self.raw_body = raw_body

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
            raw_bytes = bytes(raw) if isinstance(raw, (bytes, bytearray)) else None
            if raw_bytes is not None:
                body = raw_bytes.decode("utf-8", errors="replace")
            else:
                body = str(raw or "")
            return RawResponse(int(status), headers, body, raw_body=raw_bytes)
    except HTTPError as exc:
        headers = _headers_dict(getattr(exc, "headers", None))
        try:
            raw = exc.read()
        except Exception:  # noqa: BLE001
            raw = b""
        raw_bytes = bytes(raw) if isinstance(raw, (bytes, bytearray)) else None
        if raw_bytes is not None:
            body = raw_bytes.decode("utf-8", errors="replace")
        else:
            body = str(raw or "")
        return RawResponse(int(exc.code), headers, body, raw_body=raw_bytes)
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


_TOKEN_LOCK = threading.RLock()
_TOKEN_LOCK_DEPTH = threading.local()


@contextlib.contextmanager
def _token_lock():
    """Serialize token-file load/merge/save/refresh across threads and processes."""
    path = token_path() + ".lock"
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    with _TOKEN_LOCK:
        depths = getattr(_TOKEN_LOCK_DEPTH, "depths", None)
        if depths is None:
            depths = {}
            _TOKEN_LOCK_DEPTH.depths = depths
        depth = int(depths.get(path, 0))
        fd = None
        if depth == 0:
            fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX)
            except OSError:
                try:
                    os.close(fd)
                except OSError:
                    pass
                raise
        depths[path] = depth + 1
        try:
            yield
        finally:
            remaining = int(depths.get(path, 1)) - 1
            if remaining <= 0:
                depths.pop(path, None)
                if fd is not None:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_UN)
                    finally:
                        os.close(fd)
            else:
                depths[path] = remaining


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
    if not isinstance(tokens, dict):
        raise TypeError("tokens must be a dict")
    with _token_lock():
        _save_tokens_unlocked(tokens)


def _save_tokens_unlocked(tokens: dict) -> None:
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
    try:
        tokens = load_tokens()
    except OAuth2Error:
        raise
    except (OSError, ValueError, TypeError):
        raise OAuth2Error("malformed OAuth 2.0 token store") from None
    if not isinstance(tokens, dict):
        raise OAuth2Error("malformed OAuth 2.0 token store")
    token = tokens.get("access_token", "")
    if token is None:
        token = ""
    if not isinstance(token, str):
        raise OAuth2Error("malformed OAuth 2.0 token store")
    if not token:
        return ""
    expires_at = tokens.get("expires_at")
    expires_value = 0.0
    if expires_at not in (None, ""):
        expires_value = _validate_expires_at(expires_at)
    if refresh_expired and expires_value and time.time() > expires_value - 120:
        # Refresh failures stay canonical OAuth2Error exceptions (never a
        # silently reused expired token that bypasses 401/cooldown mapping).
        token = refresh()
    return token


def _reusable_refreshed_token(tokens, previous_access):
    access = tokens.get("access_token", "") if isinstance(tokens, dict) else ""
    if not isinstance(access, str) or not access or access == previous_access:
        return ""
    expires_at = tokens.get("expires_at")
    if expires_at not in (None, ""):
        if time.time() >= _validate_expires_at(expires_at):
            return ""
    return access


def refresh() -> str:
    try:
        initial = load_tokens()
    except Exception:  # noqa: BLE001 - corrupted/unreadable token store fails closed
        initial = {}
    if not isinstance(initial, dict):
        initial = {}
    previous_access = initial.get("access_token", "")
    initial_refresh = initial.get("refresh_token") or os.environ.get(
        "XBOT_USER_REFRESH_TOKEN", ""
    )
    client_id, client_secret = _client()
    if not initial_refresh or not client_id:
        raise OAuth2Error(
            "cannot refresh: need XBOT_CLIENT_ID and a refresh_token (run xbot_auth.py login)"
        )
    try:
        with _token_lock():
            tokens = load_tokens()
            if not isinstance(tokens, dict):
                raise OAuth2Error("malformed OAuth 2.0 token store")
            for field in ("access_token", "refresh_token"):
                value = tokens.get(field)
                if value is not None and not isinstance(value, str):
                    raise OAuth2Error("malformed OAuth 2.0 token store")
            if tokens.get("expires_at") not in (None, ""):
                _validate_expires_at(tokens.get("expires_at"))
            reusable = _reusable_refreshed_token(tokens, previous_access)
            if reusable:
                return reusable
            refresh_token = tokens.get("refresh_token") or os.environ.get(
                "XBOT_USER_REFRESH_TOKEN", ""
            )
            if not refresh_token or not client_id:
                raise OAuth2Error(
                    "cannot refresh: need XBOT_CLIENT_ID and a refresh_token (run xbot_auth.py login)"
                )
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
                raw = _raw_http(req, TIMEOUT)
            except OAuth2Error:
                raise
            except Exception:  # noqa: BLE001 - transport failures stay canonical
                raise OAuth2Error("refresh transport error") from None
            if raw.status < 200 or raw.status >= 300:
                try:
                    safe_body = xbot_approval.safe_error(raw.body)
                except Exception:  # noqa: BLE001 - body is best effort
                    safe_body = ""
                raise OAuth2Error(
                    f"refresh HTTP {raw.status}: {safe_body}",
                    status=raw.status,
                ) from None
            try:
                if raw.raw_body is not None:
                    text = raw.raw_body.decode("utf-8")
                elif isinstance(raw.body, str):
                    text = raw.body
                else:
                    text = str(raw.body or "")
                payload = json.loads(text or "{}")
            except (UnicodeDecodeError, TypeError, ValueError, AttributeError):
                raise OAuth2Error(
                    "malformed OAuth 2.0 token refresh response"
                ) from None
            if not isinstance(payload, dict):
                raise OAuth2Error(
                    "malformed OAuth 2.0 token refresh response"
                ) from None
            access = payload.get("access_token")
            if not isinstance(access, str) or not access:
                raise OAuth2Error(
                    "malformed OAuth 2.0 token refresh response"
                ) from None
            for field in ("refresh_token", "scope"):
                value = payload.get(field)
                if value is not None and not isinstance(value, str):
                    raise OAuth2Error(
                        "malformed OAuth 2.0 token refresh response"
                    ) from None
            expires_in = payload.get("expires_in")
            if expires_in not in (None, ""):
                _validate_expires_in(
                    expires_in,
                    "malformed OAuth 2.0 token refresh response",
                )
            try:
                store_response(payload, client_id)
            except OAuth2Error:
                raise
            except (OSError, ValueError, TypeError):
                raise OAuth2Error(
                    "unable to store OAuth 2.0 token refresh response"
                ) from None
            return access
    except OAuth2Error:
        raise
    except (OSError, ValueError, TypeError, OverflowError):
        raise OAuth2Error("unable to access OAuth 2.0 token store") from None


def store_response(payload: dict, client_id: str = "") -> None:
    if not isinstance(payload, dict):
        raise OAuth2Error("malformed OAuth 2.0 token response")
    for field in ("access_token", "refresh_token", "scope"):
        value = payload.get(field)
        if value is not None and not isinstance(value, str):
            raise OAuth2Error("malformed OAuth 2.0 token response")
    expires_at = None
    expires_in = payload.get("expires_in")
    if expires_in not in (None, ""):
        expires_value = _validate_expires_in(
            expires_in, "malformed OAuth 2.0 token response"
        )
        expires_at = int(time.time()) + expires_value
        if expires_at > MAX_TOKEN_EXPIRES_AT:
            raise OAuth2Error("malformed OAuth 2.0 token response")
    try:
        with _token_lock():
            tokens = load_tokens()
            if not isinstance(tokens, dict):
                raise OAuth2Error("malformed OAuth 2.0 token store")
            if tokens.get("expires_at") not in (None, ""):
                _validate_expires_at(tokens.get("expires_at"))
            if payload.get("access_token"):
                tokens["access_token"] = payload["access_token"]
            if payload.get("refresh_token"):
                tokens["refresh_token"] = payload["refresh_token"]
            if expires_at is not None:
                tokens["expires_at"] = expires_at
            if payload.get("scope"):
                tokens["scope"] = payload["scope"]
            if client_id:
                tokens["client_id"] = client_id
            save_tokens(tokens)
    except OAuth2Error:
        raise
    except (OSError, ValueError, TypeError, OverflowError):
        raise OAuth2Error(
            "unable to store OAuth 2.0 token refresh response"
        ) from None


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
