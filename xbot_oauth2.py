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

Token storage: XBOT_TOKEN_FILE or ~/.hermes/xbot/oauth2.json (mode 600), written
atomically. Token material stays in that file; only the refresh claim uuid,
revision, lineage fingerprint, and enum state live in the profile SQLite store
using its fenced lease discipline. Refresh is a crash-safe CAS state machine:
claimed(uuid) -> settled(new) with startup recovery of a pending rotated token.
Env fallbacks: XBOT_USER_ACCESS_TOKEN, XBOT_USER_REFRESH_TOKEN,
XBOT_CLIENT_ID, XBOT_CLIENT_SECRET, XBOT_USER_ID, XBOT_OAUTH_SEED.
"""
from __future__ import annotations

import base64
import contextlib
import fcntl
import hashlib
import hmac
import json
import math
import os
import secrets
import socket
import tempfile
import threading
import time
import uuid
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

import xbot_approval
import xbot_quoted

API_BASE = os.environ.get("XBOT_API_BASE", "https://api.x.com/2")
TOKEN_URL = os.environ.get("XBOT_OAUTH2_TOKEN_URL", "https://api.x.com/2/oauth2/token")
TIMEOUT = float(os.environ.get("XBOT_HTTP_TIMEOUT", "20"))
USER_AGENT = "hermes-xbot/0.6.7"
MAX_TOKEN_LIFETIME_SECONDS = 366 * 24 * 3600
MAX_TOKEN_EXPIRES_AT = 4102444800  # 2100-01-01T00:00:00Z
CLAIM_TTL_SECONDS = max(1, int(float(os.environ.get("XBOT_OAUTH_CLAIM_TTL", "120"))))
REFRESH_REUSE_WINDOW_SECONDS = 10.0
TOKEN_STATES = ("idle", "refreshing", "ready", "error")
_TOKEN_STATE_KEY_PREFIX = "oauth2_token_state:"
_OAUTH_LEASE_PREFIX = "oauth2_refresh:"
_OAUTH_ERROR_CODES = frozenset(
    {
        "access_denied",
        "expired_token",
        "insufficient_scope",
        "invalid_client",
        "invalid_grant",
        "invalid_request",
        "invalid_scope",
        "invalid_token",
        "server_error",
        "temporarily_unavailable",
        "unauthorized_client",
        "unsupported_grant_type",
    }
)


def _effective_claim_ttl():
    # Keep the claim alive beyond the hard HTTP timeout so a slow exchange
    # cannot be stolen by a second process while its owner is still alive.
    try:
        timeout = float(TIMEOUT)
    except (TypeError, ValueError):
        timeout = 20.0
    return max(max(1, int(CLAIM_TTL_SECONDS)), int(timeout) + 60)


def _token_endpoint_error_suffix(raw):
    """Return only an allowlisted OAuth error code; never echo raw bodies."""
    body = getattr(raw, "raw_body", None)
    if body is None:
        body = getattr(raw, "body", b"")
    try:
        if isinstance(body, (bytes, bytearray)):
            text = bytes(body).decode("utf-8")
        elif isinstance(body, str):
            text = body
        else:
            return ""
        payload = json.loads(text or "{}")
    except (UnicodeDecodeError, TypeError, ValueError, AttributeError):
        return ""
    if not isinstance(payload, dict):
        return ""
    code = payload.get("error")
    if isinstance(code, str) and code in _OAUTH_ERROR_CODES:
        return f": {code}"
    return ""


class OAuth2Error(Exception):
    def __init__(self, message, status=None):
        super().__init__(message)
        if status is None:
            status = xbot_quoted.extract_http_status(message)
        self.status = status
        self.transient = False
        self.error_type = ""


class OAuth2NetworkError(OAuth2Error):
    """Transport failure with no HTTP response (safe redacted reason)."""


class OAuth2ResponseError(OAuth2Error):
    """Malformed/untrusted token-endpoint response (typed, safe message)."""


class OAuth2LineageError(OAuth2Error):
    """Stored token record belongs to a different lineage/app identity."""


def _validate_expires_in(value, message):
    if isinstance(value, bool) or not isinstance(value, int):
        raise OAuth2Error(message)
    seconds = value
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


def _validate_token_payload(
    payload, message, *, require_access=True, require_refresh=False
):
    """Validate a token-endpoint body before trusting or persisting it."""
    if not isinstance(payload, dict):
        raise OAuth2ResponseError(message)
    access = payload.get("access_token")
    if require_access:
        if not isinstance(access, str) or not access:
            raise OAuth2ResponseError(message)
        try:
            access.encode("utf-8")
        except UnicodeError:
            raise OAuth2ResponseError(message) from None
    for field in ("refresh_token",):
        if field in payload or (field == "refresh_token" and require_refresh):
            value = payload.get(field)
            if not isinstance(value, str) or not value:
                raise OAuth2ResponseError(message)
            try:
                value.encode("utf-8")
            except UnicodeError:
                raise OAuth2ResponseError(message) from None
    if "scope" in payload:
        value = payload.get("scope")
        if not isinstance(value, str):
            raise OAuth2ResponseError(message)
    if "token_type" in payload:
        value = payload.get("token_type")
        if not isinstance(value, str):
            raise OAuth2ResponseError(message)
    expires_at = None
    if "expires_in" in payload:
        value = payload.get("expires_in")
        if isinstance(value, bool) or not isinstance(value, int):
            raise OAuth2ResponseError(message)
        if value < 0 or value > MAX_TOKEN_LIFETIME_SECONDS:
            raise OAuth2ResponseError(message)
        expires_at = int(time.time()) + value
        if expires_at > MAX_TOKEN_EXPIRES_AT:
            raise OAuth2ResponseError(message)
    return {
        "access_token": access if require_access else None,
        "refresh_token": payload.get("refresh_token"),
        "scope": payload.get("scope"),
        "expires_at": expires_at,
    }


class RawResponse:
    """Status/header/body-preserving HTTP result for the guarded loop."""

    __slots__ = ("body", "headers", "raw_body", "status")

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
    """Serialize token-file load/merge/save across threads and processes."""
    path = token_path() + ".lock"
    directory = os.path.dirname(path) or "."
    existed = os.path.exists(directory)
    os.makedirs(directory, mode=0o700, exist_ok=True)
    if not existed:
        try:
            os.chmod(directory, 0o700)
        except OSError:
            pass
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


def _metadata_state_dir(profile_home=None) -> str:
    """Resolve the profile store directory backing token refresh metadata.

    Explicit XBOT_STATE_DIR wins, then the active profile (caller or rate-limit
    context), then the token-file directory (profile/xbot layout), then the
    default Hermes state dir. Tests with only XBOT_TOKEN_FILE never touch the
    operator's real state directory.
    """
    configured = os.environ.get("XBOT_STATE_DIR", "").strip()
    if configured:
        return os.path.abspath(os.path.expanduser(configured))
    if profile_home is not None and str(profile_home).strip():
        import xbot_settings

        return os.path.abspath(
            os.path.expanduser(xbot_settings.resolve_state_dir(str(profile_home)))
        )
    try:
        import xbot_rate_limit

        scoped = xbot_rate_limit.current_profile_home()
    except Exception:  # noqa: BLE001
        scoped = None
    if scoped:
        import xbot_settings

        return os.path.abspath(
            os.path.expanduser(xbot_settings.resolve_state_dir(str(scoped)))
        )
    configured_token = os.environ.get("XBOT_TOKEN_FILE", "").strip()
    if configured_token:
        directory = os.path.dirname(
            os.path.abspath(os.path.expanduser(configured_token))
        )
        if os.path.basename(directory) == "xbot":
            return directory
        return os.path.join(directory, "xbot")
    import xbot_settings

    return os.path.abspath(os.path.expanduser(xbot_settings.resolve_state_dir()))


def _token_key(path=None) -> str:
    path = path or token_path()
    real = os.path.realpath(os.path.abspath(os.path.expanduser(path)))
    return hashlib.sha256(real.encode("utf-8")).hexdigest()


def _meta_key(path=None) -> str:
    return _TOKEN_STATE_KEY_PREFIX + _token_key(path)


def _lease_name(path=None) -> str:
    return _OAUTH_LEASE_PREFIX + _token_key(path)[:40]


def _open_meta_store(profile_home=None):
    import xbot_store

    return xbot_store.open_store(
        state_dir=_metadata_state_dir(profile_home=profile_home)
    )


def _read_meta_conn(conn, profile_id, key) -> dict:
    row = conn.execute(
        "SELECT value FROM state_kv WHERE profile_id=? AND key=?",
        (profile_id, key),
    ).fetchone()
    if row is None:
        return {}
    try:
        value = json.loads(str(row["value"] or "{}"))
    except (TypeError, ValueError, KeyError, IndexError):
        return {}
    return value if isinstance(value, dict) else {}


def _write_meta_conn(conn, profile_id, key, meta, now) -> None:
    payload = json.dumps(meta, sort_keys=True, separators=(",", ":"))
    row = conn.execute(
        "SELECT 1 FROM state_kv WHERE profile_id=? AND key=?",
        (profile_id, key),
    ).fetchone()
    if row is not None:
        conn.execute(
            "UPDATE state_kv SET value=?, updated_at=? WHERE profile_id=? AND key=?",
            (payload, int(now), profile_id, key),
        )
    else:
        conn.execute(
            "INSERT INTO state_kv(profile_id, key, value, updated_at)"
            " VALUES(?,?,?,?)",
            (profile_id, key, payload, int(now)),
        )


def _read_lease_conn(conn, profile_id, lease_name):
    row = conn.execute(
        "SELECT owner, fencing_token, expires_at, updated_at FROM leases"
        " WHERE profile_id=? AND lease_name=?",
        (profile_id, lease_name),
    ).fetchone()
    if row is None:
        return None
    return {
        "owner": str(row["owner"] or ""),
        "fencing_token": int(row["fencing_token"] or 0),
        "expires_at": int(row["expires_at"] or 0),
        "updated_at": int(row["updated_at"] or 0),
    }


def _upsert_lease_conn(conn, profile_id, lease_name, owner, fence, expires, now):
    row = conn.execute(
        "SELECT 1 FROM leases WHERE profile_id=? AND lease_name=?",
        (profile_id, lease_name),
    ).fetchone()
    if row is not None:
        conn.execute(
            "UPDATE leases SET owner=?, fencing_token=?, expires_at=?, updated_at=?"
            " WHERE profile_id=? AND lease_name=?",
            (owner, int(fence), int(expires), int(now), profile_id, lease_name),
        )
    else:
        conn.execute(
            "INSERT INTO leases(profile_id, lease_name, owner, fencing_token,"
            " expires_at, updated_at) VALUES(?,?,?,?,?,?)",
            (profile_id, lease_name, owner, int(fence), int(expires), int(now)),
        )


def _delete_lease_conn(conn, profile_id, lease_name, owner=None):
    if owner is None:
        conn.execute(
            "DELETE FROM leases WHERE profile_id=? AND lease_name=?",
            (profile_id, lease_name),
        )
    else:
        conn.execute(
            "DELETE FROM leases WHERE profile_id=? AND lease_name=? AND owner=?",
            (profile_id, lease_name, owner),
        )


_ACTIVE_CLAIMS_LOCK = threading.Lock()
_ACTIVE_CLAIMS = set()


def _remember_active_claim(claim_uuid):
    with _ACTIVE_CLAIMS_LOCK:
        _ACTIVE_CLAIMS.add(claim_uuid)


def _forget_active_claim(claim_uuid):
    with _ACTIVE_CLAIMS_LOCK:
        _ACTIVE_CLAIMS.discard(claim_uuid)


def _claim_is_locally_active(claim_uuid):
    with _ACTIVE_CLAIMS_LOCK:
        return claim_uuid in _ACTIVE_CLAIMS


def _claim_owner_alive(meta, claim):
    """True/False when ownership is known; None when legacy owner pid is absent."""
    if not claim:
        return False
    try:
        pid = int((meta or {}).get("claim_pid") or 0)
    except (TypeError, ValueError):
        pid = 0
    if pid <= 0:
        return None
    if pid == os.getpid():
        return _claim_is_locally_active(claim)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return True
    return True


def _store_claim(claim_uuid, lineage, *, ttl=None, now=None, profile_home=None):
    ttl_i = _effective_claim_ttl() if ttl is None else int(ttl)
    if ttl_i <= 0:
        ttl_i = _effective_claim_ttl()
    now_i = int(time.time()) if now is None else int(now)
    store = _open_meta_store(profile_home=profile_home)
    with store.transaction() as conn:
        profile_id = store.profile_id
        key = _meta_key()
        lease_name = _lease_name()
        meta = _read_meta_conn(conn, profile_id, key)
        lease = _read_lease_conn(conn, profile_id, lease_name)
        rev = max(0, int(meta.get("revision") or 0))
        active_claim = str(meta.get("claim") or "")
        active_exp = int(meta.get("claim_expires_at") or 0)
        lease_owner = str(lease.get("owner") or "") if lease is not None else ""
        lease_exp = int(lease.get("expires_at") or 0) if lease is not None else 0
        if lease is not None and lease_exp > now_i:
            return False, {
                "claim": lease_owner,
                "expires_at": lease_exp,
                "revision": rev,
                "live": _claim_owner_alive(meta, lease_owner),
            }
        if active_claim and active_exp > now_i:
            return False, {
                "claim": active_claim,
                "expires_at": active_exp,
                "revision": rev,
                "live": _claim_owner_alive(meta, active_claim),
            }
        existing_claim = active_claim or lease_owner
        if existing_claim:
            if active_claim and active_claim != lease_owner and lease_owner:
                alive = _claim_owner_alive(meta if active_claim == lease_owner else {}, existing_claim)
            else:
                alive = _claim_owner_alive(meta, existing_claim)
            if alive is True:
                return False, {
                    "claim": existing_claim,
                    "expires_at": max(active_exp, lease_exp),
                    "revision": rev,
                    "live": True,
                }
            if alive is None and not (active_exp <= now_i or lease_exp <= now_i):
                return False, {
                    "claim": existing_claim,
                    "expires_at": max(active_exp, lease_exp),
                    "revision": rev,
                    "live": None,
                }
        prev_fence = int(lease["fencing_token"]) if lease is not None else 0
        fence = max(prev_fence, rev) + 1
        expires = now_i + ttl_i
        _upsert_lease_conn(
            conn, profile_id, lease_name, claim_uuid, fence, expires, now_i
        )
        meta = dict(meta)
        meta.update(
            {
                "claim": claim_uuid,
                "claim_expires_at": expires,
                "claim_pid": os.getpid(),
                "revision": rev,
                "lineage": str(lineage or ""),
                "state": "refreshing",
                "reason": "",
            }
        )
        _write_meta_conn(conn, profile_id, key, meta, now_i)
        return True, {
            "claim": claim_uuid,
            "revision": rev,
            "expires_at": expires,
            "fence": fence,
        }


def _store_claim_status(claim_uuid, *, now=None, profile_home=None):
    now_i = int(time.time()) if now is None else int(now)
    try:
        store = _open_meta_store(profile_home=profile_home)
        with store.read() as conn:
            profile_id = store.profile_id
            meta = _read_meta_conn(conn, profile_id, _meta_key())
            lease = _read_lease_conn(conn, profile_id, _lease_name())
    except Exception:  # noqa: BLE001 - callers fail closed on False/unknown
        return {"valid": False, "meta": {}, "lease": None, "now": now_i}
    active = str(meta.get("claim") or "")
    valid = bool(active == claim_uuid)
    if lease is not None and str(lease["owner"]) != claim_uuid:
        valid = False
    return {"valid": valid, "meta": meta, "lease": lease, "now": now_i}


def _store_settle(claim_uuid, lineage, *, now=None, profile_home=None):
    now_i = int(time.time()) if now is None else int(now)
    store = _open_meta_store(profile_home=profile_home)
    with store.transaction() as conn:
        profile_id = store.profile_id
        key = _meta_key()
        lease_name = _lease_name()
        meta = _read_meta_conn(conn, profile_id, key)
        lease = _read_lease_conn(conn, profile_id, lease_name)
        if str(meta.get("claim") or "") != claim_uuid:
            return None
        if lease is not None and str(lease["owner"]) != claim_uuid:
            return None
        rev = max(0, int(meta.get("revision") or 0))
        fence = int(lease["fencing_token"]) if lease is not None else 0
        new_rev = max(rev + 1, fence)
        meta = dict(meta)
        meta.update(
            {
                "claim": "",
                "claim_expires_at": 0,
                "claim_pid": 0,
                "revision": int(new_rev),
                "lineage": str(lineage or ""),
                "state": "ready",
                "reason": "",
            }
        )
        _write_meta_conn(conn, profile_id, key, meta, now_i)
        _delete_lease_conn(conn, profile_id, lease_name, claim_uuid)
        return int(new_rev)


def _store_renew_claim(claim_uuid, *, ttl=None, now=None, profile_home=None):
    ttl_i = _effective_claim_ttl() if ttl is None else int(ttl)
    now_i = int(time.time()) if now is None else int(now)
    try:
        store = _open_meta_store(profile_home=profile_home)
        with store.transaction() as conn:
            profile_id = store.profile_id
            key = _meta_key()
            lease_name = _lease_name()
            meta = _read_meta_conn(conn, profile_id, key)
            lease = _read_lease_conn(conn, profile_id, lease_name)
            if str(meta.get("claim") or "") != claim_uuid:
                return False
            if lease is not None and str(lease["owner"]) != claim_uuid:
                return False
            expires = now_i + ttl_i
            rev = max(0, int(meta.get("revision") or 0))
            prev_fence = int(lease["fencing_token"]) if lease is not None else 0
            fence = prev_fence or max(rev + 1, 1)
            _upsert_lease_conn(
                conn, profile_id, lease_name, claim_uuid, fence, expires, now_i
            )
            meta = dict(meta)
            meta["claim_expires_at"] = expires
            meta["claim_pid"] = os.getpid()
            _write_meta_conn(conn, profile_id, key, meta, now_i)
            return True
    except Exception:  # noqa: BLE001 - heartbeat failure leaves expiry intact
        return False


def _claim_heartbeat_loop(claim_uuid, stop_event):
    interval = max(0.5, min(10.0, _effective_claim_ttl() / 3.0))
    while not stop_event.wait(interval):
        try:
            if not _store_renew_claim(claim_uuid):
                return
        except Exception:  # noqa: BLE001
            return


def _store_release(claim_uuid, state_after, *, reason="", now=None, profile_home=None):
    now_i = int(time.time()) if now is None else int(now)
    try:
        store = _open_meta_store(profile_home=profile_home)
        with store.transaction() as conn:
            profile_id = store.profile_id
            key = _meta_key()
            lease_name = _lease_name()
            meta = _read_meta_conn(conn, profile_id, key)
            lease = _read_lease_conn(conn, profile_id, lease_name)
            if str(meta.get("claim") or "") != claim_uuid:
                return False
            if lease is not None and str(lease["owner"]) != claim_uuid:
                return False
            meta = dict(meta)
            meta.update(
                {
                    "claim": "",
                    "claim_expires_at": 0,
                    "claim_pid": 0,
                    "state": str(state_after or "idle"),
                    "reason": str(reason or ""),
                }
            )
            _write_meta_conn(conn, profile_id, key, meta, now_i)
            _delete_lease_conn(conn, profile_id, lease_name, claim_uuid)
            return True
    except Exception:  # noqa: BLE001 - release is best effort
        return False


def _store_bump_standalone(lineage, *, state_after="ready", profile_home=None):
    now_i = int(time.time())
    store = _open_meta_store(profile_home=profile_home)
    with store.transaction() as conn:
        profile_id = store.profile_id
        key = _meta_key()
        lease_name = _lease_name()
        meta = _read_meta_conn(conn, profile_id, key)
        lease = _read_lease_conn(conn, profile_id, lease_name)
        rev = max(0, int(meta.get("revision") or 0))
        fence = int(lease["fencing_token"]) if lease is not None else 0
        new_rev = max(rev + 1, fence)
        meta = dict(meta)
        meta.update(
            {
                "claim": "",
                "claim_expires_at": 0,
                "claim_pid": 0,
                "revision": int(new_rev),
                "lineage": str(lineage or ""),
                "state": str(state_after or "ready"),
                "reason": "",
            }
        )
        _write_meta_conn(conn, profile_id, key, meta, now_i)
        _delete_lease_conn(conn, profile_id, lease_name)
        return int(new_rev)


def _store_mark_error(reason, *, lineage="", profile_home=None):
    try:
        now_i = int(time.time())
        store = _open_meta_store(profile_home=profile_home)
        with store.transaction() as conn:
            profile_id = store.profile_id
            key = _meta_key()
            lease_name = _lease_name()
            meta = _read_meta_conn(conn, profile_id, key)
            meta = dict(meta)
            if lineage:
                meta["lineage"] = str(lineage)
            meta.update(
                {
                    "claim": "",
                    "claim_expires_at": 0,
                    "claim_pid": 0,
                    "revision": max(0, int(meta.get("revision") or 0)),
                    "state": "error",
                    "reason": str(reason or "error"),
                }
            )
            _write_meta_conn(conn, profile_id, key, meta, now_i)
            _delete_lease_conn(conn, profile_id, lease_name)
    except Exception:  # noqa: BLE001 - quarantine already failed closed
        return


def _store_release_orphan_claim(profile_home=None, now=None, state_after=None):
    now_i = int(time.time()) if now is None else int(now)
    if state_after not in ("ready", "idle"):
        state_after = "ready" if _current_access_exists() else "idle"
    try:
        store = _open_meta_store(profile_home=profile_home)
        with store.transaction() as conn:
            profile_id = store.profile_id
            key = _meta_key()
            lease_name = _lease_name()
            meta = _read_meta_conn(conn, profile_id, key)
            lease = _read_lease_conn(conn, profile_id, lease_name)
            claim = str(meta.get("claim") or "")
            if not claim:
                if lease is not None:
                    _delete_lease_conn(conn, profile_id, lease_name, lease.get("owner"))
                return False
            expires = int(meta.get("claim_expires_at") or 0)
            alive = _claim_owner_alive(meta, claim)
            if alive is True:
                # A live owner is never stolen solely because the lease
                # timestamp passed; it may still complete a valid exchange.
                return False
            if alive is None:
                orphan = bool(expires <= now_i)
            else:
                orphan = bool(alive is False)
            if not orphan:
                return False
            meta = dict(meta)
            meta.update(
                {
                    "claim": "",
                    "claim_expires_at": 0,
                    "claim_pid": 0,
                    "state": str(state_after),
                    "reason": "",
                }
            )
            _write_meta_conn(conn, profile_id, key, meta, now_i)
            _delete_lease_conn(conn, profile_id, lease_name, claim)
            return True
    except Exception:  # noqa: BLE001 - fail closed later
        return False


def _store_read_meta(profile_home=None) -> dict:
    try:
        state_dir = _metadata_state_dir(profile_home=profile_home)
        db_path = os.path.join(state_dir, "xbot.sqlite3")
        if not os.path.isfile(db_path):
            return {}
        store = _open_meta_store(profile_home=profile_home)
        with store.read() as conn:
            return _read_meta_conn(conn, store.profile_id, _meta_key())
    except Exception:  # noqa: BLE001 - status/diagnostics must stay safe
        return {}


def _read_tokens_raw(fh_or_path=None):
    try:
        with open(token_path(), "r", encoding="utf-8") as fh:
            data = json.load(fh)
        return data if isinstance(data, dict) else {}
    except (FileNotFoundError, ValueError, OSError, UnicodeError):
        return {}


def _read_token_file_bytes(path=None):
    try:
        with open(path or token_path(), "rb") as fh:
            return fh.read()
    except FileNotFoundError:
        return None
    except OSError:
        return None


def _atomic_write_bytes(path, data):
    directory = os.path.dirname(path) or "."
    existed = os.path.exists(directory)
    os.makedirs(directory, mode=0o700, exist_ok=True)
    if not existed:
        try:
            os.chmod(directory, 0o700)
        except OSError:
            pass
    fd, tmp = tempfile.mkstemp(dir=directory, suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            try:
                os.fsync(fh.fileno())
            except OSError:
                pass
        os.replace(tmp, path)
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
        try:
            dir_fd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError:
            pass
    finally:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except OSError:
                pass


def _write_tokens_raw(tokens: dict) -> None:
    data = json.dumps(tokens, indent=2, sort_keys=True).encode("utf-8")
    _atomic_write_bytes(token_path(), data)


def _restore_token_file_bytes(snapshot) -> None:
    path = token_path()
    if snapshot is None:
        try:
            os.remove(path)
        except FileNotFoundError:
            pass
        except OSError:
            pass
        return
    _atomic_write_bytes(path, snapshot)


def _quarantine_destination(path):
    directory = os.path.dirname(path) or "."
    base = os.path.basename(path)
    for _ in range(4):
        suffix = f".quarantine-{int(time.time())}-{secrets.token_hex(4)}"
        max_base = max(1, 240 - len(suffix))
        stem = base[:max_base]
        dest = os.path.join(directory, stem + suffix)
        if not os.path.exists(dest):
            return dest
    return os.path.join(directory, base[:200] + f".quarantine-{secrets.token_hex(8)}")


def _quarantine_token_file(reason="lineage_mismatch"):
    path = token_path()
    if not os.path.exists(path):
        _store_mark_error(reason)
        return ""
    dest = _quarantine_destination(path)
    try:
        os.replace(path, dest)
    except OSError:
        raise OAuth2Error("unable to quarantine mismatched OAuth 2.0 token store") from None
    _store_mark_error(reason)
    return dest


def _env_identity():
    user_id = os.environ.get("XBOT_USER_ID", "").strip()
    client_id = os.environ.get("XBOT_CLIENT_ID", "").strip()
    seed = (
        os.environ.get("XBOT_OAUTH_SEED")
        or os.environ.get("XBOT_OAUTH2_SEED")
        or ""
    ).strip()
    return user_id, client_id, seed


def _env_identity_presence():
    env_uid, env_cid, env_seed = _env_identity()
    seed_env = os.environ.get("XBOT_OAUTH_SEED")
    if seed_env is None:
        seed_env = os.environ.get("XBOT_OAUTH2_SEED")
    return {
        "user_id": bool(env_uid),
        "client_id": bool(env_cid),
        "seed": bool(env_seed),
    }


def _identity_for_record(record=None, *, client_id_override=None, prefer_override=False):
    env_uid, env_cid, env_seed = _env_identity()
    rec = record if isinstance(record, dict) else {}
    rec_uid = rec.get("user_id") if isinstance(rec.get("user_id"), str) else ""
    rec_cid = rec.get("client_id") if isinstance(rec.get("client_id"), str) else ""
    rec_seed = rec.get("seed") if isinstance(rec.get("seed"), str) else ""
    uid = env_uid or rec_uid
    if prefer_override and client_id_override:
        cid = str(client_id_override)
    else:
        cid = env_cid or (str(client_id_override) if client_id_override else rec_cid)
    seed = env_seed or rec_seed
    return uid, cid, seed


def _write_identity(record, *, client_id_override=None, prefer_override=False):
    """Stamp current identity values, presence flags, and lineage on a record."""
    rec = record if isinstance(record, dict) else {}
    fields = ("user_id", "client_id", "seed")
    if all(isinstance(rec.get(k), str) for k in fields):
        env_uid, env_cid, env_seed = _env_identity()
        uid = env_uid or rec.get("user_id", "")
        if prefer_override and client_id_override:
            cid = str(client_id_override)
        else:
            cid = env_cid or (
                str(client_id_override)
                if client_id_override
                else rec.get("client_id", "")
            )
        seed = env_seed or rec.get("seed", "")
    else:
        uid, cid, seed = _identity_for_record(
            rec,
            client_id_override=client_id_override,
            prefer_override=prefer_override,
        )
    presence = _env_identity_presence()
    record["user_id"] = uid
    record["client_id"] = cid
    record["seed"] = seed
    record["identity_presence"] = dict(presence)
    record["lineage"] = lineage_fingerprint(uid, cid, seed)
    return record


def lineage_fingerprint(user_id=None, client_id=None, seed=None):
    """Derive sha256(user_id, client_id, seed) for token lineage binding."""
    env_uid, env_cid, env_seed = _env_identity()
    uid = env_uid if user_id is None else str(user_id)
    cid = env_cid if client_id is None else str(client_id)
    sd = env_seed if seed is None else str(seed)
    material = json.dumps(
        [uid, cid, sd], separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    return hashlib.sha256(material).hexdigest()


def _record_lineage_matches(record) -> bool:
    if not isinstance(record, dict):
        return True
    fields = ("user_id", "client_id", "seed")
    all_fields = all(isinstance(record.get(key), str) for key in fields)
    env_uid, env_cid, env_seed = _env_identity()
    current = {
        "user_id": env_uid,
        "client_id": env_cid,
        "seed": env_seed,
    }
    current_presence = _env_identity_presence()
    # Legacy/pre-lineage records still carry identity fields in some versions
    # (for example client_id): compare any present fields against the current
    # configured identity before accepting them.
    presence = record.get("identity_presence")
    if isinstance(presence, dict):
        stored_presence = {key: bool(presence.get(key)) for key in fields}
        has_presence = True
    elif all_fields:
        stored_presence = {key: bool(record.get(key)) for key in fields}
        has_presence = True
    else:
        stored_presence = None
        has_presence = False
    stored_lineage = record.get("lineage")
    if stored_lineage is None or stored_lineage == "":
        if has_presence and stored_presence is not None:
            for key in fields:
                if stored_presence[key] != current_presence[key]:
                    return False
                if current_presence[key]:
                    recorded = record.get(key)
                    if not isinstance(recorded, str) or recorded != current[key]:
                        return False
            return True
        for key in fields:
            if key not in record:
                continue
            recorded = record.get(key)
            if not isinstance(recorded, str):
                return False
            recorded_present = bool(recorded)
            if recorded_present != current_presence[key]:
                return False
            if recorded_present and recorded != current[key]:
                return False
        return True
    if not isinstance(stored_lineage, str):
        return False
    if all_fields:
        recorded_fp = lineage_fingerprint(
            record["user_id"], record["client_id"], record["seed"]
        )
        if not hmac.compare_digest(
            recorded_fp.encode("utf-8"), stored_lineage.encode("utf-8")
        ):
            return False
    if has_presence and stored_presence is not None:
        for key in fields:
            if stored_presence[key] != current_presence[key]:
                return False
            if current_presence[key]:
                recorded = record.get(key)
                if not isinstance(recorded, str) or recorded != current[key]:
                    return False
        return True
    current_fp = lineage_fingerprint(env_uid, env_cid, env_seed)
    return hmac.compare_digest(
        current_fp.encode("utf-8"), stored_lineage.encode("utf-8")
    )


def _has_pending_token(record) -> bool:
    if not isinstance(record, dict):
        return False
    return bool(
        record.get("pending_access_token")
        or record.get("pending_refresh_token")
    )


def _needs_recovery(record) -> bool:
    if not isinstance(record, dict):
        return False
    if _has_pending_token(record):
        return True
    claim = record.get("claim")
    # A claim marker left in the record by another/dead writer; recovery will
    # check the shared-store lease/expiry before touching it.
    return bool(claim and not _claim_is_locally_active(str(claim)))


def load_tokens() -> dict:
    data = _read_tokens_raw()
    if not isinstance(data, dict) or not data:
        return {}
    if not _record_lineage_matches(data):
        _quarantine_token_file("lineage_mismatch")
        return {}
    if _needs_recovery(data):
        recovered = _recover_pending_refresh_locked()
        if isinstance(recovered, dict) and isinstance(recovered.get("record"), dict):
            data = recovered["record"]
        else:
            data = _read_tokens_raw()
            if not isinstance(data, dict):
                return {}
        if not _record_lineage_matches(data):
            _quarantine_token_file("lineage_mismatch")
            return {}
    return data


def save_tokens(tokens: dict) -> None:
    if not isinstance(tokens, dict):
        raise TypeError("tokens must be a dict")
    with _token_lock():
        if tokens and not tokens.get("lineage"):
            record = dict(tokens)
            fields = ("user_id", "client_id", "seed")
            if all(isinstance(record.get(k), str) for k in fields):
                _write_identity(record)
            else:
                uid, cid, seed = _identity_for_record(record)
                record["user_id"] = uid
                record["client_id"] = cid
                record["seed"] = seed
                record["identity_presence"] = _env_identity_presence()
                record["lineage"] = lineage_fingerprint(uid, cid, seed)
            tokens = record
        _save_tokens_unlocked(tokens)


def _save_tokens_unlocked(tokens: dict) -> None:
    path = token_path()
    directory = os.path.dirname(path) or "."
    existed = os.path.exists(directory)
    os.makedirs(directory, mode=0o700, exist_ok=True)
    if not existed:
        try:
            os.chmod(directory, 0o700)
        except OSError:
            pass
    fd, tmp = tempfile.mkstemp(dir=directory, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(tokens, fh, indent=2, sort_keys=True)
            fh.flush()
            try:
                os.fsync(fh.fileno())
            except OSError:
                pass
        os.replace(tmp, path)
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
        try:
            dir_fd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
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
    try:
        return bool(load_tokens().get("access_token"))
    except OAuth2Error:
        return False


def get_app_bearer_token() -> str:
    return os.environ.get("XBOT_APP_BEARER_TOKEN", "").strip()


def has_app_bearer_token() -> bool:
    return bool(get_app_bearer_token())


def _client():
    return os.environ.get("XBOT_CLIENT_ID", ""), os.environ.get("XBOT_CLIENT_SECRET", "")


def _basic_auth(client_id: str, client_secret: str) -> str:
    raw = f"{client_id}:{client_secret}".encode()
    return "Basic " + base64.b64encode(raw).decode("ascii")


def current_access_token() -> str:
    """Return the token a caller would send now (env or stored, no refresh)."""
    env_token = os.environ.get("XBOT_USER_ACCESS_TOKEN")
    if env_token:
        return env_token
    try:
        tokens = load_tokens()
    except OAuth2Error:
        return ""
    if not isinstance(tokens, dict):
        return ""
    token = tokens.get("access_token", "")
    return token if isinstance(token, str) else ""


def expected_access_status(expected_access):
    """Compare the current configured token with the token that got a 401.

    Returns True (match), False (known mismatch, including empty/quarantined/
    invalidated records), or None for a legacy environment with no token store.
    """
    env_token = os.environ.get("XBOT_USER_ACCESS_TOKEN")
    if env_token:
        return bool(env_token == expected_access)
    raw = _read_tokens_raw()
    if raw:
        if not _record_lineage_matches(raw):
            return False
        current = raw.get("access_token")
        if not isinstance(current, str) or not current:
            return False
        return current == expected_access
    meta = _store_read_meta()
    if meta:
        if meta.get("state") == "error":
            return False
        if int(meta.get("revision") or 0) > 0:
            return False
    return None


def _reject_changed_expected(expected_access, current_access):
    if (
        expected_access is not None
        and current_access is not None
        and current_access != expected_access
    ):
        raise OAuth2Error("OAuth 2.0 access token changed concurrently")
    return current_access


def get_access_token(*, refresh_expired: bool = True) -> str:
    env_token = os.environ.get("XBOT_USER_ACCESS_TOKEN")
    if env_token:
        return env_token
    recovered = _recover_pending_refresh_locked()
    if (
        isinstance(recovered, dict)
        and recovered.get("access_token")
        and not refresh_expired
    ):
        return str(recovered["access_token"])
    try:
        tokens = load_tokens()
    except OAuth2LineageError:
        raise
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
        meta = _store_read_meta()
        if meta.get("state") == "error" and meta.get("reason") == "lineage_mismatch":
            raise OAuth2LineageError(
                "OAuth 2.0 token lineage changed; run `python3 xbot_auth.py login`"
            )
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
    if expires_at not in (None, "") and time.time() >= _validate_expires_at(expires_at):
        return ""
    return access


def _recently_refreshed_token(tokens):
    if not isinstance(tokens, dict):
        return ""
    access = tokens.get("access_token", "")
    if not isinstance(access, str) or not access:
        return ""
    refreshed_at = tokens.get("refreshed_at")
    if not isinstance(refreshed_at, (int, float)) or isinstance(refreshed_at, bool):
        return ""
    try:
        age = time.time() - float(refreshed_at)
    except (TypeError, ValueError, OverflowError):
        return ""
    if age < 0 or age > REFRESH_REUSE_WINDOW_SECONDS:
        return ""
    expires_at = tokens.get("expires_at")
    if expires_at not in (None, ""):
        try:
            if time.time() >= _validate_expires_at(expires_at):
                return ""
        except OAuth2Error:
            return ""
    return access


class _RefreshFlight:
    __slots__ = ("error", "event", "result")

    def __init__(self):
        self.event = threading.Event()
        self.result = ""
        self.error = None


_FLIGHTS_LOCK = threading.Lock()
_FLIGHTS = {}


def _join_flight(key):
    with _FLIGHTS_LOCK:
        flight = _FLIGHTS.get(key)
        if flight is not None:
            return flight, False
        flight = _RefreshFlight()
        _FLIGHTS[key] = flight
        return flight, True


def _leave_flight(key, flight, result="", error=None):
    flight.result = result
    flight.error = error
    with _FLIGHTS_LOCK:
        if _FLIGHTS.get(key) is flight:
            del _FLIGHTS[key]
    flight.event.set()


def _wait_for_rotated_token(previous_access, expires_at, *, deadline=None):
    now = time.time()
    if deadline is None:
        deadline = max(
            float(expires_at or 0),
            now + max(2.0, float(TIMEOUT) + 5.0),
        )
    while True:
        try:
            tokens = _read_tokens_raw()
        except Exception:  # noqa: BLE001
            tokens = {}
        if isinstance(tokens, dict):
            reusable = _reusable_refreshed_token(tokens, previous_access)
            if reusable:
                return reusable
            recovered = _recover_pending_refresh_locked()
            if isinstance(recovered, dict):
                if recovered.get("access_token"):
                    return str(recovered["access_token"])
                rec = recovered.get("record")
                if isinstance(rec, dict):
                    reusable = _reusable_refreshed_token(rec, previous_access)
                    if reusable:
                        return reusable
        meta = _store_read_meta()
        claim = str(meta.get("claim") or "")
        if not claim:
            # The owner may have just committed final tokens after clearing
            # the claim. Re-read once before declaring the claim vanished.
            tokens = _read_tokens_raw()
            reusable = _reusable_refreshed_token(tokens, previous_access)
            if reusable:
                return reusable
            return ""
        alive = _claim_owner_alive(meta, claim)
        if alive is False:
            _store_release_orphan_claim()
            tokens = _read_tokens_raw()
            reusable = _reusable_refreshed_token(tokens, previous_access)
            if reusable:
                return reusable
            return ""
        now = time.time()
        if now >= deadline:
            return ""
        time.sleep(min(0.05, max(0.0, deadline - now)))


def refresh(expected_access=None) -> str:
    # Startup-style recovery: commit a token already obtained before crash, or
    # release an orphaned empty claim.
    recovered = _recover_pending_refresh_locked()
    if isinstance(recovered, dict) and recovered.get("access_token"):
        recovered_access = str(recovered["access_token"])
        if expected_access is not None and recovered_access != expected_access:
            raise OAuth2Error("OAuth 2.0 access token changed concurrently")
        return recovered_access
    try:
        initial = load_tokens()
    except OAuth2Error:
        raise
    except Exception:  # noqa: BLE001 - corrupted/unreadable token store fails closed
        raise OAuth2Error("unable to access OAuth 2.0 token store") from None
    if not isinstance(initial, dict):
        raise OAuth2Error("malformed OAuth 2.0 token store")
    previous_access = initial.get("access_token", "")
    if not isinstance(previous_access, str):
        previous_access = ""
    if expected_access is not None:
        verdict = expected_access_status(expected_access)
        if verdict is False:
            raise OAuth2Error("OAuth 2.0 access token changed concurrently")
        if previous_access and previous_access != expected_access:
            raise OAuth2Error("OAuth 2.0 access token changed concurrently")
    if expected_access is None:
        recent = _recently_refreshed_token(initial)
        if recent:
            return recent
    key = os.path.realpath(os.path.abspath(token_path()))
    flight, owner = _join_flight(key)
    if not owner:
        flight.event.wait()
        if flight.error is not None:
            raise flight.error
        return flight.result
    try:
        result = _refresh_once(initial, previous_access, expected_access)
        _leave_flight(key, flight, result=result)
        return result
    except OAuth2Error as exc:
        _leave_flight(key, flight, error=exc)
        raise
    except Exception:  # noqa: BLE001 - canonical typed error
        err = OAuth2Error("unable to access OAuth 2.0 token store")
        _leave_flight(key, flight, error=err)
        raise err from None
    except BaseException:
        _leave_flight(
            key, flight, error=OAuth2Error("OAuth 2.0 refresh interrupted")
        )
        raise


def _refresh_once(initial, previous_access, expected_access=None):
    client_id, client_secret = _client()
    lineage = lineage_fingerprint(*_identity_for_record(initial))
    claim_uuid = uuid.uuid4().hex
    claim = None
    deadline = time.time() + max(float(TIMEOUT) + 5.0, 25.0)
    if expected_access is not None:
        verdict = expected_access_status(expected_access)
        if verdict is False:
            raise OAuth2Error("OAuth 2.0 access token changed concurrently")
        if previous_access and previous_access != expected_access:
            raise OAuth2Error("OAuth 2.0 access token changed concurrently")
    while time.time() < deadline:
        ok, info = _store_claim(claim_uuid, lineage)
        if ok:
            claim = info
            _remember_active_claim(claim_uuid)
            break
        # Another writer has an active claim. If it is an orphan/stale empty
        # claim, release it; otherwise wait for the rotated token.
        active_claim = str((info or {}).get("claim") or "")
        if active_claim and not _claim_is_locally_active(active_claim):
            if _store_release_orphan_claim():
                continue
        elif not active_claim:
            tokens = _read_tokens_raw()
            reusable = _reusable_refreshed_token(tokens, previous_access)
            if reusable:
                return _reject_changed_expected(expected_access, reusable)
            time.sleep(0.02)
            continue
        rotated = _wait_for_rotated_token(
            previous_access,
            int((info or {}).get("expires_at") or 0),
            deadline=deadline,
        )
        if rotated:
            return _reject_changed_expected(expected_access, rotated)
        tokens = _read_tokens_raw()
        reusable = _reusable_refreshed_token(tokens, previous_access)
        if reusable:
            return _reject_changed_expected(expected_access, reusable)
        recovered = _recover_pending_refresh_locked()
        if isinstance(recovered, dict):
            if recovered.get("access_token"):
                return _reject_changed_expected(
                    expected_access, str(recovered["access_token"])
                )
            rec = recovered.get("record")
            if isinstance(rec, dict):
                reusable = _reusable_refreshed_token(rec, previous_access)
                if reusable:
                    return _reject_changed_expected(expected_access, reusable)
        meta = _store_read_meta()
        if not str(meta.get("claim") or ""):
            # Claim disappeared without a rotated token; try to claim again.
            continue
        time.sleep(0.02)
    if claim is None:
        tokens = _read_tokens_raw()
        reusable = _reusable_refreshed_token(tokens, previous_access)
        if reusable:
            return _reject_changed_expected(expected_access, reusable)
        meta = _store_read_meta()
        if str(meta.get("claim") or ""):
            raise OAuth2Error("OAuth 2.0 refresh already in progress")
        # Claim vanished but we ran out of time: surface a canonical error
        # rather than silently returning a stale token.
        raise OAuth2Error("OAuth 2.0 refresh did not obtain a rotated token")
    try:
        return _exchange_and_settle(
            claim_uuid,
            claim,
            initial,
            previous_access,
            client_id,
            client_secret,
            lineage,
            expected_access=expected_access,
        )
    finally:
        _forget_active_claim(claim_uuid)


def _exchange_and_settle(
    claim_uuid,
    claim,
    initial,
    previous_access,
    client_id,
    client_secret,
    lineage,
    *,
    expected_access=None,
):
    snapshot = None
    claim_written = False
    pending_written = False
    heartbeat_stop = None
    heartbeat_thread = None
    try:
        with _token_lock():
            snapshot = _read_token_file_bytes()
            existing = _read_tokens_raw()
            if existing and not isinstance(existing, dict):
                existing = {}
            claimed_record = dict(existing) if isinstance(existing, dict) else {}
            claimed_record["claim"] = claim_uuid
            claimed_record["claim_expires_at"] = int(claim.get("expires_at") or 0)
            claimed_record["state"] = "refreshing"
            _write_tokens_raw(claimed_record)
            claim_written = True
            # Re-load through the public hook so validation/merge sees any
            # rotation committed while we waited for the claim.
            try:
                tokens = load_tokens()
            except OAuth2Error:
                raise
            except Exception:  # noqa: BLE001
                raise OAuth2Error("malformed OAuth 2.0 token store") from None
            if not isinstance(tokens, dict):
                raise OAuth2Error("malformed OAuth 2.0 token store")
            for field in ("access_token", "refresh_token"):
                value = tokens.get(field)
                if value is not None and not isinstance(value, str):
                    raise OAuth2Error("malformed OAuth 2.0 token store")
            if tokens.get("expires_at") not in (None, ""):
                _validate_expires_at(tokens.get("expires_at"))
            current_access = tokens.get("access_token", "")
            if not isinstance(current_access, str):
                raise OAuth2Error("malformed OAuth 2.0 token store")
            if expected_access is not None:
                env_token = os.environ.get("XBOT_USER_ACCESS_TOKEN", "")
                effective_current = current_access or env_token
                if effective_current != expected_access:
                    raise OAuth2Error("OAuth 2.0 access token changed concurrently")
            reusable = _reusable_refreshed_token(tokens, previous_access)
            if reusable:
                _restore_claim_snapshot(claim_uuid, snapshot)
                _store_release(claim_uuid, "ready")
                return _reject_changed_expected(expected_access, reusable)
            refresh_token = tokens.get("refresh_token") or os.environ.get(
                "XBOT_USER_REFRESH_TOKEN", ""
            )
            if not refresh_token or not client_id:
                raise OAuth2Error(
                    "cannot refresh: need XBOT_CLIENT_ID and a refresh_token (run xbot_auth.py login)"
                )
            base_tokens = dict(tokens)
            # strip transient claim marker from base used to build new record
            base_tokens.pop("claim", None)
            base_tokens.pop("claim_expires_at", None)
        heartbeat_stop = threading.Event()
        heartbeat_thread = threading.Thread(
            target=_claim_heartbeat_loop,
            args=(claim_uuid, heartbeat_stop),
            daemon=True,
        )
        heartbeat_thread.start()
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
            _fail_exchange(claim_uuid, snapshot)
            raise
        except Exception as exc:  # noqa: BLE001 - transport failures stay canonical
            _fail_exchange(claim_uuid, snapshot)
            lower = str(exc or "").lower()
            timed_out = isinstance(exc, TimeoutError) or "timed out" in lower or "timeout" in lower
            kind = "timeout" if timed_out else "transport"
            err = OAuth2NetworkError(f"refresh {kind} error")
            err.transient = True
            err.error_type = "refresh_timeout" if timed_out else "refresh_network"
            raise err from None
        if raw.status < 200 or raw.status >= 300:
            suffix = _token_endpoint_error_suffix(raw)
            _fail_exchange(claim_uuid, snapshot)
            raise OAuth2Error(
                f"refresh HTTP {raw.status}{suffix}",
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
            _fail_exchange(claim_uuid, snapshot)
            raise OAuth2ResponseError(
                "malformed OAuth 2.0 token refresh response"
            ) from None
        try:
            validated = _validate_token_payload(
                payload,
                "malformed OAuth 2.0 token refresh response",
                require_refresh=True,
            )
        except OAuth2ResponseError:
            _fail_exchange(claim_uuid, snapshot)
            raise
        access = validated["access_token"]
        with _token_lock():
            current_record = _read_tokens_raw()
            if isinstance(current_record, dict) and current_record:
                current_claim = str(
                    current_record.get("claim")
                    or current_record.get("pending_claim")
                    or ""
                )
                if current_claim and current_claim != claim_uuid:
                    raise OAuth2Error("OAuth 2.0 refresh claim is stale")
                current_access = current_record.get("access_token")
                current_refresh = current_record.get("refresh_token")
                base_access = base_tokens.get("access_token")
                base_refresh = base_tokens.get("refresh_token")
                if (
                    isinstance(current_access, str)
                    and isinstance(base_access, str)
                    and current_access
                    and base_access
                    and current_access != base_access
                ) or (
                    isinstance(current_refresh, str)
                    and isinstance(base_refresh, str)
                    and current_refresh
                    and base_refresh
                    and current_refresh != base_refresh
                ):
                    raise OAuth2Error("OAuth 2.0 refresh claim is stale")
            meta = _store_read_meta()
            if meta and str(meta.get("claim") or "") != claim_uuid:
                raise OAuth2Error("OAuth 2.0 refresh claim is stale")
            pending_tokens = dict(base_tokens)
            pending_tokens.update(
                {
                    "pending_access_token": access,
                    "pending_refresh_token": validated["refresh_token"]
                    or base_tokens.get("refresh_token")
                    or refresh_token,
                    "pending_scope": validated["scope"]
                    or base_tokens.get("scope", ""),
                    "pending_expires_at": validated["expires_at"],
                    "pending_claim": claim_uuid,
                    "claim": claim_uuid,
                    "claim_expires_at": int(claim.get("expires_at") or 0),
                    "state": "refreshing",
                }
            )
            try:
                _write_tokens_raw(pending_tokens)
            except (OSError, ValueError, TypeError, OverflowError):
                _fail_exchange(claim_uuid, snapshot)
                raise OAuth2Error(
                    "unable to store OAuth 2.0 token refresh response"
                ) from None
            pending_written = True
            try:
                new_revision = _store_settle(claim_uuid, lineage)
            except Exception:  # noqa: BLE001 - pending token remains recoverable
                raise OAuth2Error(
                    "unable to store OAuth 2.0 token refresh response"
                ) from None
            if new_revision is None:
                _discard_stale_claim_marker(claim_uuid)
                raise OAuth2Error("OAuth 2.0 refresh claim is stale")
            final_tokens = _promote_pending_record(
                pending_tokens,
                lineage=lineage,
                revision=int(new_revision),
            )
            try:
                save_tokens(final_tokens)
            except OAuth2Error:
                raise
            except (OSError, ValueError, TypeError, OverflowError):
                # Pending fields stay durable for startup recovery.
                raise OAuth2Error(
                    "unable to store OAuth 2.0 token refresh response"
                ) from None
            return access
    except OAuth2Error:
        if claim_written and not pending_written:
            _fail_exchange(claim_uuid, snapshot)
        raise
    except (OSError, ValueError, TypeError, OverflowError):
        if claim_written and not pending_written:
            _fail_exchange(claim_uuid, snapshot)
        elif not claim_written:
            _store_release(
                claim_uuid, "idle" if not initial.get("access_token") else "ready"
            )
        raise OAuth2Error("unable to access OAuth 2.0 token store") from None
    finally:
        if heartbeat_stop is not None:
            heartbeat_stop.set()
        if heartbeat_thread is not None:
            heartbeat_thread.join(timeout=0.5)


def _restore_claim_snapshot(claim_uuid, snapshot):
    with _token_lock():
        current = _read_tokens_raw()
        if not isinstance(current, dict):
            current = {}
        current_claim = str(
            current.get("claim") or current.get("pending_claim") or ""
        )
        if current_claim:
            if current_claim == claim_uuid:
                _restore_token_file_bytes(snapshot)
            return
        if snapshot is None:
            # We created a claim-only record; never delete token material that
            # a newer writer committed in the meantime.
            if current.get("access_token") or current.get("refresh_token"):
                return
            _restore_token_file_bytes(None)
            return
        try:
            snap_record = json.loads(snapshot.decode("utf-8"))
        except (ValueError, UnicodeError, AttributeError):
            snap_record = None
        if not isinstance(snap_record, dict):
            if not (current.get("access_token") or current.get("refresh_token")):
                _restore_token_file_bytes(snapshot)
            return
        same_token_material = all(
            current.get(field) == snap_record.get(field)
            for field in ("access_token", "refresh_token", "expires_at", "revision")
        )
        if same_token_material:
            _restore_token_file_bytes(snapshot)


def _discard_stale_claim_marker(claim_uuid):
    with _token_lock():
        current = _read_tokens_raw()
        if not isinstance(current, dict) or not current:
            return
        owner = str(current.get("claim") or current.get("pending_claim") or "")
        if owner != claim_uuid:
            # A newer writer owns the record; never touch its token material.
            return
        cleaned = dict(current)
        for key in (
            "claim",
            "claim_expires_at",
            "pending_access_token",
            "pending_refresh_token",
            "pending_scope",
            "pending_expires_at",
            "pending_claim",
        ):
            cleaned.pop(key, None)
        if cleaned.get("access_token"):
            cleaned["state"] = "ready"
        else:
            cleaned["state"] = "idle"
        try:
            _write_tokens_raw(cleaned)
        except OSError:
            pass


def _promote_pending_record(record, *, lineage, revision):
    final = dict(record)
    access = final.pop("pending_access_token", None)
    refresh = final.pop("pending_refresh_token", None)
    scope = final.pop("pending_scope", None)
    expires_at = final.pop("pending_expires_at", None)
    final.pop("pending_claim", None)
    final.pop("claim", None)
    final.pop("claim_expires_at", None)
    if access:
        final["access_token"] = access
    if refresh:
        final["refresh_token"] = refresh
    if scope:
        final["scope"] = scope
    if expires_at is not None:
        final["expires_at"] = expires_at
    uid, cid, seed = _identity_for_record(final)
    final["user_id"] = uid
    final["client_id"] = cid
    final["seed"] = seed
    final["identity_presence"] = _env_identity_presence()
    final["lineage"] = lineage or lineage_fingerprint(uid, cid, seed)
    final["revision"] = int(revision)
    final["refreshed_at"] = int(time.time())
    final["state"] = "ready"
    return final


def _fail_exchange(claim_uuid, snapshot):
    try:
        _restore_claim_snapshot(claim_uuid, snapshot)
    finally:
        state_after = "ready" if _current_access_exists() else "idle"
        _store_release(claim_uuid, state_after, reason="refresh_failed")


def _current_access_exists():
    tokens = _read_tokens_raw()
    return bool(isinstance(tokens, dict) and tokens.get("access_token"))


def _recover_pending_refresh_locked():
    """Commit an obtained-but-unsettled token or release an empty orphan claim."""
    try:
        with _token_lock():
            record = _read_tokens_raw()
            if not isinstance(record, dict):
                record = {}
            if record and not _record_lineage_matches(record):
                _quarantine_token_file("lineage_mismatch")
                return None
            if _has_pending_token(record):
                pending_claim = str(
                    record.get("pending_claim") or record.get("claim") or ""
                )
                meta = _store_read_meta()
                active_claim = str(meta.get("claim") or "")
                trailing_revision = int(meta.get("revision") or 0)
                record_revision = int(record.get("revision") or 0)
                if active_claim and active_claim != pending_claim:
                    # A newer writer superseded this pending token; never
                    # clobber its record, just drop our stale pending fields.
                    _discard_stale_claim_marker(pending_claim)
                    return None
                new_revision = None
                if pending_claim and (
                    active_claim == pending_claim
                    or _claim_is_locally_active(pending_claim)
                ):
                    new_revision = _store_settle(
                        pending_claim,
                        lineage_fingerprint(*_identity_for_record(record)),
                    )
                    if new_revision is None:
                        # Claim was taken over between read and settle.
                        _discard_stale_claim_marker(pending_claim)
                        return None
                elif not active_claim and trailing_revision > record_revision:
                    # Store settled before the token file could be promoted.
                    new_revision = trailing_revision
                else:
                    # Pending token obtained but store metadata missing/lost;
                    # still recover the rotated token, bumping monotonically.
                    try:
                        new_revision = _store_bump_standalone(
                            lineage_fingerprint(*_identity_for_record(record))
                        )
                    except Exception:  # noqa: BLE001
                        new_revision = record_revision + 1
                lineage = (
                    str(meta.get("lineage") or "")
                    or lineage_fingerprint(*_identity_for_record(record))
                )
                final = _promote_pending_record(
                    record, lineage=lineage, revision=int(new_revision)
                )
                _write_tokens_raw(final)
                return {"recovered": True, "access_token": final.get("access_token"), "record": final}
            # No pending token: release an orphaned/expired empty claim, or
            # clear a stale claim marker left in the record.
            meta = _store_read_meta()
            active_claim = str(meta.get("claim") or "")
            release_orphan = _store_release_orphan_claim(
                state_after="ready" if record.get("access_token") else "idle"
            )
            if release_orphan:
                cleaned = dict(record)
                claim_marker = str(cleaned.get("claim") or "")
                if claim_marker:
                    cleaned.pop("claim", None)
                    cleaned.pop("claim_expires_at", None)
                    cleaned["state"] = "ready" if cleaned.get("access_token") else "idle"
                    try:
                        _write_tokens_raw(cleaned)
                    except OSError:
                        pass
                    record = cleaned
                return {"recovered": False, "access_token": "", "record": record}
            if record.get("claim"):
                claim_marker = str(record.get("claim") or "")
                if not active_claim and not _claim_is_locally_active(claim_marker):
                    cleaned = dict(record)
                    cleaned.pop("claim", None)
                    cleaned.pop("claim_expires_at", None)
                    cleaned["state"] = "ready" if cleaned.get("access_token") else "idle"
                    try:
                        _write_tokens_raw(cleaned)
                    except OSError:
                        pass
                    record = cleaned
            return {"recovered": False, "access_token": "", "record": record} if record else None
    except OAuth2Error:
        raise
    except Exception:  # noqa: BLE001 - recovery must stay safe/fail closed
        return None


def recover_pending_refresh():
    """Public startup recovery entry point for tests/operators."""
    return _recover_pending_refresh_locked()


def store_response(payload: dict, client_id: str = "") -> None:
    if not isinstance(payload, dict):
        raise OAuth2ResponseError("malformed OAuth 2.0 token response")
    validated = _validate_token_payload(payload, "malformed OAuth 2.0 token response")
    expires_at = validated["expires_at"]
    try:
        with _token_lock():
            tokens = load_tokens()
            if not isinstance(tokens, dict):
                raise OAuth2Error("malformed OAuth 2.0 token store")
            if tokens.get("expires_at") not in (None, ""):
                _validate_expires_at(tokens.get("expires_at"))
            env_uid, env_cid, env_seed = _env_identity()
            uid = env_uid
            cid = str(client_id) if client_id else env_cid
            if not cid:
                cid = tokens.get("client_id", "") if isinstance(tokens.get("client_id"), str) else ""
            seed = env_seed
            lineage = lineage_fingerprint(uid, cid, seed)
            try:
                revision = _store_bump_standalone(lineage, state_after="ready")
            except Exception:  # noqa: BLE001
                raise OAuth2Error(
                    "unable to store OAuth 2.0 token response"
                ) from None
            tokens.pop("claim", None)
            tokens.pop("claim_expires_at", None)
            for key in (
                "pending_access_token",
                "pending_refresh_token",
                "pending_scope",
                "pending_expires_at",
                "pending_claim",
            ):
                tokens.pop(key, None)
            if validated["access_token"]:
                tokens["access_token"] = validated["access_token"]
            if validated["refresh_token"]:
                tokens["refresh_token"] = validated["refresh_token"]
            if expires_at is not None:
                tokens["expires_at"] = expires_at
            if validated["scope"]:
                tokens["scope"] = validated["scope"]
            if cid:
                tokens["client_id"] = cid
            tokens["user_id"] = uid
            tokens["seed"] = seed
            tokens["identity_presence"] = _env_identity_presence()
            tokens["lineage"] = lineage
            tokens["revision"] = int(revision)
            tokens.pop("refreshed_at", None)
            tokens["state"] = "ready"
            save_tokens(tokens)
    except OAuth2Error:
        raise
    except (OSError, ValueError, TypeError, OverflowError):
        raise OAuth2Error(
            "unable to store OAuth 2.0 token refresh response"
        ) from None


def invalidate_access_token(access_token=None) -> bool:
    """Conditionally clear the access token only if it is still current.

    Never touches the token record when the current token differs from the
    token that received a 401. Returns whether a change was made.
    """
    with _token_lock():
        tokens = _read_tokens_raw()
        if not isinstance(tokens, dict) or not tokens:
            return False
        if not _record_lineage_matches(tokens):
            try:
                _quarantine_token_file("lineage_mismatch")
            except OAuth2Error:
                return False
            return False
        current = tokens.get("access_token", "")
        if not isinstance(current, str) or not current:
            return False
        if access_token is not None and current != access_token:
            return False
        tokens = dict(tokens)
        tokens.pop("access_token", None)
        tokens["expires_at"] = 0
        tokens.pop("pending_access_token", None)
        tokens.pop("pending_refresh_token", None)
        tokens.pop("pending_expires_at", None)
        uid, cid, seed = _identity_for_record(tokens)
        lineage = lineage_fingerprint(uid, cid, seed)
        try:
            revision = _store_bump_standalone(lineage, state_after="error")
        except Exception:  # noqa: BLE001 - keep file revision monotonic fallback
            revision = max(0, int(tokens.get("revision") or 0)) + 1
        tokens["lineage"] = lineage
        tokens["revision"] = int(revision)
        tokens["state"] = "error"
        try:
            _write_tokens_raw(tokens)
        except OSError:
            return False
        return True


def _doctor_status(profile_home=None) -> dict:
    record = _read_tokens_raw()
    revision = 0
    if isinstance(record, dict):
        try:
            revision = int(record.get("revision") or 0)
        except (TypeError, ValueError):
            revision = 0
    meta = _store_read_meta(profile_home=profile_home)
    if meta:
        try:
            revision = max(revision, int(meta.get("revision") or 0))
        except (TypeError, ValueError):
            pass
    lineage_ok = not (
        isinstance(record, dict) and record and not _record_lineage_matches(record)
    )
    usable = bool(
        lineage_ok
        and isinstance(record, dict)
        and isinstance(record.get("access_token"), str)
        and record.get("access_token")
    )
    pending = bool(
        lineage_ok
        and isinstance(record, dict)
        and (record.get("claim") or record.get("pending_access_token"))
    )
    meta_state = str((meta or {}).get("state") or "")
    meta_reason = str((meta or {}).get("reason") or "")
    meta_claim = str((meta or {}).get("claim") or "")
    if not lineage_ok:
        state = "error"
        reason = "lineage_mismatch"
    elif meta_state == "error":
        state = "error"
        reason = meta_reason or "error"
    elif usable:
        state = "refreshing" if (pending or meta_claim) else "ready"
        reason = meta_reason if state == "error" else ""
    elif pending and (record.get("claim") or meta_claim):
        state = "refreshing"
        reason = ""
    else:
        state = "idle"
        reason = ""
    if state not in TOKEN_STATES:
        state = "error"
    return {
        "state": state,
        "revision": int(revision),
        "reason": reason,
    }


def status(profile_home=None) -> dict:
    """Read-only OAuth 2.0 token state enum and monotonic revision."""
    return _doctor_status(profile_home=profile_home)


def doctor_status(profile_home=None) -> dict:
    return _doctor_status(profile_home=profile_home)


def token_status() -> dict:
    return _doctor_status()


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
        suffix = _token_endpoint_error_suffix(raw)
        raise OAuth2Error(
            f"HTTP {raw.status} on {method} {path}{suffix}",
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
