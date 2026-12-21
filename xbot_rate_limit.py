"""xbot_rate_limit: shared profile-scoped X rate limits and writer lease (#32).

One ``xbot.sqlite3`` ledger owns per-profile token buckets, reservations, and
bounded audit rows. Every API call goes through one guarded attempt loop in
``xbot_xapi.request``: writes require a fenced single-writer lease, reads use
separate budgets, and no unknown endpoint or unavailable store can reach HTTP.

Public contract (see issue #32):
  classify(method, path), reserve(...), observe(...), writer_lease(...),
  peek(...), hydration_cost(...), metrics_snapshot(...), RateLimitError,
  ERROR_KINDS, profile_scope(...), register_queue_depth_provider(...).
"""
from __future__ import annotations

import contextlib
import contextvars
import dataclasses
import datetime
import email.utils
import errno
import fcntl
import functools
import hashlib
import inspect
import json
import os
import re
import sys
import time
import urllib.parse
import uuid

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import xbot_store
import xbot_settings
import xbot_xapi

ERROR_KINDS = (
    "rate_limited",
    "quota_paused",
    "usage_capped",
    "writer_lease_busy",
    "writer_lease_lost",
    "store_unavailable",
    "unclassified_endpoint",
)

DEFAULT_SAFETY_MARGIN = 1.0
MIN_SAFETY_MARGIN = 0.1
MAX_SAFETY_MARGIN = 1.0
DEFAULT_WRITER_TTL = 60
MIN_WRITER_TTL = 40
MAX_WRITER_TTL = 300
DEFAULT_MAX_BACKOFF = 86400
DEFAULT_AUDIT_MAX = 1000
RESERVATION_TTL_SECONDS = 900
RESERVATION_RETENTION_SECONDS = 7 * 86400
MAX_RESERVATION_ROWS = 5000
MAX_GET_RETRIES = 2

_STREAM_LEASE_PREFIX = "x_writer:"
_ACCOUNT_META_KEY = "rate_account_id"


class RateLimitError(xbot_xapi.XApiError):
    """Typed fail-closed rate limiter / writer lease error."""

    def __init__(
        self,
        message="rate limit error",
        *,
        kind="rate_limited",
        status=None,
        body=None,
        retry_after=None,
        x_request_id=None,
        endpoint_key="",
        account_id="",
        app_id="",
        phase=None,
        after_send=False,
        action=None,
        mutating=None,
        headers=None,
    ):
        super().__init__(
            message,
            status=status,
            body=None,
            x_request_id=x_request_id,
            retry_after=retry_after,
            phase=phase,
            after_send=after_send,
            action=action,
            mutating=mutating,
            headers=headers,
        )
        self.kind = str(kind or "rate_limited")
        self.error_kind = self.kind
        self.endpoint_key = str(endpoint_key or "")
        self.account_id = str(account_id or "")
        self.app_id = str(app_id or "")
        self.body = None


@dataclasses.dataclass(frozen=True)
class BucketSpec:
    scope: str
    window_seconds: int
    limit: int


@dataclasses.dataclass(frozen=True)
class EndpointSpec:
    endpoint_key: str
    action: str
    buckets: tuple[BucketSpec, ...] = ()
    exempt: bool = False


@dataclasses.dataclass(frozen=True)
class Reservation:
    reservation_id: str
    profile_id: str
    account_id: str
    app_id: str
    action: str
    endpoint_key: str
    fencing_token: int
    status: str
    created_at: int
    expires_at: int


@dataclasses.dataclass(frozen=True)
class Outcome:
    kind: str
    status: int
    reservation_id: str = ""
    endpoint_key: str = ""
    account_id: str = ""
    app_id: str = ""
    retry_after: int | None = None
    x_request_id: str = ""
    observed_status: int | None = None


@dataclasses.dataclass(frozen=True)
class PeekResult:
    allowed: bool
    ok: bool
    reason: str = ""
    kind: str = ""
    endpoint_key: str = ""
    account_id: str = ""
    app_id: str = ""
    buckets: tuple = ()


# Verified X ceilings (docs checked 2026-12-15). Config may lower capacity,
# never raise the documented limit without a code/docs change.
ENDPOINT_MATRIX = {
    "post": EndpointSpec(
        "post",
        "post",
        (
            BucketSpec("user", 900, 100),
            BucketSpec("app", 86400, 10000),
        ),
    ),
    "like": EndpointSpec(
        "like",
        "like",
        (
            BucketSpec("user", 900, 50),
            BucketSpec("user", 86400, 1000),
        ),
    ),
    "tweet_read": EndpointSpec(
        "tweet_read",
        "read",
        (
            BucketSpec("app", 900, 450),
            BucketSpec("user", 900, 900),
        ),
    ),
    "mention_read": EndpointSpec(
        "mention_read",
        "read",
        (
            BucketSpec("app", 900, 450),
            BucketSpec("user", 900, 300),
        ),
    ),
    "user_tweets_read": EndpointSpec(
        "user_tweets_read",
        "read",
        (
            BucketSpec("app", 900, 10000),
            BucketSpec("user", 900, 900),
        ),
    ),
    "users_me_read": EndpointSpec(
        "users_me_read",
        "read",
        (BucketSpec("user", 900, 75),),
    ),
    "users_by_username_read": EndpointSpec(
        "users_by_username_read",
        "read",
        (
            BucketSpec("app", 900, 450),
            BucketSpec("user", 900, 300),
        ),
    ),
    "activity_subscriptions": EndpointSpec(
        "activity_subscriptions",
        "read",
        (BucketSpec("app", 900, 500),),
    ),
    "webhook_management": EndpointSpec(
        "webhook_management",
        "read",
        (BucketSpec("app", 900, 450),),
    ),
    "webhook_replay": EndpointSpec(
        "webhook_replay",
        "read",
        (BucketSpec("app", 900, 100),),
    ),
    "liked_tweets_read": EndpointSpec(
        "liked_tweets_read",
        "read",
        (
            BucketSpec("app", 900, 75),
            BucketSpec("user", 900, 75),
        ),
    ),
    "search_read": EndpointSpec(
        "search_read",
        "read",
        (
            BucketSpec("app", 900, 450),
            BucketSpec("user", 900, 900),
        ),
    ),
}
ENDPOINTS = ENDPOINT_MATRIX

_EXEMPT_ENDPOINTS = {
    "activity_stream": EndpointSpec("activity_stream", "exempt", (), True),
}

_RE_POST_TWEET = re.compile(r"^/tweets$")
_RE_LIKE_POST = re.compile(r"^/users/[^/]+/likes$")
_RE_LIKE_DELETE = re.compile(r"^/users/[^/]+/likes/[^/]+$")
_RE_TWEET_GET = re.compile(r"^/tweets/[^/]+$")
_RE_USERS_ME = re.compile(r"^/users/me$")
_RE_USER_BY_USERNAME = re.compile(r"^/users/by/username/[^/]+$")
_RE_MENTIONS = re.compile(r"^/users/[^/]+/mentions$")
_RE_USER_TWEETS = re.compile(r"^/users/[^/]+/tweets$")
_RE_ACTIVITY_SUBSCRIPTIONS = re.compile(
    r"^/activity/subscriptions(?:/[^/]+)?$"
)
_RE_WEBHOOKS = re.compile(r"^/webhooks(?:/[^/]+)?$")
_RE_LIKED_TWEETS = re.compile(r"^/users/[^/]+/liked_tweets$")
_RE_SEARCH_RECENT = re.compile(r"^/tweets/search/recent$")


def _normalize_path(path) -> str:
    raw = str(path or "")
    if (
        not raw
        or "#" in raw
        or "\\" in raw
        or any(ord(ch) <= 32 or ord(ch) >= 127 for ch in raw)
    ):
        raise RateLimitError(
            "unclassified X endpoint: invalid path",
            kind="unclassified_endpoint",
        )
    text = raw
    if "://" in text:
        text = urllib.parse.urlsplit(text).path or "/"
    else:
        text, _sep, _query = text.partition("?")
    if "%" in text:
        raise RateLimitError(
            "unclassified X endpoint: invalid path",
            kind="unclassified_endpoint",
        )
    if not text.startswith("/"):
        text = "/" + text
    if "//" in text or any(seg in (".", "..") for seg in text.split("/")):
        raise RateLimitError(
            "unclassified X endpoint: invalid path",
            kind="unclassified_endpoint",
        )
    if text.startswith("/2/"):
        text = text[2:]
    elif text == "/2":
        text = "/"
    if len(text) > 1 and text.endswith("/"):
        text = text.rstrip("/")
    return text


def classify(method, path) -> EndpointSpec:
    """Static method+normalized-path endpoint classification."""
    verb = str(method or "").strip().upper()
    norm = _normalize_path(path)
    if verb == "POST" and _RE_POST_TWEET.fullmatch(norm):
        return ENDPOINT_MATRIX["post"]
    if verb == "POST" and _RE_LIKE_POST.fullmatch(norm):
        return ENDPOINT_MATRIX["like"]
    if verb == "DELETE" and _RE_LIKE_DELETE.fullmatch(norm):
        return ENDPOINT_MATRIX["like"]
    if verb == "GET" and _RE_TWEET_GET.fullmatch(norm):
        return ENDPOINT_MATRIX["tweet_read"]
    if verb == "GET" and _RE_USERS_ME.fullmatch(norm):
        return ENDPOINT_MATRIX["users_me_read"]
    if verb == "GET" and _RE_USER_BY_USERNAME.fullmatch(norm):
        return ENDPOINT_MATRIX["users_by_username_read"]
    if verb == "GET" and _RE_MENTIONS.fullmatch(norm):
        return ENDPOINT_MATRIX["mention_read"]
    if verb == "GET" and _RE_USER_TWEETS.fullmatch(norm):
        return ENDPOINT_MATRIX["user_tweets_read"]
    if verb == "GET" and _RE_LIKED_TWEETS.fullmatch(norm):
        return ENDPOINT_MATRIX["liked_tweets_read"]
    if verb == "GET" and _RE_SEARCH_RECENT.fullmatch(norm):
        return ENDPOINT_MATRIX["search_read"]
    if verb == "GET" and norm == "/tweets":
        return ENDPOINT_MATRIX["tweet_read"]
    if verb == "GET" and norm == "/activity/stream":
        return _EXEMPT_ENDPOINTS["activity_stream"]
    if (
        verb in ("POST", "GET", "PUT", "DELETE")
        and _RE_ACTIVITY_SUBSCRIPTIONS.fullmatch(norm)
    ):
        return ENDPOINT_MATRIX["activity_subscriptions"]
    if verb == "POST" and norm == "/webhooks/replay":
        return ENDPOINT_MATRIX["webhook_replay"]
    if verb in ("POST", "GET", "PUT", "DELETE") and _RE_WEBHOOKS.fullmatch(norm):
        return ENDPOINT_MATRIX["webhook_management"]
    raise RateLimitError(
        f"unclassified X endpoint: {verb} {norm}",
        kind="unclassified_endpoint",
    )


def _spec_for_key(endpoint_key) -> EndpointSpec:
    if isinstance(endpoint_key, EndpointSpec):
        spec = endpoint_key
    else:
        key = str(endpoint_key or "").strip()
        if " " in key:
            parts = key.split(None, 1)
            spec = classify(parts[0], parts[1])
        elif key in ENDPOINT_MATRIX:
            spec = ENDPOINT_MATRIX[key]
        elif key in _EXEMPT_ENDPOINTS:
            spec = _EXEMPT_ENDPOINTS[key]
        else:
            spec = classify("GET", key)
    if spec.exempt:
        raise RateLimitError(
            f"endpoint {spec.endpoint_key} is exempt",
            kind="unclassified_endpoint",
        )
    return spec


def is_exempt(method, path) -> bool:
    return bool(classify(method, path).exempt)


def transient_error_decision(exc):
    """Return True/False for typed rate-limit/post-send errors, else None.

    Callers use this before legacy HTTP/store/text heuristics so:
      - usage_capped and unclassified_endpoint are terminal (False);
      - writer_lease_lost is transient only before any send (after_send False);
      - post-send store/lease/typed failures are terminal/unknown (False);
      - rate_limited, quota_paused and writer_lease_busy remain deferrable (True);
      - idempotent read 5xx/network/429/408/425 errors stay retryable;
      - writes are terminal after any send attempt.
    """
    after_send = bool(
        getattr(exc, "after_send", False)
        or getattr(exc, "phase", "") == "after_send"
    )
    error_type = str(getattr(exc, "error_type", "") or "").strip().lower()
    action_hint = str(getattr(exc, "action", "") or "").lower()
    mutating_hint = getattr(exc, "mutating", None)
    is_read_hint = action_hint == "read" or mutating_hint is False
    if getattr(exc, "transient", False) is True or error_type in _NETWORK_ERROR_TYPES:
        if not after_send or is_read_hint:
            return True
    kind = str(getattr(exc, "kind", "") or "").lower()
    if kind in ERROR_KINDS:
        if kind in ("usage_capped", "unclassified_endpoint"):
            return False
        if kind == "writer_lease_lost":
            return not after_send
        if kind == "store_unavailable":
            return not after_send
        if kind in ("writer_lease_busy", "rate_limited", "quota_paused"):
            return True
    if after_send:
        action = str(getattr(exc, "action", "") or "").lower()
        mutating = getattr(exc, "mutating", None)
        is_read = action == "read" or mutating is False
        if not is_read:
            return False
        status = getattr(exc, "status", None)
        try:
            code = int(status) if status is not None else None
        except (TypeError, ValueError):
            code = None
        if code is not None:
            if code in (408, 425, 429) or code >= 500:
                return True
            if code in (400, 401, 403, 404, 409, 410, 422):
                return False
        text = str(exc or "").lower()
        if any(
            term in text
            for term in (
                "missing credentials",
                "not authorized",
                "forbidden",
                "not found",
                "invalid",
            )
        ):
            return False
        if any(
            term in text
            for term in (
                "network",
                "timeout",
                "temporarily",
                "rate limit",
                "429",
                "500",
                "502",
                "503",
                "504",
                "unavailable",
                "connection",
            )
        ):
            return True
        return None
    return None


# ── profile context ─────────────────────────────────────────────────────────
_PROFILE_HOME = contextvars.ContextVar("xbot_rate_limit_profile_home", default=None)


def pre_send_deferrable(exc) -> bool:
    """True only for a no-HTTP-attempt failure that is safe to retry pre-write."""
    after_send = bool(
        getattr(exc, "after_send", False)
        or getattr(exc, "phase", "") == "after_send"
    )
    if after_send:
        return False
    decision = transient_error_decision(exc)
    if decision is not None:
        return decision
    if isinstance(exc, xbot_store.StoreError):
        return True
    if isinstance(exc, TimeoutError) or _is_network_oserror(exc):
        return True
    return False


_READ_HTTP_STATUS_RE = re.compile(r"\bHTTP\s+(\d{3})\b")
_READ_DETERMINISTIC_HTTP = (400, 401, 403, 404, 409, 410, 422)
_READ_TRANSIENT_HTTP = (408, 425, 429)
_READ_DETERMINISTIC_TERMS = (
    "missing credentials",
    "no oauth 2.0 user token",
    "set xbot_app_bearer_token",
    "not authorized",
    "unauthorized",
    "forbidden",
    "not found",
    "deleted",
    "protected",
    "invalid",
    "mismatch",
    "usage capped",
    "usage_capped",
    "unclassified endpoint",
    "unclassified_endpoint",
)
_READ_TRANSIENT_TERMS = (
    "timeout",
    "timed out",
    "time out",
    "temporarily",
    "rate limit",
    "retry-after",
    "paused",
    "quota_paused",
    "network",
    "connection",
    "reset",
    "unavailable",
    "store_unavailable",
    "writer lease",
    "writer_lease_busy",
    "writer_lease_lost",
    "eof",
)


def _read_http_status(value) -> int | None:
    status = getattr(value, "status", None)
    if isinstance(status, str) and status.strip().isdigit():
        status = int(status.strip())
    if isinstance(status, int) and not isinstance(status, bool):
        return status
    code = getattr(value, "code", None)
    if isinstance(code, str) and code.strip().isdigit():
        code = int(code.strip())
    if isinstance(code, int) and not isinstance(code, bool):
        return code
    match = _READ_HTTP_STATUS_RE.search(str(value or ""))
    if match is None:
        return None
    try:
        return int(match.group(1))
    except (TypeError, ValueError):
        return None


_NETWORK_ERRNOS = frozenset(
    {
        errno.ETIMEDOUT,
        errno.ECONNRESET,
        errno.ECONNREFUSED,
        errno.ECONNABORTED,
        errno.EHOSTUNREACH,
        errno.ENETUNREACH,
        errno.EPIPE,
    }
)
_NETWORK_ERROR_TYPES = frozenset(
    {
        "refresh_network",
        "refresh_timeout",
        "timeout",
        "transport",
        "network",
        "connection",
    }
)


def _is_network_oserror(exc) -> bool:
    if isinstance(exc, (PermissionError, FileNotFoundError, IsADirectoryError,
                        NotADirectoryError, FileExistsError)):
        return False
    if isinstance(exc, ConnectionError):
        return True
    if getattr(exc, "errno", None) in _NETWORK_ERRNOS:
        return True
    return False


def read_only_transient_error(exc) -> bool:
    """Classify a read-only lookup exception as transient vs deterministic.

    Unlike ``pre_send_deferrable`` (which governs write attempts), a read-only
    pre-send GET has no public-X write side effect even when the transport marks
    the failed attempt ``after_send=True``. Deterministic HTTP 4xx/auth/missing
    credential errors and typed terminal rate outcomes return False; network
    timeouts/5xx/rate-limit pauses and transient store/lease classes return True.
    """
    if exc is None:
        return False
    error_type = str(getattr(exc, "error_type", "") or "").strip().lower()
    if getattr(exc, "transient", False) is True or error_type in _NETWORK_ERROR_TYPES:
        return True
    kind = str(getattr(exc, "kind", "") or getattr(exc, "error_kind", "") or "").lower()
    if kind in ERROR_KINDS:
        return kind not in ("usage_capped", "unclassified_endpoint")
    if isinstance(exc, TimeoutError):
        return True
    if isinstance(exc, OSError):
        return _is_network_oserror(exc)
    if isinstance(exc, xbot_store.StoreError):
        return True
    status = _read_http_status(exc)
    if status is not None:
        if status in _READ_DETERMINISTIC_HTTP:
            return False
        if status in _READ_TRANSIENT_HTTP or status >= 500:
            return True
    text = str(exc or "").lower()
    if any(term in text for term in _READ_DETERMINISTIC_TERMS):
        return False
    return any(term in text for term in _READ_TRANSIENT_TERMS)


def read_only_transient_reason(value) -> bool:
    """Classify a canonical lookup-failure reason string.

    Only canonical lookup/transport prefixes are eligible; arbitrary denial
    prose (which may embed untrusted handles such as ``@timeout``) is never
    substring-classified as transient.
    """
    text = str(value or "").strip().lower()
    if not text:
        return False
    if not text.startswith(
        (
            "thread root ",
            "tweet lookup failed",
            "target lookup failed",
            "owner thread check failed",
            "x api ",
        )
    ):
        return False
    status = _read_http_status(value)
    if status is not None:
        if status in _READ_DETERMINISTIC_HTTP:
            return False
        if status in _READ_TRANSIENT_HTTP or status >= 500:
            return True
    if any(term in text for term in _READ_DETERMINISTIC_TERMS):
        return False
    return any(term in text for term in _READ_TRANSIENT_TERMS)


@contextlib.contextmanager
def profile_scope(profile_home):
    """Bind the active profile home for nested X API calls (contextvar)."""
    if profile_home is None or str(profile_home).strip() == "":
        yield None
        return
    value = os.path.expanduser(str(profile_home))
    token = _PROFILE_HOME.set(value)
    try:
        yield value
    finally:
        _PROFILE_HOME.reset(token)


def current_profile_home():
    return _PROFILE_HOME.get()


def resolve_profile_home(profile_home=None) -> str:
    if profile_home is not None and str(profile_home).strip():
        return os.path.expanduser(str(profile_home))
    scoped = current_profile_home()
    if scoped:
        return scoped
    return xbot_settings.default_profile_home()


# Backwards-friendly alias used by entry-point wiring.
bind_profile = profile_scope


def scoped_profile_kwarg(argname="profile_home"):
    """Decorator binding the contextvar from a function keyword argument."""

    def decorate(fn):
        try:
            signature = inspect.signature(fn)
        except (TypeError, ValueError):
            signature = None

        def _extract(args, kwargs):
            if signature is not None:
                try:
                    bound = signature.bind_partial(*args, **kwargs)
                    value = bound.arguments.get(argname)
                    if value is not None:
                        return value
                except TypeError:
                    pass
            return kwargs.get(argname)

        if inspect.iscoroutinefunction(fn):
            @functools.wraps(fn)
            async def async_wrapper(*args, **kwargs):
                with profile_scope(_extract(args, kwargs)):
                    return await fn(*args, **kwargs)

            return async_wrapper

        @functools.wraps(fn)
        def sync_wrapper(*args, **kwargs):
            with profile_scope(_extract(args, kwargs)):
                return fn(*args, **kwargs)

        return sync_wrapper

    return decorate


def scoped_profile_attr(attr="_profile_home"):
    """Decorator binding the contextvar from an instance attribute."""

    def decorate(fn):
        if inspect.iscoroutinefunction(fn):
            @functools.wraps(fn)
            async def async_wrapper(self, *args, **kwargs):
                with profile_scope(getattr(self, attr, None)):
                    return await fn(self, *args, **kwargs)

            return async_wrapper

        @functools.wraps(fn)
        def sync_wrapper(self, *args, **kwargs):
            with profile_scope(getattr(self, attr, None)):
                return fn(self, *args, **kwargs)

        return sync_wrapper

    return decorate


# ── config / helpers ────────────────────────────────────────────────────────
def _cfg(profile_home):
    try:
        settings = xbot_settings.load_profile_config_settings(profile_home)
        return xbot_settings.PluginConfig(
            settings=settings, profile_home=profile_home
        ).rate_limit_cfg()
    except Exception:  # noqa: BLE001 - fall back to documented defaults
        return {
            "safety_margin": DEFAULT_SAFETY_MARGIN,
            "writer_ttl_seconds": DEFAULT_WRITER_TTL,
            "max_backoff_seconds": DEFAULT_MAX_BACKOFF,
            "audit_max": DEFAULT_AUDIT_MAX,
            "get_retries": 0,
        }


def _safety_margin(profile_home) -> float:
    raw = _cfg(profile_home).get("safety_margin", DEFAULT_SAFETY_MARGIN)
    try:
        value = float(raw)
    except (TypeError, ValueError):
        value = DEFAULT_SAFETY_MARGIN
    return max(MIN_SAFETY_MARGIN, min(MAX_SAFETY_MARGIN, value))


def _max_backoff(profile_home) -> int:
    raw = _cfg(profile_home).get("max_backoff_seconds", DEFAULT_MAX_BACKOFF)
    try:
        return max(1, min(86400, int(raw)))
    except (TypeError, ValueError):
        return DEFAULT_MAX_BACKOFF


def _audit_max(profile_home) -> int:
    raw = _cfg(profile_home).get("audit_max", DEFAULT_AUDIT_MAX)
    try:
        return max(1, min(100000, int(raw)))
    except (TypeError, ValueError):
        return DEFAULT_AUDIT_MAX


def _get_retries(profile_home) -> int:
    raw = _cfg(profile_home).get("get_retries", 0)
    try:
        return max(0, min(MAX_GET_RETRIES, int(raw)))
    except (TypeError, ValueError):
        return 0


def _http_timeout() -> float:
    try:
        return max(0.1, float(os.environ.get("XBOT_HTTP_TIMEOUT", "20")))
    except (TypeError, ValueError):
        return 20.0


def auto_writer_lease_ttl(profile_home) -> int:
    """TTL for auto-acquired leases covering worst-case attempts plus refresh."""
    base = _clamp_ttl(None, profile_home)
    worst_case = int(4 * _http_timeout()) + 30
    return _clamp_ttl(max(base, worst_case), profile_home)


def _clamp_ttl(ttl, profile_home) -> int:
    max_ttl = MAX_WRITER_TTL
    min_ttl = min(max_ttl, max(MIN_WRITER_TTL, int(2 * _http_timeout()) + 5))
    if ttl is None:
        raw = _cfg(profile_home).get("writer_ttl_seconds", DEFAULT_WRITER_TTL)
    else:
        raw = ttl
    try:
        value = int(raw)
    except (TypeError, ValueError):
        value = DEFAULT_WRITER_TTL
    return max(min_ttl, min(max_ttl, value))


def _eval_now(now=None) -> int:
    if callable(now):
        try:
            return int(now())
        except Exception:  # noqa: BLE001
            return int(time.time())
    if now is not None:
        try:
            return int(now)
        except (TypeError, ValueError):
            return int(time.time())
    return int(time.time())


def _open_store(profile_home, now=None):
    resolved = resolve_profile_home(profile_home)
    try:
        return xbot_store.open_store(profile_home=resolved, now=now)
    except RateLimitError:
        raise
    except Exception as exc:  # noqa: BLE001 - fail closed before HTTP
        raise RateLimitError(
            "xbot rate-limit store unavailable",
            kind="store_unavailable",
        ) from exc


@contextlib.contextmanager
def _transaction(store):
    try:
        with store.transaction() as conn:
            yield conn
    except (RateLimitError, _Deny):
        raise
    except Exception as exc:  # noqa: BLE001
        raise RateLimitError(
            "xbot rate-limit store unavailable",
            kind="store_unavailable",
        ) from exc


@contextlib.contextmanager
def _read(store):
    try:
        with store.read() as conn:
            yield conn
    except RateLimitError:
        raise
    except Exception as exc:  # noqa: BLE001
        raise RateLimitError(
            "xbot rate-limit store unavailable",
            kind="store_unavailable",
        ) from exc


class _Deny(Exception):
    def __init__(self, kind, message="", scope="", window_seconds=0):
        super().__init__(message or kind)
        self.kind = str(kind)
        self.message = str(message or kind)
        self.scope = str(scope or "")
        self.window_seconds = int(window_seconds or 0)


# ── identifiers ─────────────────────────────────────────────────────────────
def app_id_from_env() -> str:
    """Non-secret stable app identifier from OAuth client/consumer key."""
    client_id = os.environ.get("XBOT_CLIENT_ID", "").strip()
    consumer_key = os.environ.get("XBOT_CONSUMER_KEY", "").strip()
    basis = client_id or consumer_key
    digest = hashlib.sha256(("xbot-app:" + basis).encode("utf-8")).hexdigest()
    return "app:" + digest[:24]


def cached_account_id(profile_home, *, now=None) -> str:
    env_id = os.environ.get("XBOT_USER_ID", "").strip()
    if env_id:
        return env_id
    store = _open_store(profile_home, now=now)
    try:
        with _read(store) as conn:
            row = conn.execute(
                "SELECT value FROM meta WHERE profile_id=? AND key=?",
                (store.profile_id, _ACCOUNT_META_KEY),
            ).fetchone()
            if row is not None and str(row["value"] or "").strip():
                return str(row["value"]).strip()
    except RateLimitError:
        raise
    except Exception as exc:  # noqa: BLE001
        raise RateLimitError(
            "xbot rate-limit store unavailable",
            kind="store_unavailable",
        ) from exc
    return ""


def remember_account_id(profile_home, account_id, *, now=None) -> str:
    account = str(account_id or "").strip()
    if not account:
        raise ValueError("account id is empty")
    store = _open_store(profile_home, now=now)
    try:
        with _transaction(store) as conn:
            row = conn.execute(
                "SELECT value FROM meta WHERE profile_id=? AND key=?",
                (store.profile_id, _ACCOUNT_META_KEY),
            ).fetchone()
            if row is None:
                conn.execute(
                    "INSERT INTO meta(profile_id, key, value) VALUES(?,?,?)",
                    (store.profile_id, _ACCOUNT_META_KEY, account),
                )
            else:
                conn.execute(
                    "UPDATE meta SET value=? WHERE profile_id=? AND key=?",
                    (account, store.profile_id, _ACCOUNT_META_KEY),
                )
    except RateLimitError:
        raise
    except Exception as exc:  # noqa: BLE001
        raise RateLimitError(
            "xbot rate-limit store unavailable",
            kind="store_unavailable",
        ) from exc
    return account


@contextlib.contextmanager
def _account_lock(profile_home, now=None):
    store = _open_store(profile_home, now=now)
    path = os.path.join(store.state_dir, ".xbot_rate_account.lock")
    fd = None
    try:
        os.makedirs(store.state_dir, mode=0o700, exist_ok=True)
        fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX)
    except RateLimitError:
        raise
    except Exception as exc:  # noqa: BLE001
        if fd is not None:
            with contextlib.suppress(Exception):
                os.close(fd)
        raise RateLimitError(
            "xbot rate-limit store unavailable",
            kind="store_unavailable",
        ) from exc
    try:
        yield
    finally:
        if fd is not None:
            with contextlib.suppress(Exception):
                fcntl.flock(fd, fcntl.LOCK_UN)
            with contextlib.suppress(Exception):
                os.close(fd)


def resolve_account_id(profile_home, fetch, *, now=None) -> str:
    """Resolve XBOT_USER_ID or cached meta once under a cross-process lock."""
    env_id = os.environ.get("XBOT_USER_ID", "").strip()
    if env_id:
        return env_id
    cached = cached_account_id(profile_home, now=now)
    if cached:
        return cached
    with _account_lock(profile_home, now=now):
        cached = cached_account_id(profile_home, now=now)
        if cached:
            return cached
        account = str(fetch() or "").strip()
        if not account:
            raise xbot_xapi.XApiError("could not resolve X account id via /users/me")
        return remember_account_id(profile_home, account, now=now)


def unresolved_endpoint_decision(profile_home, endpoint_key, *, now=None) -> str:
    """Conservative pre-bootstrap budget decision for an unresolved account.

    Returns an ERROR_KINDS string when any existing modeled bucket for the
    endpoint is paused/capped/exhausted, else "" (no rows or all allowed).
    """
    spec = _spec_for_key(endpoint_key)
    profile = resolve_profile_home(profile_home)
    now_val = _eval_now(now)
    margin = _safety_margin(profile)
    store = _open_store(profile, now=now)
    try:
        with _read(store) as conn:
            profile_id = store.profile_id
            for bspec in spec.buckets:
                scope = str(bspec.scope)
                window = int(bspec.window_seconds)
                key = _bucket_key(spec.endpoint_key, scope, window)
                capacity = _capacity(bspec.limit, margin)
                rows = conn.execute(
                    "SELECT * FROM x_rate_buckets WHERE profile_id=?"
                    " AND scope=? AND bucket_key=? AND window_seconds=?",
                    (profile_id, scope, key, window),
                ).fetchall()
                for row in rows:
                    data = _row_to_bucket(row)
                    data["capacity"] = capacity
                    if str(data.get("pause_reason") or "") == "usage_capped":
                        return "usage_capped"
                    if int(data.get("blocked_until") or 0) > now_val:
                        return "quota_paused"
                    if now_val >= int(data.get("reset_at") or 0):
                        continue
                    if float(data.get("tokens") or 0.0) < 1.0:
                        return "rate_limited"
    except RateLimitError:
        raise
    except Exception as exc:  # noqa: BLE001
        raise RateLimitError(
            "xbot rate-limit store unavailable",
            kind="store_unavailable",
        ) from exc
    return ""


def bootstrap_lease_decision(
    profile_home,
    action,
    owner=None,
    fencing_token=None,
    *,
    now=None,
) -> str:
    """Pre-bootstrap lease identity check when the account id is unresolved.

    Returns:
      - ``"valid"`` when supplied owner+fence match an active action lease;
      - ``"stale"`` when supplied owner/fence are absent/stale/mismatched;
      - ``"busy"`` when no explicit holder was supplied but an active lease exists;
      - ``"none"`` when no explicit holder was supplied and no lease is active.
    """
    profile = resolve_profile_home(profile_home)
    now_val = _eval_now(now)
    store = _open_store(profile, now=now)
    pattern = f"{_STREAM_LEASE_PREFIX}%{':'}{str(action)}"
    try:
        with _read(store) as conn:
            rows = conn.execute(
                "SELECT lease_name, owner, fencing_token FROM leases"
                " WHERE profile_id=? AND lease_name LIKE ? AND expires_at>?",
                (store.profile_id, pattern, now_val),
            ).fetchall()
    except RateLimitError:
        raise
    except Exception as exc:  # noqa: BLE001
        raise RateLimitError(
            "xbot rate-limit store unavailable",
            kind="store_unavailable",
        ) from exc
    supplied = owner is not None or fencing_token is not None
    if not supplied:
        return "busy" if rows else "none"
    supplied_owner = "" if owner is None else str(owner)
    supplied_fence = None
    if fencing_token is not None:
        try:
            supplied_fence = int(fencing_token)
        except (TypeError, ValueError):
            supplied_fence = None
    if not supplied_owner or supplied_fence is None:
        return "stale"
    for row in rows:
        if (
            str(row["owner"]) == supplied_owner
            and int(row["fencing_token"]) == supplied_fence
        ):
            return "valid"
    return "stale"


def has_active_writer_lease(profile_home, action, *, now=None) -> bool:
    """True when any account/action writer lease is active for this profile."""
    return bootstrap_lease_decision(profile_home, action, None, None, now=now) == "busy"


def adopt_bootstrap_account(
    profile_home, provisional_account, account_id, *, now=None
) -> str:
    """Re-key provisional bootstrap bucket/reservations to the resolved account."""
    prov = str(provisional_account or "")
    acct = str(account_id or "").strip()
    if not acct or prov == acct:
        return acct
    profile = resolve_profile_home(profile_home)
    store = _open_store(profile, now=now)
    try:
        with _transaction(store) as conn:
            profile_id = store.profile_id
            conn.execute(
                "UPDATE x_rate_reservations SET account_id=?"
                " WHERE profile_id=? AND account_id=?",
                (acct, profile_id, prov),
            )
            rows = conn.execute(
                "SELECT * FROM x_rate_buckets WHERE profile_id=? AND scope='user'"
                " AND subject_id=?",
                (profile_id, prov),
            ).fetchall()
            for row in rows:
                bucket = dict(row)
                existing = conn.execute(
                    "SELECT * FROM x_rate_buckets WHERE profile_id=? AND app_id=?"
                    " AND scope=? AND subject_id=? AND bucket_key=?"
                    " AND window_seconds=?",
                    (
                        profile_id,
                        bucket["app_id"],
                        bucket["scope"],
                        acct,
                        bucket["bucket_key"],
                        int(bucket["window_seconds"]),
                    ),
                ).fetchone()
                if existing is None:
                    conn.execute(
                        "UPDATE x_rate_buckets SET subject_id=? WHERE profile_id=?"
                        " AND app_id=? AND scope=? AND subject_id=?"
                        " AND bucket_key=? AND window_seconds=?",
                        (
                            acct,
                            profile_id,
                            bucket["app_id"],
                            bucket["scope"],
                            prov,
                            bucket["bucket_key"],
                            int(bucket["window_seconds"]),
                        ),
                    )
                    continue
                merged = dict(existing)
                cap = float(merged.get("capacity") or 0.0)
                tokens = (
                    float(merged.get("tokens") or 0.0)
                    + float(bucket.get("tokens") or 0.0)
                    - cap
                )
                merged["tokens"] = max(0.0, min(cap, tokens))
                merged["capacity"] = cap
                merged["consecutive_429"] = max(
                    int(merged.get("consecutive_429") or 0),
                    int(bucket.get("consecutive_429") or 0),
                )
                merged["total_429"] = int(merged.get("total_429") or 0) + int(
                    bucket.get("total_429") or 0
                )
                merged["total_backoff_seconds"] = float(
                    merged.get("total_backoff_seconds") or 0.0
                ) + float(bucket.get("total_backoff_seconds") or 0.0)
                merged["blocked_until"] = max(
                    int(merged.get("blocked_until") or 0),
                    int(bucket.get("blocked_until") or 0),
                )
                merged["reset_at"] = max(
                    int(merged.get("reset_at") or 0),
                    int(bucket.get("reset_at") or 0),
                )
                merged["updated_at"] = max(
                    int(merged.get("updated_at") or 0),
                    int(bucket.get("updated_at") or 0),
                )
                if str(bucket.get("pause_reason") or "") == "usage_capped":
                    merged["pause_reason"] = "usage_capped"
                if int(bucket.get("updated_at") or 0) >= int(
                    merged.get("updated_at") or 0
                ):
                    merged["last_status"] = int(bucket.get("last_status") or 0)
                    merged["last_endpoint"] = str(bucket.get("last_endpoint") or "")
                merged["_exists"] = True
                _save_bucket_tx(conn, profile_id, merged)
                conn.execute(
                    "DELETE FROM x_rate_buckets WHERE profile_id=? AND app_id=?"
                    " AND scope=? AND subject_id=? AND bucket_key=?"
                    " AND window_seconds=?",
                    (
                        profile_id,
                        bucket["app_id"],
                        bucket["scope"],
                        prov,
                        bucket["bucket_key"],
                        int(bucket["window_seconds"]),
                    ),
                )
    except RateLimitError:
        raise
    except Exception as exc:  # noqa: BLE001
        raise RateLimitError(
            "xbot rate-limit store unavailable",
            kind="store_unavailable",
        ) from exc
    return acct


# ── bucket persistence ──────────────────────────────────────────────────────
def _bucket_key(endpoint_key, scope, window_seconds) -> str:
    return f"{endpoint_key}:{scope}:{int(window_seconds)}"


def _subject_id(scope, account_id, app_id) -> str:
    return str(account_id if scope == "user" else app_id)


def _capacity(spec_limit, margin) -> float:
    return float(int(spec_limit)) * float(margin)


def _row_to_bucket(row) -> dict:
    data = dict(row)
    data["_exists"] = True
    return data


def _new_bucket(
    spec: EndpointSpec,
    bspec: BucketSpec,
    account_id,
    app_id,
    capacity,
    now,
) -> dict:
    scope = str(bspec.scope)
    window = int(bspec.window_seconds)
    return {
        "app_id": str(app_id),
        "scope": scope,
        "subject_id": _subject_id(scope, account_id, app_id),
        "bucket_key": _bucket_key(spec.endpoint_key, scope, window),
        "window_seconds": window,
        "capacity": float(capacity),
        "tokens": float(capacity),
        "updated_at": int(now),
        "reset_at": int(now) + window,
        "blocked_until": 0,
        "consecutive_429": 0,
        "total_429": 0,
        "total_backoff_seconds": 0.0,
        "last_status": 0,
        "last_endpoint": spec.endpoint_key,
        "pause_reason": "",
        "_exists": False,
    }


def _get_or_create_bucket_tx(
    conn,
    profile_id,
    app_id,
    spec,
    bspec,
    account_id,
    margin,
    now,
) -> dict:
    scope = str(bspec.scope)
    window = int(bspec.window_seconds)
    subject = _subject_id(scope, account_id, app_id)
    key = _bucket_key(spec.endpoint_key, scope, window)
    capacity = _capacity(bspec.limit, margin)
    row = conn.execute(
        "SELECT * FROM x_rate_buckets WHERE profile_id=? AND app_id=?"
        " AND scope=? AND subject_id=? AND bucket_key=? AND window_seconds=?",
        (profile_id, str(app_id), scope, subject, key, window),
    ).fetchone()
    if row is None:
        return _new_bucket(spec, bspec, account_id, app_id, capacity, now)
    data = _row_to_bucket(row)
    data["capacity"] = capacity
    if float(data.get("tokens") or 0.0) > capacity:
        data["tokens"] = capacity
    if str(data.get("pause_reason") or "") != "usage_capped":
        if now >= int(data.get("reset_at") or 0):
            data["tokens"] = capacity
            data["reset_at"] = int(now) + window
            data["updated_at"] = int(now)
        if int(data.get("blocked_until") or 0) <= int(now):
            data["blocked_until"] = 0
    return data


def _effective_bucket_from_row(
    conn,
    profile_id,
    app_id,
    spec,
    bspec,
    account_id,
    margin,
    now,
) -> dict:
    """Non-mutating effective bucket state for peek/metrics."""
    scope = str(bspec.scope)
    window = int(bspec.window_seconds)
    subject = _subject_id(scope, account_id, app_id)
    key = _bucket_key(spec.endpoint_key, scope, window)
    capacity = _capacity(bspec.limit, margin)
    row = conn.execute(
        "SELECT * FROM x_rate_buckets WHERE profile_id=? AND app_id=?"
        " AND scope=? AND subject_id=? AND bucket_key=? AND window_seconds=?",
        (profile_id, str(app_id), scope, subject, key, window),
    ).fetchone()
    if row is None:
        return _new_bucket(spec, bspec, account_id, app_id, capacity, now)
    data = _row_to_bucket(row)
    data["capacity"] = capacity
    if str(data.get("pause_reason") or "") != "usage_capped":
        if now >= int(data.get("reset_at") or 0):
            data["tokens"] = capacity
            data["reset_at"] = int(now) + window
            data["updated_at"] = int(now)
        if int(data.get("blocked_until") or 0) <= int(now):
            data["blocked_until"] = 0
    if float(data.get("tokens") or 0.0) > capacity:
        data["tokens"] = capacity
    return data


def _save_bucket_tx(conn, profile_id, bucket) -> None:
    args_update = (
        float(bucket["capacity"]),
        float(bucket["tokens"]),
        int(bucket["updated_at"]),
        int(bucket["reset_at"]),
        int(bucket["blocked_until"]),
        int(bucket["consecutive_429"]),
        int(bucket["total_429"]),
        float(bucket["total_backoff_seconds"]),
        int(bucket["last_status"]),
        str(bucket["last_endpoint"]),
        str(bucket.get("pause_reason") or ""),
        profile_id,
        str(bucket["app_id"]),
        str(bucket["scope"]),
        str(bucket["subject_id"]),
        str(bucket["bucket_key"]),
        int(bucket["window_seconds"]),
    )
    if bucket.get("_exists"):
        conn.execute(
            "UPDATE x_rate_buckets SET capacity=?, tokens=?, updated_at=?,"
            " reset_at=?, blocked_until=?, consecutive_429=?, total_429=?,"
            " total_backoff_seconds=?, last_status=?, last_endpoint=?,"
            " pause_reason=? WHERE profile_id=? AND app_id=? AND scope=?"
            " AND subject_id=? AND bucket_key=? AND window_seconds=?",
            args_update,
        )
    else:
        conn.execute(
            "INSERT INTO x_rate_buckets(profile_id, capacity, tokens, updated_at,"
            " reset_at, blocked_until, consecutive_429, total_429,"
            " total_backoff_seconds, last_status, last_endpoint, pause_reason,"
            " app_id, scope, subject_id, bucket_key, window_seconds)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (profile_id,) + args_update[:-6] + (
                str(bucket["app_id"]),
                str(bucket["scope"]),
                str(bucket["subject_id"]),
                str(bucket["bucket_key"]),
                int(bucket["window_seconds"]),
            ),
        )
        bucket["_exists"] = True


def _next_audit_id_tx(conn, store, profile_id) -> int:
    try:
        return int(store._next_seq(conn, "x_rate_audit"))
    except Exception:  # noqa: BLE001
        row = conn.execute(
            "SELECT COALESCE(MAX(audit_id), 0) + 1 AS n FROM x_rate_audit"
            " WHERE profile_id=?",
            (profile_id,),
        ).fetchone()
        return int(row["n"] if row is not None else 1)


def _record_audit_tx(
    conn,
    store,
    profile_id,
    *,
    action,
    kind="",
    endpoint_key="",
    account_id="",
    app_id="",
    scope="",
    window_seconds=0,
    status=None,
    now,
    audit_max=DEFAULT_AUDIT_MAX,
) -> None:
    audit_id = _next_audit_id_tx(conn, store, profile_id)
    conn.execute(
        "INSERT INTO x_rate_audit(profile_id, audit_id, ts, action, kind,"
        " endpoint_key, account_id, app_id, scope, window_seconds, status)"
        " VALUES(?,?,?,?,?,?,?,?,?,?,?)",
        (
            profile_id,
            audit_id,
            int(now),
            str(action or "")[:64],
            str(kind or "")[:64],
            str(endpoint_key or "")[:64],
            str(account_id or "")[:64],
            str(app_id or "")[:64],
            str(scope or "")[:16],
            int(window_seconds or 0),
            None if status is None else int(status),
        ),
    )
    if audit_max:
        conn.execute(
            "DELETE FROM x_rate_audit WHERE profile_id=? AND audit_id NOT IN ("
            "SELECT audit_id FROM x_rate_audit WHERE profile_id=?"
            " ORDER BY audit_id DESC LIMIT ?)",
            (profile_id, profile_id, int(audit_max)),
        )


def _bump_state_counter_tx(conn, profile_id, name, now, delta=1) -> int:
    key = f"x_rate:stat:{str(name)}"
    row = conn.execute(
        "SELECT value FROM state_kv WHERE profile_id=? AND key=?",
        (profile_id, key),
    ).fetchone()
    try:
        value = int(row["value"]) if row is not None else 0
    except (TypeError, ValueError):
        value = 0
    value = max(0, value + int(delta))
    if row is None:
        conn.execute(
            "INSERT INTO state_kv(profile_id, key, value, updated_at)"
            " VALUES(?,?,?,?)",
            (profile_id, key, str(value), int(now)),
        )
    else:
        conn.execute(
            "UPDATE state_kv SET value=?, updated_at=? WHERE profile_id=? AND key=?",
            (str(value), int(now), profile_id, key),
        )
    return value


def _record_lease_event(profile_home, action, *, lease_name="", now=None):
    with contextlib.suppress(Exception):
        profile = resolve_profile_home(profile_home)
        now_val = _eval_now(now)
        store = _open_store(profile, now=now)
        audit_max = _audit_max(profile)
        with _transaction(store) as conn:
            _bump_state_counter_tx(conn, store.profile_id, action, now_val)
            _record_audit_tx(
                conn,
                store,
                store.profile_id,
                action=action,
                kind=action,
                endpoint_key=str(lease_name or "")[:64],
                now=now_val,
                audit_max=audit_max,
            )


def _expire_reservations_standalone(profile_home, now=None) -> None:
    with contextlib.suppress(Exception):
        profile = resolve_profile_home(profile_home)
        now_val = _eval_now(now)
        store = _open_store(profile, now=now)
        with _transaction(store) as conn:
            _expire_reservations_tx(conn, store.profile_id, now_val)


def _expire_reservations_tx(conn, profile_id, now) -> int:
    cur = conn.execute(
        "UPDATE x_rate_reservations SET status='expired',"
        " finished_at=COALESCE(finished_at, ?)"
        " WHERE profile_id=? AND status='reserved' AND expires_at<=?",
        (int(now), profile_id, int(now)),
    )
    expired = int(cur.rowcount or 0)
    conn.execute(
        "DELETE FROM x_rate_reservations WHERE profile_id=?"
        " AND status!='reserved' AND COALESCE(finished_at, created_at)<?",
        (profile_id, int(now) - RESERVATION_RETENTION_SECONDS),
    )
    conn.execute(
        "DELETE FROM x_rate_reservations WHERE profile_id=?"
        " AND status!='reserved' AND reservation_id NOT IN ("
        "SELECT reservation_id FROM x_rate_reservations WHERE profile_id=?"
        " AND status!='reserved' ORDER BY created_at DESC, reservation_id DESC"
        " LIMIT ?)",
        (profile_id, profile_id, MAX_RESERVATION_ROWS),
    )
    return expired


def _safe_audit(profile_home, action, *, kind="", endpoint_key="", account_id="",
                app_id="", scope="", window_seconds=0, status=None, now=None):
    with contextlib.suppress(Exception):
        store = _open_store(profile_home, now=now)
        with _transaction(store) as conn:
            _record_audit_tx(
                conn,
                store,
                store.profile_id,
                action=action,
                kind=kind,
                endpoint_key=endpoint_key,
                account_id=account_id,
                app_id=app_id,
                scope=scope,
                window_seconds=window_seconds,
                status=status,
                now=int(now if now is not None else time.time()),
                audit_max=_audit_max(resolve_profile_home(profile_home)),
            )


# ── lease validation ────────────────────────────────────────────────────────
def _writer_lease_name(account_id, action) -> str:
    return f"{_STREAM_LEASE_PREFIX}{str(account_id)}:{str(action)}"


def _require_lease_tx(
    conn,
    profile_id,
    account_id,
    action,
    owner,
    fencing_token,
    now,
) -> bool:
    if owner is None or str(owner) == "" or fencing_token is None:
        return False
    try:
        token = int(fencing_token)
    except (TypeError, ValueError):
        return False
    name = _writer_lease_name(account_id, action)
    row = conn.execute(
        "SELECT owner, fencing_token, expires_at FROM leases"
        " WHERE profile_id=? AND lease_name=?",
        (profile_id, name),
    ).fetchone()
    if row is None:
        return False
    return bool(
        str(row["owner"]) == str(owner)
        and int(row["fencing_token"]) == token
        and int(row["expires_at"]) > int(now)
    )


# ── writer lease ────────────────────────────────────────────────────────────
class WriterLeaseHandle:
    """Non-blocking fenced writer lease handle yielded by ``writer_lease``."""

    def __init__(
        self,
        store,
        lease,
        *,
        profile_home,
        account_id,
        action,
        ttl,
        now_arg,
    ):
        self._store = store
        self.lease_name = lease.lease_name
        self.owner = lease.owner
        self.fencing_token = int(lease.fencing_token)
        self.expires_at = int(lease.expires_at)
        self.profile_home = str(profile_home)
        self.account_id = str(account_id)
        self.action = str(action)
        self.ttl = int(ttl)
        self._now_arg = now_arg

    @property
    def token(self) -> int:
        return self.fencing_token

    @property
    def fence(self) -> int:
        return self.fencing_token

    def renew(self, ttl=None, *, now=None):
        use_ttl = self.ttl if ttl is None else _clamp_ttl(ttl, self.profile_home)
        now_val = _eval_now(self._now_arg if now is None else now)
        try:
            renewed = self._store.renew_lease(
                self.lease_name,
                self.owner,
                self.fencing_token,
                use_ttl,
                now=now_val,
            )
        except Exception as exc:  # noqa: BLE001
            raise RateLimitError(
                "xbot rate-limit store unavailable",
                kind="store_unavailable",
            ) from exc
        if renewed is None:
            _record_lease_event(
                self.profile_home,
                "lease_lost",
                lease_name=self.lease_name,
                now=now_val,
            )
            raise RateLimitError(
                "writer lease lost",
                kind="writer_lease_lost",
                endpoint_key=self.action,
                account_id=self.account_id,
            )
        self.expires_at = int(renewed.expires_at)
        self.ttl = int(use_ttl)
        return self

    def release(self, *, now=None) -> bool:
        now_val = _eval_now(self._now_arg if now is None else now)
        try:
            released = bool(
                self._store.release_lease(
                    self.lease_name,
                    self.owner,
                    self.fencing_token,
                    now=now_val,
                )
            )
        except Exception:  # noqa: BLE001 - release is best effort
            return False
        if not released:
            _record_lease_event(
                self.profile_home,
                "lease_lost",
                lease_name=self.lease_name,
                now=now_val,
            )
        return released


class WriterLeaseContext:
    def __init__(self, profile_home, account_id, action, *, owner=None, ttl=None,
                 now=None):
        self.profile_home = profile_home
        self.account_id = str(account_id or "").strip()
        self.action = str(action or "").strip().lower()
        self.owner = owner
        self.ttl = ttl
        self.now = now
        self._handle = None

    def __enter__(self):
        if self.action not in ("post", "like"):
            raise RateLimitError(
                "writer lease action must be post or like",
                kind="unclassified_endpoint",
            )
        if not self.account_id:
            raise RateLimitError(
                "writer lease requires an account id",
                kind="writer_lease_lost",
            )
        profile = resolve_profile_home(self.profile_home)
        store = _open_store(profile, now=self.now)
        ttl = _clamp_ttl(self.ttl, profile)
        owner = str(self.owner or "").strip() or (
            f"xbot-{os.getpid()}-{uuid.uuid4().hex[:12]}"
        )
        name = _writer_lease_name(self.account_id, self.action)
        now_val = _eval_now(self.now)
        previous = None
        with contextlib.suppress(Exception):
            with store.read() as conn:
                previous = conn.execute(
                    "SELECT expires_at FROM leases"
                    " WHERE profile_id=? AND lease_name=?",
                    (store.profile_id, name),
                ).fetchone()
        try:
            lease = store.acquire_lease(name, owner, ttl, now=now_val)
        except RateLimitError:
            raise
        except Exception as exc:  # noqa: BLE001
            raise RateLimitError(
                "xbot rate-limit store unavailable",
                kind="store_unavailable",
            ) from exc
        if lease is None:
            _record_lease_event(
                profile,
                "lease_busy",
                lease_name=name,
                now=now_val,
            )
            raise RateLimitError(
                "writer lease busy",
                kind="writer_lease_busy",
                endpoint_key=self.action,
                account_id=self.account_id,
            )
        _record_lease_event(
            profile, "lease_acquire", lease_name=name, now=now_val
        )
        if previous is not None and int(previous["expires_at"] or 0) <= now_val:
            _record_lease_event(
                profile, "lease_failover", lease_name=name, now=now_val
            )
        handle = WriterLeaseHandle(
            store,
            lease,
            profile_home=profile,
            account_id=self.account_id,
            action=self.action,
            ttl=ttl,
            now_arg=self.now,
        )
        self._handle = handle
        return handle

    def __exit__(self, exc_type, exc, tb):
        handle = self._handle
        self._handle = None
        if handle is not None:
            handle.release()
        return False


def writer_lease(profile_home, account_id, action, *, owner=None, ttl=None,
                 now=None):
    """Non-blocking context manager for the single writer lease per action."""
    return WriterLeaseContext(
        profile_home, account_id, action, owner=owner, ttl=ttl, now=now
    )


# ── reserve / observe ───────────────────────────────────────────────────────
def _persist_reservation(conn, profile_id, reservation: Reservation) -> None:
    conn.execute(
        "INSERT INTO x_rate_reservations(profile_id, reservation_id, account_id,"
        " app_id, action, endpoint_key, status, fencing_token, created_at,"
        " expires_at, finished_at, observed_status)"
        " VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            profile_id,
            reservation.reservation_id,
            reservation.account_id,
            reservation.app_id,
            reservation.action,
            reservation.endpoint_key,
            reservation.status,
            int(reservation.fencing_token),
            int(reservation.created_at),
            int(reservation.expires_at),
            None,
            None,
        ),
    )


def reserve(
    profile_home,
    account_id,
    app_id,
    endpoint_key,
    *,
    owner=None,
    fencing_token=None,
    now=None,
):
    """Atomically reserve one X API call across every applicable bucket."""
    spec = _spec_for_key(endpoint_key)
    profile = resolve_profile_home(profile_home)
    account = str(account_id or "").strip()
    app = str(app_id or "").strip()
    now_val = _eval_now(now)
    store = _open_store(profile, now=now)
    margin = _safety_margin(profile)
    try:
        with _transaction(store) as conn:
            profile_id = store.profile_id
            _expire_reservations_tx(conn, profile_id, now_val)
            if spec.action in ("post", "like"):
                if not _require_lease_tx(
                    conn, profile_id, account, spec.action, owner, fencing_token, now_val
                ):
                    raise _Deny(
                        "writer_lease_lost",
                        "writer lease absent, expired, or stale",
                        spec.action,
                    )
            buckets = [
                _get_or_create_bucket_tx(
                    conn,
                    profile_id,
                    app,
                    spec,
                    bspec,
                    account,
                    margin,
                    now_val,
                )
                for bspec in spec.buckets
            ]
            for bucket in buckets:
                if str(bucket.get("pause_reason") or "") == "usage_capped":
                    raise _Deny(
                        "usage_capped",
                        "X API usage capped for endpoint",
                        bucket["scope"],
                        bucket["window_seconds"],
                    )
            for bucket in buckets:
                if int(bucket.get("blocked_until") or 0) > now_val:
                    raise _Deny(
                        "quota_paused",
                        "X API bucket paused until retry-after",
                        bucket["scope"],
                        bucket["window_seconds"],
                    )
            for bucket in buckets:
                if float(bucket.get("tokens") or 0.0) < 1.0:
                    raise _Deny(
                        "rate_limited",
                        "X API rate limit exhausted",
                        bucket["scope"],
                        bucket["window_seconds"],
                    )
            for bucket in buckets:
                bucket["tokens"] = max(0.0, float(bucket["tokens"]) - 1.0)
                bucket["updated_at"] = now_val
                bucket["last_endpoint"] = spec.endpoint_key
                _save_bucket_tx(conn, profile_id, bucket)
            reservation_id = "rr_" + uuid.uuid4().hex
            fence = (
                int(fencing_token)
                if spec.action in ("post", "like") and fencing_token is not None
                else 0
            )
            reservation = Reservation(
                reservation_id=reservation_id,
                profile_id=profile_id,
                account_id=account,
                app_id=app,
                action=spec.action,
                endpoint_key=spec.endpoint_key,
                fencing_token=fence,
                status="reserved",
                created_at=now_val,
                expires_at=now_val + RESERVATION_TTL_SECONDS,
            )
            _persist_reservation(conn, profile_id, reservation)
        return reservation
    except _Deny as deny:
        _expire_reservations_standalone(profile, now_val)
        if deny.kind == "writer_lease_lost" and spec.action in ("post", "like"):
            _record_lease_event(
                profile,
                "lease_lost",
                lease_name=_writer_lease_name(account, spec.action),
                now=now_val,
            )
        _safe_audit(
            profile,
            "reserve_denied",
            kind=deny.kind,
            endpoint_key=spec.endpoint_key,
            account_id=account,
            app_id=app,
            scope=deny.scope,
            window_seconds=deny.window_seconds,
            now=now_val,
        )
        raise RateLimitError(
            deny.message,
            kind=deny.kind,
            endpoint_key=spec.endpoint_key,
            account_id=account,
            app_id=app,
        ) from None


def _headers_dict(headers) -> dict[str, str]:
    out = {}
    if headers is None:
        return out
    items = None
    if hasattr(headers, "items"):
        try:
            items = list(headers.items())
        except Exception:  # noqa: BLE001
            items = None
    if items is None and hasattr(headers, "keys"):
        try:
            items = [(key, headers.get(key)) for key in headers.keys()]
        except Exception:  # noqa: BLE001
            items = None
    for key, value in items or []:
        if value is None:
            continue
        out[str(key).strip().lower()] = str(value).strip()
    return out


def _header_get(headers: dict, name: str) -> str:
    return str(headers.get(str(name).lower(), "") or "")


def _parse_body(body):
    if body is None:
        return {}
    if isinstance(body, dict):
        return body
    if isinstance(body, (bytes, bytearray)):
        try:
            body = bytes(body).decode("utf-8", errors="replace")
        except Exception:  # noqa: BLE001
            return {}
    if isinstance(body, str):
        try:
            parsed = json.loads(body or "{}")
            return parsed if isinstance(parsed, dict) else {}
        except (TypeError, ValueError):
            return {}
    return {}


def _as_number(value):
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip()
    if not text:
        return None
    try:
        return float(text)
    except (TypeError, ValueError):
        return None


def _parse_window_seconds(value):
    """Parse documented X window values: numeric seconds or '1s'/'15m'/'24h'."""
    if isinstance(value, bool) or value is None:
        return None
    number = _as_number(value)
    if number is not None:
        window_i = int(number)
        return window_i if window_i > 0 and float(window_i) == float(number) else None
    text = str(value).strip().lower()
    if not text:
        return None
    match = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([smhd])", text)
    if not match:
        return None
    unit = {"s": 1, "m": 60, "h": 3600, "d": 86400}[match.group(2)]
    seconds = float(match.group(1)) * unit
    window_i = int(seconds)
    if window_i <= 0 or float(window_i) != seconds:
        return None
    return window_i


def _exact_matched_buckets(buckets, body):
    if not isinstance(body, dict):
        return []
    scope = str(body.get("limit_scope") or "").strip().lower()
    window_i = _parse_window_seconds(body.get("limit_window"))
    if scope not in ("user", "app") or window_i is None:
        return []
    return [
        bucket
        for bucket in buckets
        if str(bucket.get("scope")) == scope
        and int(bucket.get("window_seconds") or 0) == window_i
    ]


def _is_usage_capped(status, body) -> bool:
    if int(status) == 402:
        return True
    if int(status) != 429:
        return False
    if not isinstance(body, dict):
        return False
    text = " ".join(
        str(body.get(key) or "")
        for key in ("type", "title", "detail", "name", "problem")
    ).lower()
    return any(
        marker in text
        for marker in (
            "usage-capped",
            "usage_capped",
            "usage capped",
            "credits-depleted",
            "credits depleted",
        )
    )


def _parse_retry_after_header(value, now):
    text = str(value or "").strip()
    if not text:
        return None
    number = _as_number(text)
    if number is not None:
        return max(0.0, number)
    try:
        parsed = email.utils.parsedate_to_datetime(text)
    except (TypeError, ValueError, OverflowError):
        return None
    if parsed is None:
        return None
    try:
        if parsed.tzinfo is None:
            stamp = parsed.replace(tzinfo=datetime.timezone.utc).timestamp()
        else:
            stamp = parsed.timestamp()
    except Exception:  # noqa: BLE001
        return None
    return max(0.0, float(stamp) - float(now))


def _retry_wait_seconds(headers, body, now):
    header_value = _header_get(headers, "retry-after")
    if header_value:
        parsed = _parse_retry_after_header(header_value, now)
        if parsed is not None:
            return parsed
    if isinstance(body, dict):
        value = _as_number(body.get("retry_after"))
        if value is not None:
            return max(0.0, value)
    return None


def _apply_body_limits(bucket, body, now, max_reset=None):
    if not isinstance(body, dict):
        return
    remaining = _as_number(body.get("remaining"))
    if remaining is not None:
        bucket["tokens"] = min(
            float(bucket.get("tokens") or 0.0),
            max(0.0, remaining),
            float(bucket.get("capacity") or 0.0),
        )
    reset = _as_number(body.get("reset"))
    if reset is not None:
        target = int(reset)
        if max_reset is not None:
            target = min(target, int(max_reset))
        bucket["reset_at"] = max(
            int(bucket.get("reset_at") or 0), target
        )


def _find_header_bucket(buckets, scope, window_hint):
    if window_hint is None:
        return None
    for bucket in buckets:
        if (
            str(bucket.get("scope")) == str(scope)
            and int(bucket.get("window_seconds") or 0) == int(window_hint)
        ):
            return bucket
    return None


_RATE_HEADER_BUCKETS = (
    ("x-rate-limit-remaining", "x-rate-limit-reset", "user", 900),
    ("x-app-limit-remaining", "x-app-limit-reset", "app", 900),
    ("x-user-limit-24hour-remaining", "x-user-limit-24hour-reset", "user", 86400),
    ("x-app-limit-24hour-remaining", "x-app-limit-24hour-reset", "app", 86400),
)


def _header_reset_waits(buckets, headers, now):
    """Map modeled bucket id -> seconds until its conservative reset header."""
    waits = {}
    for rem_name, reset_name, scope, window in _RATE_HEADER_BUCKETS:
        reset_value = _as_number(_header_get(headers, reset_name))
        if reset_value is None:
            continue
        bucket = _find_header_bucket(buckets, scope, window)
        if bucket is None:
            continue
        wait = max(0, int(reset_value) - int(now))
        waits[id(bucket)] = max(int(waits.get(id(bucket), 0)), wait)
    return waits


def _apply_conservative_headers(buckets, headers, now, max_reset=None):
    entries = _RATE_HEADER_BUCKETS
    for rem_name, reset_name, scope, window in entries:
        remaining = _header_get(headers, rem_name)
        reset = _header_get(headers, reset_name)
        if not remaining and not reset:
            continue
        bucket = _find_header_bucket(buckets, scope, window)
        if bucket is None:
            continue
        if remaining:
            value = _as_number(remaining)
            if value is not None:
                bucket["tokens"] = min(
                    float(bucket.get("tokens") or 0.0),
                    max(0.0, value),
                    float(bucket.get("capacity") or 0.0),
                )
        if reset:
            value = _as_number(reset)
            if value is not None:
                target = int(value)
                if max_reset is not None:
                    target = min(target, int(max_reset))
                bucket["reset_at"] = max(
                    int(bucket.get("reset_at") or 0), target
                )


def observe(
    profile_home,
    reservation_id,
    status,
    *,
    headers=None,
    body=None,
    owner=None,
    fencing_token=None,
    now=None,
):
    """Record an HTTP outcome/headers for one reservation in a new transaction."""
    rid = str(reservation_id or "")
    if not rid:
        raise RateLimitError(
            "reservation id is required",
            kind="writer_lease_lost",
        )
    profile = resolve_profile_home(profile_home)
    now_val = _eval_now(now)
    try:
        status_int = int(status if status is not None else 0)
    except (TypeError, ValueError):
        status_int = 0
    hdr = _headers_dict(headers)
    body_obj = _parse_body(body)
    xrid = _header_get(hdr, "x-request-id")
    store = _open_store(profile, now=now)
    margin = _safety_margin(profile)
    max_backoff = _max_backoff(profile)
    audit_max = _audit_max(profile)
    expired = None
    try:
        with _read(store) as conn:
            candidate = conn.execute(
                "SELECT action, account_id, app_id, endpoint_key, status,"
                " expires_at FROM x_rate_reservations"
                " WHERE profile_id=? AND reservation_id=?",
                (store.profile_id, rid),
            ).fetchone()
        if (
            candidate is not None
            and str(candidate["status"]) == "reserved"
            and int(candidate["expires_at"] or 0) <= now_val
        ):
            with _transaction(store) as conn:
                profile_id = store.profile_id
                cur = conn.execute(
                    "UPDATE x_rate_reservations SET status='expired',"
                    " finished_at=COALESCE(finished_at, ?)"
                    " WHERE profile_id=? AND reservation_id=? AND status='reserved'"
                    " AND expires_at<=?",
                    (now_val, profile_id, rid, now_val),
                )
                expired = cur.rowcount == 1
                if expired:
                    action0 = str(candidate["action"] or "")
                    account0 = str(candidate["account_id"] or "")
                    app0 = str(candidate["app_id"] or "")
                    endpoint0 = str(candidate["endpoint_key"] or "")
                    _expire_reservations_tx(conn, profile_id, now_val)
                    _record_audit_tx(
                        conn,
                        store,
                        profile_id,
                        action="reservation_expired",
                        kind=(
                            "writer_lease_lost"
                            if action0 in ("post", "like")
                            else "rate_limited"
                        ),
                        endpoint_key=endpoint0,
                        account_id=account0,
                        app_id=app0,
                        status=status_int,
                        now=now_val,
                        audit_max=audit_max,
                    )
            if expired:
                action0 = str(candidate["action"] or "")
                account0 = str(candidate["account_id"] or "")
                app0 = str(candidate["app_id"] or "")
                endpoint0 = str(candidate["endpoint_key"] or "")
                if action0 in ("post", "like"):
                    _record_lease_event(
                        profile,
                        "lease_lost",
                        lease_name=_writer_lease_name(account0, action0),
                        now=now_val,
                    )
                raise RateLimitError(
                    "reservation expired",
                    kind=(
                        "writer_lease_lost"
                        if action0 in ("post", "like")
                        else "rate_limited"
                    ),
                    endpoint_key=endpoint0,
                    account_id=account0,
                    app_id=app0,
                )
        with _transaction(store) as conn:
            profile_id = store.profile_id
            row = conn.execute(
                "SELECT * FROM x_rate_reservations WHERE profile_id=?"
                " AND reservation_id=?",
                (profile_id, rid),
            ).fetchone()
            if row is None:
                raise RateLimitError(
                    "reservation not found",
                    kind="writer_lease_lost",
                )
            if str(row["status"]) != "reserved":
                raise RateLimitError(
                    "reservation already finished",
                    kind="writer_lease_lost",
                )
            if int(row["expires_at"] or 0) <= now_val:
                raise RateLimitError(
                    "reservation expired",
                    kind=(
                        "writer_lease_lost"
                        if str(row["action"] or "") in ("post", "like")
                        else "rate_limited"
                    ),
                )
            action = str(row["action"] or "")
            account = str(row["account_id"] or "")
            app = str(row["app_id"] or "")
            endpoint = str(row["endpoint_key"] or "")
            if action in ("post", "like"):
                reservation_fence = int(row["fencing_token"] or 0)
                try:
                    supplied_fence = (
                        int(fencing_token) if fencing_token is not None else None
                    )
                except (TypeError, ValueError):
                    supplied_fence = None
                if (
                    owner is None
                    or supplied_fence is None
                    or supplied_fence != reservation_fence
                    or not _require_lease_tx(
                        conn,
                        profile_id,
                        account,
                        action,
                        owner,
                        supplied_fence,
                        now_val,
                    )
                ):
                    raise RateLimitError(
                        "writer lease lost",
                        kind="writer_lease_lost",
                        endpoint_key=endpoint,
                        account_id=account,
                        app_id=app,
                    )
            spec = _spec_for_key(endpoint)
            buckets = [
                _get_or_create_bucket_tx(
                    conn,
                    profile_id,
                    app,
                    spec,
                    bspec,
                    account,
                    margin,
                    now_val,
                )
                for bspec in spec.buckets
            ]
            kind = "ok"
            retry_after = None
            if _is_usage_capped(status_int, body_obj):
                kind = "usage_capped"
                if status_int == 429:
                    _apply_conservative_headers(
                        buckets, hdr, now_val, max_reset=now_val + max_backoff
                    )
                exact = (
                    _exact_matched_buckets(buckets, body_obj)
                    if status_int == 429
                    else []
                )
                targets = exact if exact else list(buckets)
                exact_ids = {id(bucket) for bucket in exact}
                for bucket in targets:
                    bucket["pause_reason"] = "usage_capped"
                    bucket["tokens"] = 0.0
                    if status_int == 429:
                        bucket["total_429"] = int(bucket["total_429"]) + 1
                        bucket["consecutive_429"] = (
                            int(bucket["consecutive_429"]) + 1
                        )
                    bucket["last_status"] = status_int
                    bucket["last_endpoint"] = endpoint
                    bucket["updated_at"] = now_val
                    if status_int == 429 and id(bucket) in exact_ids:
                        _apply_body_limits(
                            bucket,
                            body_obj,
                            now_val,
                            max_reset=now_val + max_backoff,
                        )
                _record_audit_tx(
                    conn,
                    store,
                    profile_id,
                    action="observe_usage_capped",
                    kind=kind,
                    endpoint_key=endpoint,
                    account_id=account,
                    app_id=app,
                    scope=str(targets[0].get("scope") or "") if targets else "",
                    window_seconds=int(targets[0].get("window_seconds") or 0)
                    if targets
                    else 0,
                    status=status_int,
                    now=now_val,
                    audit_max=audit_max,
                )
            elif status_int == 429:
                kind = "rate_limited"
                max_reset = now_val + max_backoff
                _apply_conservative_headers(
                    buckets, hdr, now_val, max_reset=max_reset
                )
                exact = _exact_matched_buckets(buckets, body_obj)
                targets = exact if exact else list(buckets)
                exact_ids = {id(bucket) for bucket in exact}
                raw_wait = _retry_wait_seconds(hdr, body_obj, now_val)
                header_waits = _header_reset_waits(buckets, hdr, now_val)
                if exact:
                    header_wait = max(
                        (header_waits.get(id(b), 0) for b in targets), default=0
                    )
                else:
                    header_wait = max(header_waits.values(), default=0)
                max_consecutive = (
                    max(int(b.get("consecutive_429") or 0) for b in targets) + 1
                    if targets
                    else 1
                )
                backoff = min(
                    max_backoff,
                    max(1, 1 << min(max_consecutive - 1, 20)),
                )
                wait_seconds = (
                    max(0.0, float(raw_wait)) if raw_wait is not None else 0.0
                )
                wait_seconds = max(
                    wait_seconds, float(header_wait), float(backoff)
                )
                wait_seconds = min(float(max_backoff), max(1.0, wait_seconds))
                wait_int = int(round(wait_seconds))
                wait_int = max(1, min(max_backoff, wait_int))
                blocked_at = now_val + wait_int
                retry_after = wait_int
                for bucket in targets:
                    bucket["blocked_until"] = max(
                        int(bucket.get("blocked_until") or 0), blocked_at
                    )
                    bucket["consecutive_429"] = (
                        int(bucket.get("consecutive_429") or 0) + 1
                    )
                    bucket["total_429"] = int(bucket.get("total_429") or 0) + 1
                    bucket["total_backoff_seconds"] = (
                        float(bucket.get("total_backoff_seconds") or 0.0)
                        + float(wait_int)
                    )
                    bucket["last_status"] = 429
                    bucket["last_endpoint"] = endpoint
                    bucket["updated_at"] = now_val
                    if id(bucket) in exact_ids:
                        _apply_body_limits(
                            bucket, body_obj, now_val, max_reset=max_reset
                        )
                _record_audit_tx(
                    conn,
                    store,
                    profile_id,
                    action="observe_rate_limited",
                    kind=kind,
                    endpoint_key=endpoint,
                    account_id=account,
                    app_id=app,
                    scope=str(targets[0].get("scope") or "") if targets else "",
                    window_seconds=int(targets[0].get("window_seconds") or 0)
                    if targets
                    else 0,
                    status=429,
                    now=now_val,
                    audit_max=audit_max,
                )
            else:
                kind = "ok" if 0 < status_int < 400 else "error"
                for bucket in buckets:
                    bucket["last_status"] = status_int
                    bucket["last_endpoint"] = endpoint
                    bucket["updated_at"] = now_val
                    if 0 < status_int < 400:
                        bucket["consecutive_429"] = 0
                if 0 < status_int < 500:
                    _apply_conservative_headers(buckets, hdr, now_val)
            for bucket in buckets:
                _save_bucket_tx(conn, profile_id, bucket)
            conn.execute(
                "UPDATE x_rate_reservations SET status='finished',"
                " finished_at=?, observed_status=?"
                " WHERE profile_id=? AND reservation_id=? AND status='reserved'",
                (now_val, status_int, profile_id, rid),
            )
            _expire_reservations_tx(conn, profile_id, now_val)
        return Outcome(
            kind=kind,
            status=status_int,
            reservation_id=rid,
            endpoint_key=endpoint,
            account_id=account,
            app_id=app,
            retry_after=retry_after,
            x_request_id=xrid,
            observed_status=status_int,
        )
    except RateLimitError as exc:
        if (
            getattr(exc, "kind", "") == "writer_lease_lost"
            and expired is None
            and "action" in locals()
            and action in ("post", "like")
        ):
            _record_lease_event(
                profile,
                "lease_lost",
                lease_name=_writer_lease_name(account, action),
                now=now_val,
            )
        raise
    except Exception as exc:  # noqa: BLE001
        raise RateLimitError(
            "xbot rate-limit store unavailable",
            kind="store_unavailable",
        ) from exc


# ── peek / hydration ────────────────────────────────────────────────────────
def peek(
    profile_home,
    account_id,
    app_id,
    endpoint_key,
    *,
    now=None,
):
    """Non-consuming budget check for admission/hydration decisions."""
    spec = _spec_for_key(endpoint_key)
    profile = resolve_profile_home(profile_home)
    account = str(account_id or "").strip()
    app = str(app_id or "").strip()
    now_val = _eval_now(now)
    store = _open_store(profile, now=now)
    margin = _safety_margin(profile)
    try:
        with _read(store) as conn:
            profile_id = store.profile_id
            buckets = [
                _effective_bucket_from_row(
                    conn,
                    profile_id,
                    app,
                    spec,
                    bspec,
                    account,
                    margin,
                    now_val,
                )
                for bspec in spec.buckets
            ]
    except RateLimitError:
        raise
    except Exception as exc:  # noqa: BLE001
        raise RateLimitError(
            "xbot rate-limit store unavailable",
            kind="store_unavailable",
        ) from exc
    reason = ""
    kind = ""
    for bucket in buckets:
        if str(bucket.get("pause_reason") or "") == "usage_capped":
            reason, kind = "usage capped", "usage_capped"
            break
    if not kind:
        for bucket in buckets:
            if int(bucket.get("blocked_until") or 0) > now_val:
                reason, kind = "quota paused until retry-after", "quota_paused"
                break
    if not kind:
        for bucket in buckets:
            if float(bucket.get("tokens") or 0.0) < 1.0:
                reason, kind = "rate limit exhausted", "rate_limited"
                break
    allowed = not kind
    return PeekResult(
        allowed=allowed,
        ok=allowed,
        reason=reason,
        kind=kind,
        endpoint_key=spec.endpoint_key,
        account_id=account,
        app_id=app,
        buckets=tuple(
            {
                "scope": str(b.get("scope") or ""),
                "window_seconds": int(b.get("window_seconds") or 0),
                "capacity": float(b.get("capacity") or 0.0),
                "tokens": float(b.get("tokens") or 0.0),
                "remaining": float(b.get("tokens") or 0.0),
                "reset_at": int(b.get("reset_at") or 0),
                "blocked_until": int(b.get("blocked_until") or 0),
                "pause_reason": str(b.get("pause_reason") or ""),
            }
            for b in buckets
        ),
    )


def hydration_cost(parent_depth, has_quoted=False, extra_root=False) -> int:
    """Number of additional tweet_read calls beyond included references."""
    try:
        depth = max(0, int(parent_depth or 0))
    except (TypeError, ValueError):
        depth = 0
    return depth + (1 if has_quoted else 0) + (1 if extra_root else 0)


# ── observability ───────────────────────────────────────────────────────────
_QUEUE_DEPTH_PROVIDERS = {}


def register_queue_depth_provider(name, provider) -> None:
    """Register a queue-depth provider surfaced by metrics_snapshot."""
    if not str(name or "").strip() or not callable(provider):
        raise ValueError("provider name and callable are required")
    _QUEUE_DEPTH_PROVIDERS[str(name).strip()] = provider


def register_depth_provider(name, provider) -> None:
    register_queue_depth_provider(name, provider)


def unregister_queue_depth_provider(name) -> None:
    _QUEUE_DEPTH_PROVIDERS.pop(str(name or "").strip(), None)


def _provider_entry(name, provider, profile_home, store, now_val):
    try:
        try:
            result = provider(
                profile_home=profile_home, store=store, now=now_val
            )
        except TypeError:
            result = provider()
    except Exception:  # noqa: BLE001
        return {"name": name, "available": False, "depth": None}
    if isinstance(result, dict):
        out = {"name": name, "available": True}
        for key in ("depth", "queue_depth", "pending", "leased", "available"):
            if key in result:
                out[key] = result[key]
        out["available"] = bool(result.get("available", True))
        return out
    if isinstance(result, (int, float)) and not isinstance(result, bool):
        return {"name": name, "available": True, "depth": int(result)}
    return {"name": name, "available": result is not None, "depth": None}


def metrics_snapshot(profile_home, *, now=None) -> dict:
    """Redacted read-only snapshot of buckets, counters, queues, providers, leases."""
    profile = resolve_profile_home(profile_home)
    now_val = _eval_now(now)
    store = _open_store(profile, now=now)
    try:
        with _read(store) as conn:
            profile_id = store.profile_id
            bucket_rows = [
                dict(row)
                for row in conn.execute(
                    "SELECT * FROM x_rate_buckets WHERE profile_id=?"
                    " ORDER BY bucket_key, window_seconds",
                    (profile_id,),
                ).fetchall()
            ]
            reservation_rows = conn.execute(
                "SELECT status, action, COUNT(*) AS n FROM x_rate_reservations"
                " WHERE profile_id=? GROUP BY status, action",
                (profile_id,),
            ).fetchall()
            reservation_total = conn.execute(
                "SELECT COUNT(*) AS n FROM x_rate_reservations WHERE profile_id=?",
                (profile_id,),
            ).fetchone()
            lease_rows = [
                dict(row)
                for row in conn.execute(
                    "SELECT lease_name, owner, fencing_token, expires_at, updated_at"
                    " FROM leases WHERE profile_id=? ORDER BY lease_name",
                    (profile_id,),
                ).fetchall()
            ]
            audit_counts = {
                str(row["action"]): int(row["n"])
                for row in conn.execute(
                    "SELECT action, COUNT(*) AS n FROM x_rate_audit"
                    " WHERE profile_id=? GROUP BY action",
                    (profile_id,),
                ).fetchall()
            }
            audit_total = conn.execute(
                "SELECT COUNT(*) AS n FROM x_rate_audit WHERE profile_id=?",
                (profile_id,),
            ).fetchone()
            lease_stats = {}
            for stat_name in (
                "lease_acquire",
                "lease_busy",
                "lease_failover",
                "lease_lost",
            ):
                row = conn.execute(
                    "SELECT value FROM state_kv WHERE profile_id=? AND key=?",
                    (profile_id, f"x_rate:stat:{stat_name}"),
                ).fetchone()
                try:
                    lease_stats[stat_name] = (
                        int(row["value"]) if row is not None else 0
                    )
                except (TypeError, ValueError):
                    lease_stats[stat_name] = 0
            denied_by_kind = {
                str(row["kind"] or "unknown"): int(row["n"] or 0)
                for row in conn.execute(
                    "SELECT kind, COUNT(*) AS n FROM x_rate_audit"
                    " WHERE profile_id=? AND action='reserve_denied'"
                    " GROUP BY kind",
                    (profile_id,),
                ).fetchall()
            }
    except RateLimitError:
        raise
    except Exception as exc:  # noqa: BLE001
        raise RateLimitError(
            "xbot rate-limit store unavailable",
            kind="store_unavailable",
        ) from exc

    buckets = []
    for row in bucket_rows:
        blocked_until = int(row.get("blocked_until") or 0)
        capacity = float(row.get("capacity") or 0.0)
        tokens = float(row.get("tokens") or 0.0)
        buckets.append(
            {
                "app_id": str(row.get("app_id") or ""),
                "scope": str(row.get("scope") or ""),
                "subject_id": str(row.get("subject_id") or ""),
                "bucket_key": str(row.get("bucket_key") or ""),
                "endpoint_key": str(row.get("last_endpoint") or ""),
                "window_seconds": int(row.get("window_seconds") or 0),
                "capacity": capacity,
                "tokens": tokens,
                "remaining": tokens,
                "reset_at": int(row.get("reset_at") or 0),
                "blocked_until": blocked_until,
                "blocked": blocked_until > now_val,
                "pause_reason": str(row.get("pause_reason") or ""),
                "consecutive_429": int(row.get("consecutive_429") or 0),
                "total_429": int(row.get("total_429") or 0),
                "total_backoff_seconds": float(
                    row.get("total_backoff_seconds") or 0.0
                ),
                "last_status": int(row.get("last_status") or 0),
                "updated_at": int(row.get("updated_at") or 0),
            }
        )

    reservations_by_status = {}
    reservations_by_action = {}
    for row in reservation_rows:
        status = str(row["status"] or "")
        action = str(row["action"] or "")
        count = int(row["n"] or 0)
        reservations_by_status[status] = reservations_by_status.get(status, 0) + count
        reservations_by_action[action] = reservations_by_action.get(action, 0) + count

    leases = []
    for row in lease_rows:
        expires_at = int(row.get("expires_at") or 0)
        item = {
            "lease_name": str(row.get("lease_name") or ""),
            "owner": str(row.get("owner") or ""),
            "holder": str(row.get("owner") or ""),
            "fencing_token": int(row.get("fencing_token") or 0),
            "fence": int(row.get("fencing_token") or 0),
            "expires_at": expires_at,
            "expiry": expires_at,
            "updated_at": int(row.get("updated_at") or 0),
            "active": expires_at > now_val,
        }
        leases.append(item)

    queue_metrics = {"available": False, "depth": None}
    try:
        import xbot_ingress  # lazy to avoid import cycles

        queue = xbot_ingress.IngressQueue(
            profile_home=profile, store=store, now=now_val
        )
        raw_queue = queue.metrics()
        if isinstance(raw_queue, dict):
            pending = int(raw_queue.get("pending", 0) or 0)
            leased = int(raw_queue.get("leased", 0) or 0)
            queue_metrics = dict(raw_queue)
            queue_metrics["available"] = True
            queue_metrics["depth"] = pending + leased
            queue_metrics["queue_depth"] = pending + leased
    except Exception:  # noqa: BLE001 - queue metrics are best effort
        queue_metrics = {"available": False, "depth": None, "queue_depth": None}

    providers = {
        "ingress": {
            "name": "ingress",
            "available": bool(queue_metrics.get("available")),
            "depth": queue_metrics.get("depth"),
        },
        "outbound": {
            "name": "outbound",
            "available": False,
            "registered": False,
            "depth": None,
        },
    }
    for name, provider in list(_QUEUE_DEPTH_PROVIDERS.items()):
        entry = _provider_entry(name, provider, profile, store, now_val)
        entry["registered"] = True
        providers[name] = entry
        if name == "outbound":
            providers["outbound"] = entry

    total_429 = sum(b["total_429"] for b in buckets)
    total_backoff = sum(b["total_backoff_seconds"] for b in buckets)
    writer_leases = [
        lease
        for lease in leases
        if lease["lease_name"].startswith(_STREAM_LEASE_PREFIX)
    ]
    lease_observability = {
        "holder": {
            lease["lease_name"]: lease["holder"] for lease in writer_leases
        },
        "expiry": {
            lease["lease_name"]: lease["expiry"] for lease in writer_leases
        },
        "fence": {
            lease["lease_name"]: lease["fence"] for lease in writer_leases
        },
        "acquire": lease_stats["lease_acquire"],
        "busy": lease_stats["lease_busy"],
        "failover": lease_stats["lease_failover"],
        "lost": lease_stats["lease_lost"],
        "failover_count": lease_stats["lease_failover"],
        "lost_count": lease_stats["lease_lost"],
    }
    return {
        "ts": now_val,
        "profile_key": store.profile_key,
        "buckets": buckets,
        "reservations": {
            "total": int(
                reservation_total["n"] if reservation_total is not None else 0
            ),
            "by_status": reservations_by_status,
            "by_action": reservations_by_action,
        },
        "counters": {
            "denied": int(audit_counts.get("reserve_denied", 0)),
            "denied_by_kind": denied_by_kind,
            "rate_limited": int(audit_counts.get("observe_rate_limited", 0)),
            "usage_capped": int(audit_counts.get("observe_usage_capped", 0)),
            "total_429": int(total_429),
            "total_backoff_seconds": float(total_backoff),
            "lease_acquire": lease_stats["lease_acquire"],
            "lease_busy": lease_stats["lease_busy"],
            "lease_failover": lease_stats["lease_failover"],
            "lease_lost": lease_stats["lease_lost"],
            "audit_rows": int(
                audit_total["n"] if audit_total is not None else 0
            ),
        },
        "leases": leases,
        "writer_leases": writer_leases,
        "lease_observability": lease_observability,
        "queue": queue_metrics,
        "providers": providers,
        "provider_availability": {
            name: bool(entry.get("available"))
            for name, entry in providers.items()
        },
    }


__all__ = [
    "BucketSpec",
    "ENDPOINTS",
    "ENDPOINT_MATRIX",
    "EndpointSpec",
    "ERROR_KINDS",
    "Outcome",
    "PeekResult",
    "RateLimitError",
    "Reservation",
    "WriterLeaseHandle",
    "app_id_from_env",
    "auto_writer_lease_ttl",
    "adopt_bootstrap_account",
    "bind_profile",
    "bootstrap_lease_decision",
    "cached_account_id",
    "classify",
    "current_profile_home",
    "has_active_writer_lease",
    "hydration_cost",
    "is_exempt",
    "metrics_snapshot",
    "observe",
    "peek",
    "pre_send_deferrable",
    "profile_scope",
    "read_only_transient_error",
    "read_only_transient_reason",
    "register_depth_provider",
    "register_queue_depth_provider",
    "remember_account_id",
    "reserve",
    "resolve_account_id",
    "resolve_profile_home",
    "scoped_profile_attr",
    "scoped_profile_kwarg",
    "transient_error_decision",
    "unresolved_endpoint_decision",
    "unregister_queue_depth_provider",
    "writer_lease",
]
