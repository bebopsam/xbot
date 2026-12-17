"""xbot_quoted: shared quoted-post resolution, failure taxonomy, and notes.

One bounded, stdlib-only resolver used by the worker, event handler, adapter,
operator direct-reply context, and reaction context paths. Quoted context is
untrusted data and best-effort for drafting; authorization gates keep their own
fail-closed behavior and only ever use an actually resolved quoted payload.

Failure statuses:
  ok, missing, deleted_or_protected, rate_limited, fetch_error, timeout

When there is no quoted reference, presentation fields use
``quoted_status=None`` and ``quoted_reason=""``. Reasons are bounded canonical
codes (never raw URLs, tokens, exception text, or response bodies).

Retry policy: HTTP 5xx, network errors, and timeouts get one bounded retry
(at most 2 attempts total) with a short injectable backoff. HTTP 401/403/404,
429 (Retry-After budget defaults to 0), 400/422, malformed/missing payloads,
id mismatches, unresolved authors, missing credentials, and authorization/gate
failures are terminal and never retried. Separately, the OAuth 2.0 transport's
existing one-time token refresh may reissue a request once on HTTP 401 before
the classifier sees it; a 401 that remains after auth failure is classified
terminal and is not retried by this resolver.
"""
from __future__ import annotations

import contextlib
import contextvars
import dataclasses
import re
import socket
import time
from urllib.error import URLError

import xbot_approval

STATUS_OK = "ok"
STATUS_MISSING = "missing"
STATUS_DELETED_OR_PROTECTED = "deleted_or_protected"
STATUS_RATE_LIMITED = "rate_limited"
STATUS_FETCH_ERROR = "fetch_error"
STATUS_TIMEOUT = "timeout"

MAX_REASON_CHARS = 120
MAX_ATTEMPTS = 2
DEFAULT_BACKOFF_SECONDS = 0.5
# We do not sleep for an operator/remote supplied Retry-After value; 429 is
# terminal by default (Retry-After budget 0).

_HTTP_STATUS_RE = re.compile(r"\bHTTP\s+(\d{3})\b")

_CYCLE_CACHE: contextvars.ContextVar = contextvars.ContextVar(
    "xbot_quoted_cycle_cache", default=None
)


@dataclasses.dataclass
class QuotedResolution:
    quoted_id: str = ""
    status: str | None = None
    reason: str = ""
    tweet: dict | None = None
    author: str = ""
    media_map: dict = dataclasses.field(default_factory=dict)
    attempts: int = 0
    fetched: bool = False
    cached: bool = False

    @property
    def ok(self) -> bool:
        return self.status == STATUS_OK and isinstance(self.tweet, dict)

    def presentation_fields(self) -> dict:
        return {
            "quoted_status": self.status,
            "quoted_reason": self.reason,
        }

    def diagnostic(self) -> dict:
        return bounded_diagnostic(self)


def _canonical_reason(reason) -> str:
    text = xbot_approval.safe_error(reason, MAX_REASON_CHARS)
    return text[:MAX_REASON_CHARS]


def extract_http_status(exc) -> int | None:
    """Extract an HTTP status from an exception attr/code or HTTP NNN message."""
    status = getattr(exc, "status", None)
    if not isinstance(status, int):
        code = getattr(exc, "code", None)
        status = code if isinstance(code, int) else None
    if status is None:
        match = _HTTP_STATUS_RE.search(str(exc or ""))
        if match:
            status = int(match.group(1))
    return status


def is_timeout_reason(reason) -> bool:
    """True for raw timeout objects or timeout-like URLError reasons."""
    if isinstance(reason, (TimeoutError, socket.timeout)):
        return True
    return "timed out" in str(reason or "").lower()


def is_timeout_error(exc) -> bool:
    """Classify a timeout exception or URLError with a timeout cause/message."""
    if isinstance(exc, (TimeoutError, socket.timeout)):
        return True
    if isinstance(exc, URLError) and is_timeout_reason(getattr(exc, "reason", None)):
        return True
    text = str(exc or "").lower()
    return "timed out" in text or "timeout" in text


def _is_network_error(exc) -> bool:
    if isinstance(exc, URLError):
        return True
    if isinstance(exc, (ConnectionError, OSError)):
        return True
    text = str(exc or "").lower()
    return "network error" in text


def _is_missing_credentials(exc) -> bool:
    text = str(exc or "").lower()
    return (
        "missing credentials" in text
        or "no oauth 2.0 user token" in text
        or "cannot refresh: need xbot_client_id" in text
    )


def classify_exception(exc) -> tuple[str, str, bool]:
    """Map one lookup exception to (status, canonical_reason, retryable)."""
    status_code = extract_http_status(exc)
    if status_code is not None:
        if status_code in (401, 403, 404):
            return STATUS_DELETED_OR_PROTECTED, f"http_{status_code}", False
        if status_code == 429:
            return STATUS_RATE_LIMITED, "http_429", False
        if status_code in (400, 422):
            return STATUS_FETCH_ERROR, f"http_{status_code}", False
        if status_code == 408:
            return STATUS_TIMEOUT, "http_408", True
        if 500 <= status_code <= 599:
            return STATUS_FETCH_ERROR, f"http_{status_code}", True
        return STATUS_FETCH_ERROR, f"http_{status_code}", False
    if _is_missing_credentials(exc):
        return STATUS_FETCH_ERROR, "missing_credentials", False
    if is_timeout_error(exc):
        return STATUS_TIMEOUT, "timeout", True
    if _is_network_error(exc):
        return STATUS_FETCH_ERROR, "network_error", True
    if isinstance(exc, ValueError):
        return STATUS_MISSING, "malformed_payload", False
    return STATUS_FETCH_ERROR, "unknown_error", False


def _bounded_quoted_id(value) -> str:
    text = xbot_approval.safe_error("" if value is None else str(value), 256)
    text = re.sub(
        r"(?i)\b(bearer|basic|digest)\s+\S+",
        lambda match: f"{match.group(1)} [redacted]",
        text,
    )
    text = re.sub(r"https?://\S+", "[redacted-url]", text)
    return text[:64]


def bounded_diagnostic(resolution) -> dict:
    if isinstance(resolution, QuotedResolution):
        quoted_id = _bounded_quoted_id(resolution.quoted_id)
        status = resolution.status
        reason = _canonical_reason(resolution.reason)
        attempts = max(0, int(resolution.attempts or 0))
        fetched = bool(resolution.fetched)
        cached = bool(resolution.cached)
    elif isinstance(resolution, dict):
        quoted_id = _bounded_quoted_id(resolution.get("quoted_id"))
        status = resolution.get("status")
        reason = _canonical_reason(resolution.get("reason") or "")
        attempts = max(0, int(resolution.get("attempts") or 0))
        fetched = bool(resolution.get("fetched"))
        cached = bool(resolution.get("cached"))
    else:
        return {}
    return {
        "quoted_id": quoted_id,
        "status": status,
        "reason": reason,
        "attempts": attempts,
        "fetched": fetched,
        "cached": cached,
    }


def diagnostic_line(resolution) -> str:
    record = bounded_diagnostic(resolution)
    if not record:
        return ""
    return xbot_approval.safe_error(
        "quoted_id={quoted_id} status={status} reason={reason} "
        "attempts={attempts} fetched={fetched} cached={cached}".format(**record),
        MAX_REASON_CHARS + 80,
    )


def model_note(quoted_status=None, quoted_reason="") -> str:
    """Neutral model instruction for an unavailable quoted post."""
    if quoted_status in (None, "", STATUS_OK):
        return ""
    reason = _canonical_reason(quoted_reason)
    detail = f" ({quoted_status}: {reason})" if reason else f" ({quoted_status})"
    return (
        f"A quoted post was referenced but could not be resolved{detail}. "
        "Answer honestly from the supplied context; never invent or guess the quoted "
        "content, and never promise to check, look up, resolve, download, or inspect it later."
    )


def _merge_media_maps(base_media, quote_media) -> dict:
    merged = dict(base_media) if isinstance(base_media, dict) else {}
    if isinstance(quote_media, dict):
        merged.update(quote_media)
    return merged


def _cache_get(cache: dict | None, quoted_id: str, base_media=None) -> QuotedResolution | None:
    if not cache:
        return None
    stored = cache.get(str(quoted_id))
    if not isinstance(stored, QuotedResolution):
        return None
    return dataclasses.replace(
        stored,
        tweet=dict(stored.tweet) if isinstance(stored.tweet, dict) else stored.tweet,
        media_map=_merge_media_maps(base_media, stored.media_map),
        attempts=0,
        fetched=False,
        cached=True,
    )


def _cache_put(cache: dict | None, quoted_id: str, resolution: QuotedResolution) -> None:
    if cache is None:
        return
    cache[str(quoted_id)] = dataclasses.replace(
        resolution,
        tweet=dict(resolution.tweet) if isinstance(resolution.tweet, dict) else resolution.tweet,
        media_map=dict(resolution.media_map or {}),
        cached=True,
    )


@contextlib.contextmanager
def cycle_scope():
    """Share one in-memory quoted lookup cache for the current cycle/context.

    One scope spans a whole poll cycle/event/approved dispatch so all mentions in
    that cycle share hits and failures. Nested scopes intentionally share the
    enclosing cache; separate top-level cycles/contexts (including tasks/threads
    that enter their own scope) get isolated caches because the mutable dict is
    stored in a ContextVar. Current callers run one cycle synchronously inside a
    scope and do not spawn concurrent tasks inside it. Nothing is persisted.
    """
    current = _CYCLE_CACHE.get()
    if current is not None:
        yield current
        return
    fresh: dict = {}
    token = _CYCLE_CACHE.set(fresh)
    try:
        yield fresh
    finally:
        _CYCLE_CACHE.reset(token)


def _default_fetch(tweet_id):
    import xbot_worker

    return xbot_worker._fetch_tweet(tweet_id)


def _as_media_map(value) -> dict:
    return dict(value) if isinstance(value, dict) else {}


def _lookup_author(users, author_id) -> str:
    if not isinstance(users, dict):
        return ""
    user = users.get(str(author_id or ""))
    if not isinstance(user, dict):
        return ""
    return str(user.get("username") or "").strip().lower().lstrip("@")


def _validate_tweet(tweet, quoted_id):
    if tweet is None:
        return STATUS_MISSING, "missing_data"
    if tweet == {}:
        return STATUS_MISSING, "missing_data"
    if not isinstance(tweet, dict):
        return STATUS_MISSING, "malformed_payload"
    tweet_id = str(tweet.get("id") or "")
    if not tweet_id:
        return STATUS_MISSING, "missing_data"
    if tweet_id != str(quoted_id):
        return STATUS_MISSING, "id_mismatch"
    if "text" in tweet and tweet.get("text") is not None and not isinstance(tweet.get("text"), str):
        return STATUS_MISSING, "malformed_payload"
    note_tweet = tweet.get("note_tweet")
    if note_tweet is not None:
        if not isinstance(note_tweet, dict):
            return STATUS_MISSING, "malformed_payload"
        note_text = note_tweet.get("text")
        if note_text is not None and not isinstance(note_text, str):
            return STATUS_MISSING, "malformed_payload"
        note_entities = note_tweet.get("entities")
        if note_entities is not None and not isinstance(note_entities, dict):
            return STATUS_MISSING, "malformed_payload"
    attachments = tweet.get("attachments")
    if attachments is not None:
        if not isinstance(attachments, dict):
            return STATUS_MISSING, "malformed_payload"
        media_keys = attachments.get("media_keys")
        if media_keys is not None and not isinstance(media_keys, (list, tuple)):
            return STATUS_MISSING, "malformed_payload"
    return "", ""


def _failure(quoted_id, status, reason, *, attempts=0, fetched=False):
    return QuotedResolution(
        quoted_id=str(quoted_id or ""),
        status=status,
        reason=_canonical_reason(reason),
        tweet=None,
        author="",
        media_map={},
        attempts=attempts,
        fetched=fetched,
        cached=False,
    )


def _with_base_media(resolution: QuotedResolution, base_media: dict) -> QuotedResolution:
    return dataclasses.replace(
        resolution,
        media_map=_merge_media_maps(base_media, resolution.media_map),
    )


def resolve_quoted(
    quoted_id,
    *,
    included_tweets=None,
    users=None,
    media_map=None,
    fetch=None,
    sleep=None,
    backoff=DEFAULT_BACKOFF_SECONDS,
):
    """Resolve one quoted post without raising for lookup/classification failures."""
    quoted_id = str(quoted_id or "").strip()
    base_media = _as_media_map(media_map)
    if not quoted_id:
        return QuotedResolution(
            quoted_id="",
            status=None,
            reason="",
            media_map=base_media,
        )
    cache = _CYCLE_CACHE.get()
    included = included_tweets if isinstance(included_tweets, dict) else {}
    has_included = quoted_id in included
    cached = _cache_get(cache, quoted_id, base_media)
    if cached is not None:
        # Cached successes are authoritative, while cached failures must not
        # mask a caller-supplied included copy for the same id in this scope.
        if cached.ok or not has_included:
            return cached

    if has_included:
        tweet = included.get(quoted_id)
        status, reason = _validate_tweet(tweet, quoted_id)
        if status:
            resolution = _failure(quoted_id, status, reason)
            _cache_put(cache, quoted_id, resolution)
            return _with_base_media(resolution, base_media)
        author = _lookup_author(users, tweet.get("author_id"))
        if author:
            resolution = QuotedResolution(
                quoted_id=quoted_id,
                status=STATUS_OK,
                reason="",
                tweet=dict(tweet),
                author=author,
                media_map={},
                attempts=0,
                fetched=False,
                cached=False,
            )
            _cache_put(cache, quoted_id, resolution)
            return _with_base_media(resolution, base_media)
        # Included tweet lacks a resolved author: one initial fetch (normal
        # bounded retry policy applies) preserves prior hydration behavior.

    fetch_fn = fetch if fetch is not None else _default_fetch
    sleep_fn = sleep if sleep is not None else time.sleep
    attempts = 0
    while True:
        attempts += 1
        try:
            result = fetch_fn(quoted_id)
        except Exception as exc:  # noqa: BLE001 - classification never raises
            status, reason, retryable = classify_exception(exc)
            if retryable and attempts < MAX_ATTEMPTS:
                try:
                    sleep_fn(backoff)
                except Exception:  # noqa: BLE001 - backoff must not break resolution
                    pass
                continue
            if retryable and attempts >= MAX_ATTEMPTS:
                reason = f"{reason}_after_retry"
            resolution = _failure(
                quoted_id,
                status,
                reason,
                attempts=attempts,
                fetched=True,
            )
            _cache_put(cache, quoted_id, resolution)
            return _with_base_media(resolution, base_media)

        if isinstance(result, tuple) and len(result) >= 3:
            tweet, author, fetched_media = result[0], result[1], result[2]
        elif isinstance(result, tuple) and len(result) == 2:
            # Malformed tuple: treat as payload failure, never retried.
            resolution = _failure(
                quoted_id,
                STATUS_MISSING,
                "malformed_payload",
                attempts=attempts,
                fetched=True,
            )
            _cache_put(cache, quoted_id, resolution)
            return _with_base_media(resolution, base_media)
        else:
            resolution = _failure(
                quoted_id,
                STATUS_MISSING,
                "malformed_payload",
                attempts=attempts,
                fetched=True,
            )
            _cache_put(cache, quoted_id, resolution)
            return _with_base_media(resolution, base_media)

        status, reason = _validate_tweet(tweet, quoted_id)
        if status:
            resolution = _failure(
                quoted_id,
                status,
                reason,
                attempts=attempts,
                fetched=True,
            )
            _cache_put(cache, quoted_id, resolution)
            return _with_base_media(resolution, base_media)
        author_l = str(author or "").strip().lower().lstrip("@")
        if not author_l:
            resolution = _failure(
                quoted_id,
                STATUS_MISSING,
                "author_unresolved",
                attempts=attempts,
                fetched=True,
            )
            _cache_put(cache, quoted_id, resolution)
            return _with_base_media(resolution, base_media)
        quote_media = dict(fetched_media) if isinstance(fetched_media, dict) else {}
        resolution = QuotedResolution(
            quoted_id=quoted_id,
            status=STATUS_OK,
            reason="",
            tweet=dict(tweet),
            author=author_l,
            media_map=quote_media,
            attempts=attempts,
            fetched=True,
            cached=False,
        )
        _cache_put(cache, quoted_id, resolution)
        return _with_base_media(resolution, base_media)
