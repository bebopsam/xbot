"""xbot_webhook: stateless X Activity API webhook ingress (CRC + deliveries).

The receiver is HTTP transport only: it validates request framing, verifies X's
HMAC-SHA256 signature over the raw bytes (or ``crc_token=<token>&nonce=<nonce>``
for CRC), parses a bounded strict JSON envelope, and durably enqueues actionable
events through ``xbot_ingress.enqueue_activity_event`` into the profile-scoped
``xbot.sqlite3`` ledger *before* returning HTTP 200. It performs no X API calls,
LLM/model/media work, approval handling, background processing, ``state.json``
writes, or separate database writes.

X requires a public HTTPS webhook URL without an explicit port, answering within
10 seconds. Bind this receiver to loopback and put it behind an explicitly
approved TLS reverse proxy/tunnel that preserves the raw body and signature
headers and routes only ``/webhook``. Never expose the Activity stream through a
load balancer.

Run: python3 xbot_webhook.py [--host 127.0.0.1] [--port 8443]
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import math
import os
import re
import secrets
import socket
import sqlite3
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import xbot_events
import xbot_ingress
import xbot_settings
import xbot_store

MAX_BODY_BYTES = 1_048_576
SOCKET_TIMEOUT_SECONDS = 3.0
REQUEST_DEADLINE_SECONDS = 5.0
OVERALL_DEADLINE_SECONDS = 5.0
QUEUE_TIMEOUT_MS = 2000
MAX_REQUEST_LINE_BYTES = 8_192
MAX_HEADER_BYTES = 16_384
MAX_HEADER_COUNT = 64
MAX_CONCURRENT_REQUESTS = 32
MAX_NONCE_CHARS = 256
MAX_EVENT_TYPE_CHARS = 128
MAX_EVENT_UUID_CHARS = 128
MAX_INCLUDES_ENTRIES = 256
MAX_JSON_DEPTH = 32
MAX_JSON_NODES = 20_000
MAX_JSON_STRING_CHARS = 131_072
MAX_JSON_KEY_CHARS = 128
MAX_JSON_CONTAINER_ITEMS = 512

OAUTH2_HEADER = "X-Twitter-Webhooks-Signature-OAuth2"
LEGACY_HEADER = "X-Twitter-Webhooks-Signature"
WEBHOOK_PATH = "/webhook"

CRC_TOKEN_RE = re.compile(r"[A-Za-z0-9_-]{48}")
_EVENT_TYPE_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
_NONCE_RE = re.compile(r"[\x21-\x7e]{1,256}")
_TWEET_ID_RE = re.compile(r"(?:0|[1-9][0-9]{0,19})")
_USER_ID_RE = re.compile(r"(?:0|[1-9][0-9]{0,18})")
_UINT64_MAX = 2**64 - 1
_HEADER_NAME_RE = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+")

_LOGGER = logging.getLogger(__name__)

_ACTIVE_LOCK = threading.Lock()
_ACTIVE_REQUESTS = 0
_BUSY_REJECT_SLOTS = threading.BoundedSemaphore(16)
_THREAD_STATE = threading.local()
_UNAUTH_REJECT_LOCK = threading.Lock()
_UNAUTH_REJECT_COUNTS: dict[str, int] = {}
_MAX_UNAUTH_REASON_KEYS = 64


class WebhookConfigError(RuntimeError):
    """The receiver cannot start safely because no signing secret is configured."""


def _try_acquire_request() -> bool:
    global _ACTIVE_REQUESTS
    with _ACTIVE_LOCK:
        if _ACTIVE_REQUESTS >= MAX_CONCURRENT_REQUESTS:
            return False
        _ACTIVE_REQUESTS += 1
        return True


def _release_request() -> None:
    global _ACTIVE_REQUESTS
    with _ACTIVE_LOCK:
        if _ACTIVE_REQUESTS > 0:
            _ACTIVE_REQUESTS -= 1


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
    """Return (OAuth2 client secret, legacy OAuth1 consumer secret).

    OAuth 2.0 is preferred: ``XBOT_WEBHOOK_SECRET`` then ``XBOT_CLIENT_SECRET``.
    ``XBOT_CONSUMER_SECRET`` is only for the legacy header fallback. Bearer and
    user access tokens are never HMAC signing secrets.
    """
    oauth2 = (os.environ.get("XBOT_WEBHOOK_SECRET") or "").strip() or (
        os.environ.get("XBOT_CLIENT_SECRET") or ""
    ).strip()
    legacy = (os.environ.get("XBOT_CONSUMER_SECRET") or "").strip()
    return oauth2, legacy


def primary_signing_secret() -> str:
    """Secret used by local CRC helpers when no signature header is available."""
    oauth2, legacy = _signing_secrets()
    return oauth2 or legacy


def signing_secret_configured() -> bool:
    oauth2, legacy = _signing_secrets()
    return bool(oauth2 or legacy)


def _header_values(headers, name: str):
    """Return every value for a header, preserving duplicates and empties."""
    if headers is None:
        return []
    get_all = getattr(headers, "get_all", None)
    if callable(get_all):
        try:
            values = get_all(name)
        except TypeError:
            values = get_all(name.lower())
        if values is None:
            return []
        if isinstance(values, str):
            return [values]
        return [str(value) for value in values]
    if isinstance(headers, dict):
        out = []
        wanted = name.lower()
        for key, value in headers.items():
            if str(key).lower() != wanted:
                continue
            if value is None:
                continue
            if isinstance(value, (list, tuple)):
                out.extend(str(item) for item in value)
            else:
                out.append(str(value))
        return out
    get = getattr(headers, "get", None)
    if callable(get):
        value = get(name)
        if value is None:
            value = get(name.lower())
        if value is None:
            return []
        if isinstance(value, (list, tuple)):
            return [str(item) for item in value]
        return [str(value)]
    return []


def _signature_for(headers, oauth2_secret, legacy_secret):
    """Presence-aware signature selection; OAuth2 presence never downgrades."""
    oauth2_values = _header_values(headers, OAUTH2_HEADER)
    legacy_values = _header_values(headers, LEGACY_HEADER)
    if len(oauth2_values) > 1 or len(legacy_values) > 1:
        return "", ""
    if oauth2_values:
        signature = oauth2_values[0].strip()
        if not signature or not oauth2_secret:
            return "", ""
        return oauth2_secret, signature
    if legacy_values:
        signature = legacy_values[0].strip()
        if not signature or not legacy_secret:
            return "", ""
        return legacy_secret, signature
    return "", ""


def _valid_signature_syntax(signature: str) -> bool:
    """Cheap pre-body syntactic check before reading up to MAX_BODY_BYTES."""
    if not isinstance(signature, str):
        return False
    candidate = signature.strip()
    return (
        candidate.isascii()
        and candidate.startswith("sha256=")
        and 8 <= len(candidate) <= 128
    )


def _select_signature(headers):
    oauth2_secret, legacy_secret = _signing_secrets()
    secret, signature = _signature_for(headers, oauth2_secret, legacy_secret)
    if secret and signature:
        return secret, signature, ""
    oauth2_values = _header_values(headers, OAUTH2_HEADER)
    legacy_values = _header_values(headers, LEGACY_HEADER)
    if len(oauth2_values) > 1 or len(legacy_values) > 1:
        return "", "", "duplicate_signature_header"
    if not oauth2_values and not legacy_values:
        return "", "", "missing_signature"
    if oauth2_values and not oauth2_secret:
        return "", "", "signing_secret_missing"
    if legacy_values and not oauth2_values and not legacy_secret:
        return "", "", "signing_secret_missing"
    return "", "", "invalid_signature"


def unauth_reject_counts() -> dict[str, int]:
    """Return a snapshot of in-memory unauthenticated webhook rejection counts."""
    with _UNAUTH_REJECT_LOCK:
        return dict(_UNAUTH_REJECT_COUNTS)


def _valid_nonce(nonce) -> bool:
    if not isinstance(nonce, str) or not _NONCE_RE.fullmatch(nonce):
        return False
    return not any(char in "&=+#%" or char.isspace() for char in nonce)


def crc_answer(query, headers):
    """Validate a CRC request before signing it.

    X signs ``crc_token=<token>&nonce=<nonce>`` with the same headers used for
    event deliveries. Signing an arbitrary token would turn the endpoint into a
    signing oracle, so invalid or ambiguous input (including duplicate or empty
    signature headers) is rejected without calling ``crc_response``.
    """
    if not isinstance(query, dict) or set(query.keys()) != {"crc_token", "nonce"}:
        return 400, {"error": "invalid crc query"}
    token = query.get("crc_token")
    nonce = query.get("nonce")
    if not isinstance(token, str) or not CRC_TOKEN_RE.fullmatch(token):
        return 400, {"error": "invalid crc_token"}
    if not _valid_nonce(nonce):
        return 400, {"error": "invalid crc request"}
    oauth2_secret, legacy_secret = _signing_secrets()
    secret, signature = _signature_for(headers, oauth2_secret, legacy_secret)
    if not secret or not signature:
        return 401, {"error": "invalid signature"}
    message = f"crc_token={token}&nonce={nonce}".encode("utf-8")
    if not verify_signature(message, signature, secret):
        return 401, {"error": "invalid signature"}
    return 200, {"response_token": crc_response(token, secret)}


# ── request framing / headers ────────────────────────────────────────────────


class _Headers:
    """Case-insensitive header collection preserving duplicate values."""

    def __init__(self, pairs=None):
        self._pairs = [(str(name).lower(), str(value)) for name, value in (pairs or [])]

    def get_all(self, name):
        wanted = str(name).lower()
        return [value for key, value in self._pairs if key == wanted]

    def get(self, name, default=None):
        values = self.get_all(name)
        return values[0] if values else default

    def __contains__(self, name):
        return bool(self.get_all(name))

    def items(self):
        return list(self._pairs)

    def keys(self):
        return [key for key, _value in self._pairs]


def _queue_timeout_ms(deadline=None) -> int:
    timeout = max(1, min(int(QUEUE_TIMEOUT_MS), 5000))
    if deadline is None:
        return timeout
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        return 0
    remaining_ms = int(remaining * 1000)
    if remaining_ms < 1:
        return 0
    return min(timeout, remaining_ms)


def _profile_home_for(handler):
    server = getattr(handler, "server", None)
    profile_home = getattr(server, "profile_home", None)
    if profile_home:
        return profile_home
    return None


def _audit_timeout_ms(handler):
    timeout = min(500, _queue_timeout_ms(getattr(handler, "_deadline", None)))
    return timeout if timeout > 0 else 500


def _log_audit_failure(handler, audit_kind, reason_code):
    safe_reason = re.sub(r"[^A-Za-z0-9_.:-]", "_", str(reason_code or "unknown"))[:64]
    request_id = str(getattr(handler, "_request_id", "") or "")[:128]
    _LOGGER.error(
        json.dumps(
            {
                "event": "webhook_audit_failure",
                "audit": audit_kind,
                "request_id": request_id,
                "reason_code": safe_reason,
            },
            sort_keys=True,
        )
    )


def _log_unauth_reject(
    handler,
    reason_code,
    *,
    status=400,
    payload_bytes=0,
):
    """Record an unauthenticated rejection without writing to xbot.sqlite3.

    Pre-auth HTTP traffic must never trigger SQLite write transactions against
    the shared profile ledger (lock-contention / fsync DoS vector).
    """
    safe_reason = re.sub(r"[^A-Za-z0-9_.:-]", "_", str(reason_code or "unknown"))[:64]
    request_id = str(getattr(handler, "_request_id", "") or "")[:128]
    method = str(getattr(handler, "command", "") or "OTHER")
    if method not in ("GET", "POST"):
        method = "OTHER"
    with _UNAUTH_REJECT_LOCK:
        if safe_reason in _UNAUTH_REJECT_COUNTS or len(_UNAUTH_REJECT_COUNTS) < _MAX_UNAUTH_REASON_KEYS:
            _UNAUTH_REJECT_COUNTS[safe_reason] = _UNAUTH_REJECT_COUNTS.get(safe_reason, 0) + 1
        else:
            _UNAUTH_REJECT_COUNTS["other"] = _UNAUTH_REJECT_COUNTS.get("other", 0) + 1
    _LOGGER.warning(
        json.dumps(
            {
                "event": "webhook_rejected",
                "authenticated": False,
                "request_id": request_id,
                "method": method,
                "status": int(status),
                "reason_code": safe_reason,
                "payload_bytes": max(0, int(payload_bytes or 0)),
            },
            sort_keys=True,
        )
    )


def _audit_reject(
    handler,
    reason_code,
    *,
    detail="",
    event_uuid="",
    event_type="",
    tweet_id="",
    payload_bytes=0,
):
    profile_home = _profile_home_for(handler)
    if not profile_home:
        return
    try:
        queue = xbot_ingress.IngressQueue(
            profile_home=profile_home,
            queue_timeout_ms=_audit_timeout_ms(handler),
        )
        queue.record_reject(
            source="webhook",
            reason_code=reason_code,
            event_uuid=event_uuid,
            event_type=event_type,
            tweet_id=tweet_id,
            detail=detail or reason_code,
            payload_bytes=payload_bytes,
        )
    except Exception:  # noqa: BLE001 - audit is best-effort on reject paths
        _log_audit_failure(handler, "reject", reason_code)


def _audit_error(handler, reason_code, *, detail="", payload_bytes=0):
    profile_home = _profile_home_for(handler)
    if not profile_home:
        return
    try:
        queue = xbot_ingress.IngressQueue(
            profile_home=profile_home,
            queue_timeout_ms=_audit_timeout_ms(handler),
        )
        queue.record_error(
            source="webhook",
            reason_code=reason_code,
            detail=detail or reason_code,
            payload_bytes=payload_bytes,
        )
    except Exception:  # noqa: BLE001
        _log_audit_failure(handler, "error", reason_code)


def _enqueue_audit_callback(request_id):
    """Return the transactional success/duplicate audit callback for ingress."""

    def _audit(queue, conn, result, meta):
        status = result.get("status") if isinstance(result, dict) else ""
        action = "webhook_enqueued" if status == "enqueued" else "webhook_duplicate"
        queue_id = result.get("queue_id") if isinstance(result, dict) else None
        queue.audit_enqueue_tx(
            conn,
            action=action,
            source="webhook",
            queue_id=queue_id,
            event_uuid=meta.get("event_uuid", ""),
            event_type=meta.get("event_type", ""),
            tweet_id=meta.get("tweet_id", ""),
            reason_code=str(result.get("reason") or "") if isinstance(result, dict) else "",
            detail=(
                f"status={status} queue_id={queue_id} "
                f"event_type={meta.get('event_type', '')}"
            ),
            payload_bytes=int(meta.get("payload_bytes") or 0),
            request_id=request_id,
        )

    return _audit


# ── strict JSON / envelope validation ─────────────────────────────────────────


class _StrictJSONError(ValueError):
    pass


def _strict_pairs(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise _StrictJSONError("duplicate key")
        obj[key] = value
    return obj


def _reject_constant(value):
    raise _StrictJSONError("non-finite number")


def _strict_float(text):
    value = float(text)
    if not math.isfinite(value):
        raise _StrictJSONError("non-finite number")
    return value


def _check_json_bounds(value):
    stack = [(value, 0)]
    nodes = 0
    while stack:
        item, depth = stack.pop()
        nodes += 1
        if nodes > MAX_JSON_NODES:
            raise _StrictJSONError("JSON document too complex")
        if depth > MAX_JSON_DEPTH:
            raise _StrictJSONError("JSON nesting too deep")
        if isinstance(item, dict):
            if len(item) > MAX_JSON_CONTAINER_ITEMS:
                raise _StrictJSONError("JSON object too large")
            for key, child in item.items():
                if not isinstance(key, str) or len(key) > MAX_JSON_KEY_CHARS:
                    raise _StrictJSONError("JSON key invalid")
                if any(
                    ord(ch) < 32 or 0xD800 <= ord(ch) <= 0xDFFF for ch in key
                ):
                    raise _StrictJSONError("JSON key invalid")
                stack.append((child, depth + 1))
        elif isinstance(item, list):
            if len(item) > MAX_JSON_CONTAINER_ITEMS:
                raise _StrictJSONError("JSON array too large")
            for child in item:
                stack.append((child, depth + 1))
        elif isinstance(item, str):
            if len(item) > MAX_JSON_STRING_CHARS:
                raise _StrictJSONError("JSON string too long")
            if any(
                ord(ch) == 0 or 0xD800 <= ord(ch) <= 0xDFFF for ch in item
            ):
                raise _StrictJSONError("JSON string invalid")
        elif item is None or isinstance(item, (bool, int, float)):
            if isinstance(item, float) and not math.isfinite(item):
                raise _StrictJSONError("non-finite number")
        else:  # noqa: BLE001 - json.loads only yields the types above
            raise _StrictJSONError("JSON value invalid")


def _parse_json_body(raw: bytes):
    try:
        text = bytes(raw).decode("utf-8")
        parsed = json.loads(
            text,
            object_pairs_hook=_strict_pairs,
            parse_constant=_reject_constant,
            parse_float=_strict_float,
        )
    except (_StrictJSONError, ValueError, RecursionError, UnicodeDecodeError) as exc:
        raise _StrictJSONError("malformed JSON") from exc
    _check_json_bounds(parsed)
    if not isinstance(parsed, dict):
        raise _StrictJSONError("JSON root must be an object")
    return parsed


def _valid_tweet_id(value):
    if not isinstance(value, str):
        return ""
    text = value
    if text != text.strip():
        return ""
    if not _TWEET_ID_RE.fullmatch(text):
        return ""
    if text != str(int(text)):
        return ""
    try:
        if int(text) > _UINT64_MAX:
            return ""
    except (TypeError, ValueError):
        return ""
    return text


def _bounded_identifier(value, limit):
    if not isinstance(value, str):
        return False
    text = value
    if not text or text != text.strip():
        return False
    if len(text) > limit:
        return False
    if any(ord(ch) < 32 or 0x7F <= ord(ch) <= 0x9F for ch in text):
        return False
    return True


def _valid_documented_id(value, pattern):
    if not isinstance(value, str):
        return ""
    text = value
    if text != text.strip():
        return ""
    if not pattern.fullmatch(text):
        return ""
    if text != str(int(text)):
        return ""
    try:
        if int(text) > _UINT64_MAX:
            return ""
    except (TypeError, ValueError):
        return ""
    return text


def _valid_user_id(value):
    return _valid_documented_id(value, _USER_ID_RE)


def _valid_documented_tweet_id(value):
    return _valid_documented_id(value, _TWEET_ID_RE)


def _validate_post_fields(record, *, require_id=False, require_author=False):
    """Return a reason code for malformed documented Post fields, else ''."""
    if not isinstance(record, dict):
        return "malformed_payload"
    text = record.get("text")
    if text is not None and not isinstance(text, str):
        return "malformed_payload"
    if require_id:
        if not _valid_tweet_id(record.get("id")):
            return "malformed_tweet_id"
    elif "id" in record:
        if not _valid_tweet_id(record.get("id")):
            return "malformed_tweet_id"
    if require_author:
        if not _valid_user_id(record.get("author_id")):
            return "malformed_author"
    elif "author_id" in record:
        if not _valid_user_id(record.get("author_id")):
            return "malformed_author"
    if "conversation_id" in record:
        if not _valid_documented_tweet_id(record.get("conversation_id")):
            return "malformed_conversation_id"
    if "in_reply_to_tweet_id" in record:
        if not _valid_documented_tweet_id(record.get("in_reply_to_tweet_id")):
            return "malformed_reply_reference"
    if "in_reply_to_user_id" in record:
        if not _valid_user_id(record.get("in_reply_to_user_id")):
            return "malformed_reply_reference"
    if "entities" in record and not isinstance(record.get("entities"), dict):
        return "malformed_payload"
    if "note_tweet" in record and record.get("note_tweet") is not None:
        note_tweet = record.get("note_tweet")
        if not isinstance(note_tweet, dict):
            return "malformed_payload"
        note_text = note_tweet.get("text")
        if note_text is not None and not isinstance(note_text, str):
            return "malformed_payload"
        note_entities = note_tweet.get("entities")
        if note_entities is not None and not isinstance(note_entities, dict):
            return "malformed_payload"
    if "attachments" in record:
        attachments = record.get("attachments")
        if not isinstance(attachments, dict):
            return "malformed_payload"
        media_keys = attachments.get("media_keys")
        if media_keys is not None:
            if not isinstance(media_keys, list):
                return "malformed_payload"
            for key in media_keys:
                if not isinstance(key, str) or not _bounded_identifier(key, 128):
                    return "malformed_payload"
    if "referenced_tweets" in record:
        references = record.get("referenced_tweets")
        if not isinstance(references, list):
            return "malformed_referenced_tweets"
        for reference in references:
            if not isinstance(reference, dict):
                return "malformed_referenced_tweets"
            ref_type = reference.get("type")
            if not isinstance(ref_type, str) or not _bounded_identifier(ref_type, 64):
                return "malformed_referenced_tweets"
            if not _valid_documented_tweet_id(reference.get("id")):
                return "malformed_referenced_tweets"
    if "edit_history_tweet_ids" in record:
        history = record.get("edit_history_tweet_ids")
        if not isinstance(history, list):
            return "malformed_payload"
        for tweet_id in history:
            if not _valid_documented_tweet_id(tweet_id):
                return "malformed_payload"
    if "display_text_range" in record:
        span = record.get("display_text_range")
        if not isinstance(span, list) or len(span) != 2:
            return "malformed_payload"
        start, end = span
        if (
            isinstance(start, bool)
            or isinstance(end, bool)
            or not isinstance(start, int)
            or not isinstance(end, int)
            or start < 0
            or end < start
        ):
            return "malformed_payload"
    return ""


def _validate_includes(includes):
    if includes is None:
        return True
    if not isinstance(includes, dict):
        return False
    for field in ("users", "tweets", "media"):
        entries = includes.get(field)
        if entries is None:
            continue
        if not isinstance(entries, list) or len(entries) > MAX_INCLUDES_ENTRIES:
            return False
        for entry in entries:
            if not isinstance(entry, dict):
                return False
            if "data" in entry and not isinstance(entry.get("data"), dict):
                return False
            record = entry.get("data") if isinstance(entry.get("data"), dict) else entry
            if not isinstance(record, dict):
                return False
            if field == "users":
                if "id" in record and not _valid_user_id(record.get("id")):
                    return False
                username = record.get("username")
                if username is not None:
                    if not isinstance(username, str) or len(username) > 64:
                        return False
                    if any(ord(ch) < 32 for ch in username):
                        return False
            elif field == "tweets":
                if _validate_post_fields(record):
                    return False
            else:
                if "media_key" in record:
                    media_key = record.get("media_key")
                    if not isinstance(media_key, str) or not _bounded_identifier(media_key, 128):
                        return False
                for text_field in ("url", "preview_image_url", "alt_text", "type"):
                    if text_field in record:
                        value = record.get(text_field)
                        if value is not None:
                            if not isinstance(value, str) or len(value) > 4096:
                                return False
                            if any(ord(ch) < 32 for ch in value):
                                return False
                if "variants" in record:
                    variants = record.get("variants")
                    if variants is not None:
                        if not isinstance(variants, list):
                            return False
                        for variant in variants:
                            if not isinstance(variant, dict):
                                return False
                            for variant_field in ("url", "content_type"):
                                if variant_field in variant:
                                    value = variant.get(variant_field)
                                    if value is not None:
                                        if not isinstance(value, str) or len(value) > 4096:
                                            return False
                                        if any(ord(ch) < 32 for ch in value):
                                            return False
                            if "bit_rate" in variant:
                                bit_rate = variant.get("bit_rate")
                                if bit_rate is not None:
                                    if isinstance(bit_rate, bool) or not isinstance(bit_rate, int):
                                        return False
    return True


def _validate_envelope(event):
    """Return (status, reason, meta) where status is actionable/ignored/invalid."""
    if not isinstance(event, dict):
        return "invalid", "invalid_envelope", {}
    data = event.get("data")
    if not isinstance(data, dict):
        return "invalid", "invalid_envelope", {}
    event_type = data.get("event_type")
    if not isinstance(event_type, str) or not _EVENT_TYPE_RE.fullmatch(event_type):
        return "invalid", "missing_event_type", {}
    event_uuid = data.get("event_uuid")
    if not isinstance(event_uuid, str) or not _bounded_identifier(
        event_uuid, MAX_EVENT_UUID_CHARS
    ):
        return "invalid", (
            "missing_event_uuid" if event_uuid is None else "malformed_event_uuid"
        ), {}
    event_uuid_text = event_uuid.strip()
    if "filter" in data and data.get("filter") is not None:
        filter_obj = data.get("filter")
        if not isinstance(filter_obj, dict):
            return "invalid", "invalid_envelope", {}
        if "user_id" in filter_obj and not _valid_user_id(filter_obj.get("user_id")):
            return "invalid", "malformed_filter", {}
    includes = data.get("includes")
    if not _validate_includes(includes):
        return "invalid", "invalid_includes", {}
    payload = data.get("payload")
    if payload is not None and not isinstance(payload, dict):
        return "invalid", "invalid_payload", {}
    actionable = event_type in xbot_events.ACTIONABLE_TYPES
    if actionable and not isinstance(payload, dict):
        return "invalid", "missing_payload", {}
    if isinstance(payload, dict):
        error = _validate_post_fields(
            payload, require_id=actionable, require_author=actionable
        )
        if error:
            return "invalid", error, {}
    meta = {
        "event_type": event_type,
        "event_uuid": event_uuid_text,
        "tweet_id": "",
    }
    if not actionable:
        return "ignored", "unsupported_event_type", meta
    meta["tweet_id"] = _valid_tweet_id(payload.get("id"))
    return "actionable", "", meta


def _parse_crc_query(raw_query: str):
    if not raw_query:
        return None
    parts = raw_query.split("&")
    if len(parts) != 2:
        return None
    values = {}
    for part in parts:
        if "=" not in part:
            return None
        key, raw_value = part.split("=", 1)
        if key not in ("crc_token", "nonce") or key in values:
            return None
        if not _valid_percent_encoding(raw_value):
            return None
        try:
            values[key] = unquote(raw_value, encoding="utf-8", errors="strict")
        except (UnicodeDecodeError, ValueError):
            return None
    if set(values.keys()) != {"crc_token", "nonce"}:
        return None
    return values


def _valid_percent_encoding(text: str) -> bool:
    index = 0
    length = len(text)
    while index < length:
        char = text[index]
        if char == "%":
            if index + 2 >= length:
                return False
            if text[index + 1] not in "0123456789abcdefABCDEF":
                return False
            if text[index + 2] not in "0123456789abcdefABCDEF":
                return False
            index += 3
            continue
        index += 1
    return True


# ── HTTP handler ─────────────────────────────────────────────────────────────


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"
    _live = False
    _response_status = None
    _response_sent = False

    def log_message(self, format, *args):  # keep default logging quiet
        return

    def log_error(self, format, *args):
        return

    def _json(self, code, payload):
        self._response_status = code
        self._response_sent = True
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        request_id = getattr(self, "_request_id", "")
        if request_id:
            self.send_header("X-Request-Id", str(request_id))
        self.end_headers()
        self.close_connection = True
        try:
            self.wfile.write(body)
            self.wfile.flush()
        except OSError:
            pass

    def _method_not_allowed(self):
        self._json(405, {"error": "method not allowed"})

    def _check_get_body(self):
        te_values = _header_values(self.headers, "Transfer-Encoding")
        if te_values:
            return 400, "invalid transfer encoding"
        expect_values = _header_values(self.headers, "Expect")
        if expect_values:
            return 400, "expect not supported"
        ce_values = _header_values(self.headers, "Content-Encoding")
        if ce_values:
            if len(ce_values) != 1 or ce_values[0].strip().lower() != "identity":
                return 400, "invalid content encoding"
        cl_values = _header_values(self.headers, "Content-Length")
        if cl_values:
            if len(cl_values) != 1:
                return 400, "invalid Content-Length"
            raw_length = cl_values[0].strip()
            if not re.fullmatch(r"[0-9]+", raw_length) or len(raw_length) > 20:
                return 400, "invalid Content-Length"
            if any(ch != "0" for ch in raw_length):
                return 400, "GET request must not carry a body"
        return 200, ""

    def do_GET(self):
        target = self.path if isinstance(self.path, str) else ""
        path, sep, raw_query = target.partition("?")
        if path != WEBHOOK_PATH:
            self._json(404, {"error": "not found"})
            return
        check_status, _check_error = self._check_get_body()
        if check_status != 200:
            _log_unauth_reject(self, "invalid_request", status=check_status)
            self._json(check_status, {"error": "invalid request"})
            return
        if getattr(self, "_buffered_body", b""):
            _log_unauth_reject(self, "invalid_request", status=400)
            self._json(400, {"error": "invalid request"})
            return
        if "?" in target and "#" in raw_query:
            _log_unauth_reject(self, "invalid_crc_query", status=400)
            self._json(400, {"error": "invalid crc query"})
            return
        query = _parse_crc_query(raw_query) if sep else None
        if query is None:
            _log_unauth_reject(self, "invalid_crc_query", status=400)
            self._json(400, {"error": "invalid crc query"})
            return
        status, payload = crc_answer(query, self.headers)
        if status != 200:
            reason = "invalid_crc_token" if status == 400 else "invalid_signature"
            _log_unauth_reject(self, reason, status=status)
        self._json(status, payload)

    def _validate_post_headers_before_read(self):
        te_values = _header_values(self.headers, "Transfer-Encoding")
        if te_values:
            return 400, "invalid transfer encoding"
        expect_values = _header_values(self.headers, "Expect")
        if expect_values:
            return 400, "expect not supported"
        ce_values = _header_values(self.headers, "Content-Encoding")
        if ce_values:
            if len(ce_values) != 1 or ce_values[0].strip().lower() != "identity":
                return 400, "invalid content encoding"
        cl_values = _header_values(self.headers, "Content-Length")
        if not cl_values:
            return 400, "missing Content-Length"
        if len(cl_values) != 1:
            return 400, "invalid Content-Length"
        raw_length = cl_values[0].strip()
        if not re.fullmatch(r"[0-9]+", raw_length) or len(raw_length) > 20:
            return 400, "invalid Content-Length"
        try:
            length = int(raw_length)
        except ValueError:
            return 400, "invalid Content-Length"
        if length > MAX_BODY_BYTES:
            return 413, "request body too large"
        return 200, length

    def _read_live_body(self, length: int, deadline: float):
        buffer = getattr(self, "_buffered_body", b"")
        self._buffered_body = b""
        chunks = []
        have = 0
        if buffer:
            chunk = buffer[:length]
            chunks.append(chunk)
            have += len(chunk)
            if len(buffer) > length:
                # Extra bytes are ignored; the connection is closed after this request.
                pass
        remaining_needed = length - have
        while remaining_needed > 0:
            now = time.monotonic()
            remaining = deadline - now
            if remaining <= 0:
                raise TimeoutError("request deadline exceeded")
            timeout = min(float(SOCKET_TIMEOUT_SECONDS), remaining)
            try:
                self.connection.settimeout(timeout)
                data = self.connection.recv(min(65536, remaining_needed))
            except socket.timeout as exc:
                raise TimeoutError("request body timed out") from exc
            except OSError as exc:
                raise TimeoutError("request body read failed") from exc
            if not data:
                break
            chunks.append(data)
            have += len(data)
            remaining_needed -= len(data)
        raw = b"".join(chunks)
        return raw[:length]

    def do_POST(self):
        target = self.path if isinstance(self.path, str) else ""
        path, sep, raw_query = target.partition("?")
        if path != WEBHOOK_PATH:
            self._json(404, {"error": "not found"})
            return
        if sep:
            _log_unauth_reject(self, "invalid_request", status=400)
            self._json(400, {"error": "invalid query"})
            return
        check_status, check_value = self._validate_post_headers_before_read()
        if check_status != 200:
            reason = "request_too_large" if check_status == 413 else "invalid_request"
            _log_unauth_reject(self, reason, status=check_status)
            if check_value in (
                "missing Content-Length",
                "invalid Content-Length",
                "request body too large",
            ):
                self._json(check_status, {"error": check_value})
            else:
                self._json(check_status, {"error": "invalid request"})
            return
        length = check_value
        secret, signature, sig_error = _select_signature(self.headers)
        if not secret or not signature or not _valid_signature_syntax(signature):
            status = 503 if sig_error == "signing_secret_missing" else 401
            _log_unauth_reject(
                self,
                sig_error or "invalid_signature",
                status=status,
                payload_bytes=length,
            )
            self._json(status, {"error": "invalid signature"})
            return
        deadline = getattr(self, "_deadline", None)
        if getattr(self, "_live", False) and deadline is not None:
            try:
                raw = self._read_live_body(length, deadline)
            except TimeoutError:
                _log_unauth_reject(self, "request_timeout", status=408, payload_bytes=length)
                self._json(408, {"error": "request timeout"})
                return
            except Exception:  # noqa: BLE001
                _log_unauth_reject(self, "invalid_request", status=400, payload_bytes=length)
                self._json(400, {"error": "invalid request"})
                return
        else:
            try:
                raw = self.rfile.read(length) if length else b""
            except Exception:  # noqa: BLE001
                self._json(400, {"error": "invalid request body"})
                return
        if len(raw) != length:
            _log_unauth_reject(self, "incomplete_body", status=400, payload_bytes=len(raw))
            self._json(400, {"error": "incomplete request body"})
            return

        if not verify_signature(raw, signature, secret):
            _log_unauth_reject(self, "invalid_signature", status=401, payload_bytes=length)
            self._json(401, {"error": "invalid signature"})
            return

        try:
            event = _parse_json_body(raw)
        except _StrictJSONError:
            _audit_reject(self, "malformed_json", detail="malformed JSON body", payload_bytes=length)
            self._json(400, {"error": "malformed JSON"})
            return
        status_kind, reason, meta = _validate_envelope(event)
        if status_kind == "invalid":
            _audit_reject(
                self,
                reason,
                detail=f"invalid event envelope: {reason}",
                event_uuid=meta.get("event_uuid", ""),
                event_type=meta.get("event_type", ""),
                tweet_id=meta.get("tweet_id", ""),
                payload_bytes=length,
            )
            self._json(400, {"error": "invalid event envelope"})
            return
        timeout_ms = _queue_timeout_ms(deadline)
        if timeout_ms <= 0:
            _audit_reject(
                self,
                "request_timeout",
                detail="request deadline exceeded before response",
                event_uuid=meta.get("event_uuid", ""),
                event_type=meta.get("event_type", ""),
                tweet_id=meta.get("tweet_id", ""),
                payload_bytes=length,
            )
            self._json(408, {"error": "request timeout"})
            return
        if status_kind == "ignored":
            _audit_reject(
                self,
                "unsupported_event_type",
                detail="non-actionable event accepted without enqueue",
                event_uuid=meta.get("event_uuid", ""),
                event_type=meta.get("event_type", ""),
                payload_bytes=length,
            )
            self._json(200, {"ok": True, "status": "ignored"})
            return

        profile_home = _profile_home_for(self) or xbot_settings.default_profile_home()
        timeout_ms = _queue_timeout_ms(deadline)
        if timeout_ms <= 0:
            _audit_reject(
                self,
                "request_timeout",
                detail="request deadline exceeded before enqueue",
                event_uuid=meta.get("event_uuid", ""),
                event_type=meta.get("event_type", ""),
                tweet_id=meta.get("tweet_id", ""),
                payload_bytes=length,
            )
            self._json(408, {"error": "request timeout"})
            return
        try:
            result = xbot_ingress.enqueue_activity_event(
                event=event,
                source="webhook",
                profile_home=profile_home,
                queue_timeout_ms=timeout_ms,
                now=int(time.time()),
                audit=_enqueue_audit_callback(getattr(self, "_request_id", "")),
            )
        except xbot_ingress.QueueFullError as exc:
            if not getattr(exc, "audited", False):
                _audit_error(self, "queue_full", detail="webhook enqueue queue full", payload_bytes=length)
            self._json(503, {"error": "queue full"})
            return
        except (xbot_ingress.QueueUnavailableError, xbot_store.StoreError) as exc:
            if not getattr(exc, "audited", False):
                _audit_error(self, "store_unavailable", detail="webhook enqueue store unavailable", payload_bytes=length)
            self._json(503, {"error": "enqueue unavailable"})
            return
        except (TimeoutError, socket.timeout) as exc:
            if not getattr(exc, "audited", False):
                _audit_error(self, "enqueue_timeout", detail="webhook enqueue timed out", payload_bytes=length)
            self._json(503, {"error": "enqueue unavailable"})
            return
        except (OSError, sqlite3.Error) as exc:
            if not getattr(exc, "audited", False):
                _audit_error(self, "store_unavailable", detail="webhook enqueue store unavailable", payload_bytes=length)
            self._json(503, {"error": "enqueue unavailable"})
            return
        except Exception as exc:  # noqa: BLE001 - never acknowledge an unknown enqueue failure
            if not getattr(exc, "audited", False):
                _audit_error(self, "enqueue_error", detail="webhook enqueue failed", payload_bytes=length)
            self._json(503, {"error": "enqueue unavailable"})
            return

        result_status = result.get("status") if isinstance(result, dict) else ""
        if result_status in ("enqueued", "duplicate"):
            queue_id = result.get("queue_id") if isinstance(result, dict) else None
            self._json(
                200,
                {
                    "ok": True,
                    "status": result_status,
                    "queue_id": queue_id,
                },
            )
            return
        if result_status == "rejected":
            reason = str(result.get("reason") or "rejected") if isinstance(result, dict) else "rejected"
            if not (isinstance(result, dict) and result.get("audited")):
                _audit_reject(
                    self,
                    "enqueue_rejected",
                    detail=f"enqueue rejected: {reason}",
                    event_uuid=meta.get("event_uuid", ""),
                    event_type=meta.get("event_type", ""),
                    tweet_id=meta.get("tweet_id", ""),
                    payload_bytes=length,
                )
            http_status = 413 if reason == "payload_too_large" else 400
            self._json(http_status, {"error": "invalid event envelope"})
            return
        _audit_error(self, "enqueue_error", detail="webhook enqueue returned unexpected status", payload_bytes=length)
        self._json(503, {"error": "enqueue unavailable"})

    def _handle_live(self):
        self._live = True
        self.request_version = "HTTP/1.0"
        self.requestline = ""
        self.command = ""
        self._response_sent = False
        self._response_status = None
        self._request_id = secrets.token_hex(8)
        self._request_started = time.monotonic()
        started = self._request_started
        method_label = "OTHER"
        outcome = "error"
        preacquired = bool(getattr(_THREAD_STATE, "slot_preacquired", False))
        if not preacquired and not _try_acquire_request():
            try:
                self.connection.settimeout(min(1.0, float(SOCKET_TIMEOUT_SECONDS)))
            except OSError:
                pass
            self._json(503, {"error": "server busy"})
            _LOGGER.info(
                json.dumps(
                    {
                        "event": "webhook_request",
                        "request_id": self._request_id,
                        "method": method_label,
                        "outcome": "busy",
                        "status": self._response_status,
                        "duration_ms": int((time.monotonic() - started) * 1000),
                    },
                    sort_keys=True,
                )
            )
            return
        try:
            request_budget = min(
                float(REQUEST_DEADLINE_SECONDS), float(OVERALL_DEADLINE_SECONDS)
            )
            self._deadline = started + request_budget
            try:
                self.connection.settimeout(min(float(SOCKET_TIMEOUT_SECONDS), request_budget))
            except OSError:
                pass
            raw_head = self._read_request_head(self._deadline)
            if raw_head is None:
                outcome = "no_request"
                return
            parsed = self._parse_request_head(raw_head)
            if not parsed:
                outcome = "rejected"
                return
            method_label = self.command if self.command in ("GET", "POST") else "OTHER"
            if self.command == "GET":
                self.do_GET()
            elif self.command == "POST":
                self.do_POST()
            else:
                self._json(405, {"error": "method not allowed"})
            outcome = "ok" if self._response_status and self._response_status < 400 else "rejected"
        except Exception:  # noqa: BLE001 - never leak details or crash the server
            outcome = "error"
            if not self._response_sent:
                try:
                    self._json(500, {"error": "internal error"})
                except Exception:  # noqa: BLE001
                    pass
        finally:
            if not preacquired:
                _release_request()
            self.close_connection = True
            _LOGGER.info(
                json.dumps(
                    {
                        "event": "webhook_request",
                        "request_id": getattr(self, "_request_id", ""),
                        "method": method_label if method_label in ("GET", "POST") else "OTHER",
                        "outcome": outcome,
                        "status": getattr(self, "_response_status", None),
                        "duration_ms": int((time.monotonic() - started) * 1000),
                    },
                    sort_keys=True,
                )
            )

    def handle(self):
        self._handle_live()

    def _read_request_head(self, deadline):
        buf = bytearray()
        while True:
            if b"\r\n\r\n" in buf:
                head, _, rest = bytes(buf).partition(b"\r\n\r\n")
                if len(rest) > MAX_BODY_BYTES:
                    self._json(413, {"error": "request body too large"})
                    return None
                self._buffered_body = rest
                return head
            if len(buf) > 65_536:
                self._json(400, {"error": "request head too large"})
                return None
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                self._json(408, {"error": "request timeout"})
                return None
            timeout = min(float(SOCKET_TIMEOUT_SECONDS), remaining)
            try:
                self.connection.settimeout(timeout)
                chunk = self.connection.recv(8192)
            except socket.timeout:
                self._json(408, {"error": "request timeout"})
                return None
            except OSError:
                self._json(400, {"error": "invalid request"})
                return None
            if not chunk:
                if buf:
                    self._json(400, {"error": "incomplete request"})
                return None
            buf.extend(chunk)

    def _parse_request_head(self, raw_head: bytes):
        try:
            lines = raw_head.split(b"\r\n")
        except Exception:  # noqa: BLE001
            self._json(400, {"error": "invalid request"})
            return False
        if not lines or not lines[0]:
            self._json(400, {"error": "invalid request line"})
            return False
        request_line = lines[0]
        if len(request_line) > MAX_REQUEST_LINE_BYTES:
            self._json(400, {"error": "request line too long"})
            return False
        try:
            request_text = request_line.decode("latin1")
        except UnicodeDecodeError:
            self._json(400, {"error": "invalid request line"})
            return False
        parts = request_text.split(" ")
        if len(parts) != 3 or not all(parts):
            self._json(400, {"error": "invalid request line"})
            return False
        method, target, version = parts
        if not re.fullmatch(r"[A-Z]+", method):
            self._json(400, {"error": "invalid method"})
            return False
        if version not in ("HTTP/1.1", "HTTP/1.0"):
            self._json(400, {"error": "unsupported HTTP version"})
            return False
        if not target.startswith("/") or any(ord(ch) <= 32 or ord(ch) == 127 for ch in target):
            self._json(400, {"error": "invalid request target"})
            return False
        header_lines = lines[1:]
        if header_lines and header_lines[-1] == b"":
            header_lines = header_lines[:-1]
        if len(header_lines) > MAX_HEADER_COUNT:
            self._json(431, {"error": "too many headers"})
            return False
        header_bytes = sum(len(line) + 2 for line in header_lines)
        if header_bytes > MAX_HEADER_BYTES:
            self._json(431, {"error": "headers too large"})
            return False
        pairs = []
        for line in header_lines:
            if len(line) > MAX_HEADER_BYTES:
                self._json(431, {"error": "headers too large"})
                return False
            if line[:1] in (b" ", b"\t"):
                self._json(400, {"error": "invalid header"})
                return False
            if b":" not in line:
                self._json(400, {"error": "invalid header"})
                return False
            raw_name, raw_value = line.split(b":", 1)
            try:
                name = raw_name.decode("ascii")
                value = raw_value.decode("latin1")
            except UnicodeDecodeError:
                self._json(400, {"error": "invalid header"})
                return False
            if not _HEADER_NAME_RE.fullmatch(name):
                self._json(400, {"error": "invalid header"})
                return False
            value = value.strip(" \t")
            for char in value:
                code = ord(char)
                if code < 0x20 and char != "\t":
                    self._json(400, {"error": "invalid header"})
                    return False
                if code == 0x7F:
                    self._json(400, {"error": "invalid header"})
                    return False
            pairs.append((name, value))
        self.command = method
        self.request_version = version
        self.requestline = request_text
        self.path = target
        self.headers = _Headers(pairs)
        self.close_connection = True
        return True


class WebhookHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 128

    def __init__(self, server_address, handler=None, profile_home=None):
        self.profile_home = profile_home or xbot_settings.default_profile_home()
        super().__init__(server_address, handler or Handler)

    def _send_busy_503(self, request):
        request_id = secrets.token_hex(8)
        started = time.monotonic()
        try:
            try:
                request.settimeout(min(1.0, float(SOCKET_TIMEOUT_SECONDS)))
            except OSError:
                pass
            body = b'{"error":"server busy"}'
            head = (
                "HTTP/1.0 503 Service Unavailable\r\n"
                "Content-Type: application/json\r\n"
                f"Content-Length: {len(body)}\r\n"
                "Connection: close\r\n"
                f"X-Request-Id: {request_id}\r\n"
                "\r\n"
            ).encode("ascii")
            try:
                request.sendall(head + body)
            except OSError:
                pass
        finally:
            try:
                self.shutdown_request(request)
            except Exception:  # noqa: BLE001
                pass
            _BUSY_REJECT_SLOTS.release()
            _LOGGER.info(
                json.dumps(
                    {
                        "event": "webhook_request",
                        "request_id": request_id,
                        "method": "OTHER",
                        "outcome": "busy",
                        "status": 503,
                        "duration_ms": int((time.monotonic() - started) * 1000),
                    },
                    sort_keys=True,
                )
            )

    def _run_acquired_request(self, request, client_address):
        _THREAD_STATE.slot_preacquired = True
        try:
            self.process_request_thread(request, client_address)
        finally:
            _THREAD_STATE.slot_preacquired = False
            _release_request()

    def process_request(self, request, client_address):
        request_budget = min(
            float(REQUEST_DEADLINE_SECONDS), float(OVERALL_DEADLINE_SECONDS)
        )
        try:
            request.settimeout(min(float(SOCKET_TIMEOUT_SECONDS), request_budget))
        except OSError:
            pass
        if not _try_acquire_request():
            if _BUSY_REJECT_SLOTS.acquire(blocking=False):
                try:
                    thread = threading.Thread(
                        target=self._send_busy_503,
                        args=(request,),
                        daemon=True,
                    )
                    thread.start()
                except BaseException:
                    _BUSY_REJECT_SLOTS.release()
                    try:
                        self.shutdown_request(request)
                    except Exception:  # noqa: BLE001
                        pass
                    raise
            else:
                try:
                    self.shutdown_request(request)
                except Exception:  # noqa: BLE001
                    pass
            return
        try:
            thread = threading.Thread(
                target=self._run_acquired_request,
                args=(request, client_address),
                daemon=True,
            )
            thread.start()
        except BaseException:
            _release_request()
            try:
                self.shutdown_request(request)
            except Exception:  # noqa: BLE001
                pass
            raise

    def handle_error(self, request, client_address):
        _LOGGER.debug("webhook connection error")


def configure_logging(stream=None, level=logging.INFO):
    """Configure effective INFO structured JSON request/startup logging."""
    logger = logging.getLogger(__name__)
    logger.setLevel(level)
    for existing in list(logger.handlers):
        if getattr(existing, "_xbot_webhook_managed", False):
            logger.removeHandler(existing)
    handler = logging.StreamHandler(stream if stream is not None else sys.stderr)
    handler._xbot_webhook_managed = True
    handler.setFormatter(logging.Formatter("%(message)s"))
    logger.addHandler(handler)
    return handler


def create_server(host="127.0.0.1", port=0, profile_home=None):
    """Create (but do not start) a webhook HTTP server bound to host/port."""
    host = host if host is not None else "127.0.0.1"
    _LOGGER.setLevel(logging.INFO)
    profile_home = profile_home or xbot_settings.default_profile_home()
    server = WebhookHTTPServer((host, int(port)), Handler, profile_home=profile_home)
    oauth2, legacy = _signing_secrets()
    actual_host, actual_port = server.server_address[:2]
    _LOGGER.info(
        json.dumps(
            {
                "event": "webhook_startup",
                "host": str(actual_host),
                "port": int(actual_port),
                "oauth2_secret_configured": bool(oauth2),
                "legacy_secret_configured": bool(legacy),
            },
            sort_keys=True,
        )
    )
    return server


def serve(host=None, port=None):
    configure_logging()
    host = host or os.environ.get("XBOT_WEBHOOK_HOST", "").strip() or "127.0.0.1"
    raw_port = port if port is not None else os.environ.get("XBOT_WEBHOOK_PORT", "8443")
    port = int(raw_port)
    if not signing_secret_configured():
        raise WebhookConfigError("webhook signing secret not configured")
    server = create_server(host=host, port=port)
    print(
        json.dumps(
            {
                "webhook_listening": f"http://{server.server_address[0]}:{server.server_address[1]}{WEBHOOK_PATH}",
                "oauth2_secret_configured": bool(_signing_secrets()[0]),
                "legacy_secret_configured": bool(_signing_secrets()[1]),
            }
        ),
        flush=True,
    )
    try:
        server.serve_forever()
    finally:
        server.server_close()


def cli_crc(token: str) -> int:
    """Operator-local CLI helper for testing CRC handshake responses."""
    cleaned = str(token or "").strip()
    if not cleaned:
        print("error: crc_token is required", file=sys.stderr, flush=True)
        return 1
    secret = primary_signing_secret()
    if not secret:
        print(
            "error: set XBOT_WEBHOOK_SECRET, XBOT_CLIENT_SECRET, or XBOT_CONSUMER_SECRET",
            file=sys.stderr,
            flush=True,
        )
        return 1
    try:
        response = crc_response(cleaned, secret)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr, flush=True)
        return 1
    print(json.dumps({"response_token": response}, indent=2), flush=True)
    return 0


def main(argv=None):
    argv = list(argv) if argv is not None else list(sys.argv[1:])
    if argv and argv[0] == "crc":
        token = argv[1] if len(argv) > 1 else ""
        return cli_crc(token)
    configure_logging()
    host = argv[argv.index("--host") + 1] if "--host" in argv else None
    port = argv[argv.index("--port") + 1] if "--port" in argv else None
    try:
        serve(host=host, port=port)
    except WebhookConfigError:
        print(
            json.dumps({"error": "webhook signing secret not configured"}),
            file=sys.stderr,
            flush=True,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
