"""xbot_outbound: durable idempotent outbound action/outbox and reconciliation.

Every approved reply/like or operator undo becomes one profile-scoped row in
``outbound_actions`` inside the canonical ``xbot.sqlite3`` ledger. Actions move
through ``approved -> dispatching -> posted | failed | unknown | gate_rejected``
with version/fencing CAS on every transition. ``unknown`` is write-terminal:
dispatchers can never claim or retry it; only a fenced, read-only reconciler can
resolve it to ``posted`` or ``failed`` from official X API evidence. Terminal
states never replay and no public notice is ever emitted.

The module is standard-library only and never performs network writes. The
caller supplies the single write callable for ``dispatch_action``; reconciliation
helpers evaluate already-fetched official X read evidence.
"""
from __future__ import annotations

import contextlib
import contextvars
import hashlib
import json
import os
import secrets
import time

import xbot_approval
import xbot_store

ACTION_KINDS = ("mention_reply", "operator_reply", "like", "unlike")
ACTION_SOURCES = ("approval", "operator_undo")
WRITE_KINDS = ("mention_reply", "operator_reply", "like", "unlike")
ACTIVE_CLAIM_STATES = ("approved", "dispatching", "posted", "unknown")
TERMINAL_STATES = ("posted", "failed", "gate_rejected")
DISPATCH_LEASE_PREFIX = "outbound_dispatch:"
RECONCILE_LEASE_PREFIX = "outbound_reconcile:"
DEFAULT_DISPATCH_LEASE_TTL = 120
DEFAULT_RECONCILE_LEASE_TTL = 120
_GATE_LEASE_RENEW_HOOK = contextvars.ContextVar(
    "xbot_outbound_gate_lease_renew", default=None
)


def renew_gate_lease_if_active() -> None:
    """Renew the active outbound dispatch lease during a slow pre-write gate."""
    hook = _GATE_LEASE_RENEW_HOOK.get()
    if not callable(hook):
        return
    with contextlib.suppress(Exception):
        hook()
MAX_EVENTS = 5000
REPLY_PROOF_EARLY_SKEW = 30
REPLY_PROOF_WINDOW = 900
REPLY_PROOF_CLOCK_SKEW = 300


class OutboundError(Exception):
    """Invalid outbound action request or state."""


class OutboundConflict(OutboundError):
    """Duplicate request_id or conflicting claim key."""


class OutboundPreSendDeferred(OutboundError):
    """Bound pre-write action deferred or exhausted on transient read failure."""

    def __init__(self, reason, action=None, attempts=0):
        super().__init__(str(reason or "pre-send transient failure"))
        self.reason = str(reason or "pre-send transient failure")
        self.action = action if isinstance(action, dict) else {}
        self.attempts = int(attempts or 0)


class _DeferRollback(Exception):
    """Internal sentinel to roll back an invalid pre-send deferral."""


def scope_identity_sha256(scope) -> str:
    """Canonical scope hash excluding display-only author_username drift."""
    data = dict(scope) if isinstance(scope, dict) else {}
    data.pop("author_username", None)
    data.pop("request_id", None)
    return canonical_sha256(data)


def canonical_sha256(value) -> str:
    """Canonical JSON SHA-256 (sorted keys, compact separators, UTF-8)."""
    try:
        encoded = json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            default=str,
        ).encode("utf-8")
    except (TypeError, ValueError):
        encoded = b"{}"
    return hashlib.sha256(encoded).hexdigest()


def _canonical_json(value) -> str:
    try:
        return json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            default=str,
        )
    except (TypeError, ValueError):
        return "{}"


def _safe_text(value, limit=400) -> str:
    return xbot_approval.safe_error(value, limit)


def _bounded_json(value, limit=4000) -> str:
    try:
        text = _canonical_json(value)
    except Exception:  # noqa: BLE001
        text = "{}"
    if len(text) > limit:
        text = text[: max(0, limit - 3)] + "..."
    return text


def _json_load(text, fallback):
    try:
        value = json.loads(text or "")
    except (TypeError, ValueError):
        return fallback
    return value if isinstance(value, type(fallback)) else fallback


def _int_or_none(value):
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _headers_dict(headers) -> dict:
    if not isinstance(headers, dict):
        return {}
    return {str(k).strip().lower(): v for k, v in headers.items() if v is not None}


def _header_get(headers: dict, name: str, default=""):
    if not isinstance(headers, dict):
        return default
    value = headers.get(str(name).lower())
    if value is None:
        for key, item in headers.items():
            if str(key).lower() == str(name).lower():
                value = item
                break
    if value is None:
        return default
    return value


def _parse_retry_after(value, now=None):
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return max(0, int(value))
    text = str(value).strip()
    if not text:
        return None
    try:
        return max(0, int(float(text)))
    except (TypeError, ValueError):
        pass
    # HTTP-date Retry-After
    try:
        import email.utils

        dt = email.utils.parsedate_to_datetime(text)
        if dt is not None:
            target = int(dt.timestamp())
            base = int(now if now is not None else time.time())
            return max(0, target - base)
    except Exception:  # noqa: BLE001
        pass
    return None


def _parse_iso(ts):
    if ts is None:
        return None
    text = str(ts).strip()
    if not text:
        return None
    try:
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        import datetime

        dt = datetime.datetime.fromisoformat(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        return int(dt.timestamp())
    except Exception:  # noqa: BLE001
        return None


def resolve_account_id(profile_home=None, *, now=None, allow_network=True) -> str:
    """Resolve the bot account id from env, rate-limit cache, or official /users/me."""
    env_id = os.environ.get("XBOT_USER_ID", "").strip()
    if env_id:
        return env_id[:64]
    try:
        import xbot_rate_limit

        cached = xbot_rate_limit.cached_account_id(profile_home, now=now)
        if cached:
            return str(cached).strip()[:64]
    except Exception:  # noqa: BLE001 - cache is optional
        pass
    if allow_network:
        try:
            import xbot_rate_limit
            import xbot_xapi

            payload = xbot_xapi.whoami()
            account = str(((payload or {}).get("data") or {}).get("id") or "").strip()
            if account:
                with contextlib.suppress(Exception):
                    xbot_rate_limit.remember_account_id(
                        profile_home, account, now=now
                    )
                return account[:64]
        except Exception:  # noqa: BLE001 - fail closed to empty account
            pass
    return ""


def _is_missing_credentials_text(text) -> bool:
    value = str(text or "").lower()
    return any(
        term in value
        for term in (
            "missing credentials",
            "no oauth 2.0 user token",
            "set xbot_app_bearer_token",
            "user access token",
        )
    )


def _error_kind_from_exception(exc) -> str:
    status = getattr(exc, "status", None)
    kind = str(getattr(exc, "kind", "") or getattr(exc, "error_kind", "") or "").lower()
    text = str(exc or "").lower()
    if kind in ("rate_limited", "quota_paused", "usage_capped"):
        return kind
    if kind in (
        "writer_lease_busy",
        "writer_lease_lost",
        "store_unavailable",
        "unclassified_endpoint",
    ):
        return kind
    if _is_missing_credentials_text(text):
        return "missing_credentials"
    if status is not None:
        try:
            code = int(status)
        except (TypeError, ValueError):
            code = None
        if code == 429:
            return "rate_limited"
        if code in (408, 425):
            return "timeout"
        if code is not None and code >= 500:
            return "server_error"
        if code is not None and 400 <= code < 500:
            return "client_error"
    if "time" in text and ("out" in text or "timed out" in text):
        return "timeout"
    if isinstance(exc, TimeoutError):
        return "timeout"
    if any(term in text for term in ("connection", "reset", "network", "eof", "broken pipe")):
        return "transport"
    if isinstance(exc, TimeoutError):
        return "timeout"
    return "write_error"


def _result_to_dict(result):
    """Normalize a write result (dict or exception) into a plain dict."""
    if result is None:
        return {}
    if isinstance(result, BaseException):
        headers = getattr(result, "headers", None)
        if not isinstance(headers, dict):
            headers = {}
        xrid = str(getattr(result, "x_request_id", "") or "")
        if not xrid:
            xrid = str(_header_get(headers, "x-request-id", "") or "")
        status = getattr(result, "status", None)
        retry_after = getattr(result, "retry_after", None)
        if retry_after is None:
            retry_after = _header_get(headers, "retry-after", None)
        body = getattr(result, "body", None)
        out = {
            "status": status,
            "headers": dict(headers),
            "x_request_id": xrid,
            "retry_after": retry_after,
            "error": xbot_approval.format_error(result, 500),
            "error_type": _error_kind_from_exception(result),
            "reason_code": str(getattr(result, "reason_code", "") or ""),
            "error_fields": dict(getattr(result, "error_fields", {}) or {}),
            "method": str(getattr(result, "method", "") or ""),
            "endpoint": str(getattr(result, "endpoint", "") or ""),
            "action": str(getattr(result, "action", "") or ""),
            "error_kind": str(getattr(result, "kind", "") or "").lower(),
            "after_send": getattr(result, "after_send", None),
            "phase": getattr(result, "phase", None),
            "data": None,
        }
        if body:
            out["body"] = _safe_text(body, 600)
        return out
    if isinstance(result, dict):
        return result
    return {"error": _safe_text(str(result), 300), "data": None}


def classify_write_result(result, action_kind="") -> dict:
    """Classify one attempted X write result into posted/failed/unknown."""
    raw = _result_to_dict(result)
    action_kind = str(action_kind or "")
    headers = _headers_dict(raw.get("headers"))
    if not headers and isinstance(raw.get("response_headers"), dict):
        headers = _headers_dict(raw.get("response_headers"))
    x_request_id = _safe_text(
        raw.get("x_request_id")
        or raw.get("request_id")
        or _header_get(headers, "x-request-id", "")
        or "",
        128,
    )
    status = raw.get("status")
    status_i = _int_or_none(status)
    http_status = status_i if status_i is not None else None
    retry_after = _parse_retry_after(
        raw.get("retry_after", _header_get(headers, "retry-after", None))
    )
    error_text = raw.get("error")
    if error_text is None:
        error_text = raw.get("message")
    error_detail = _safe_text(error_text if error_text is not None else "", 500)
    error_type = str(raw.get("error_type") or raw.get("kind") or "").lower()
    after_send_raw = raw.get("after_send")
    phase = str(raw.get("phase") or "").lower()
    explicit_pre_send = after_send_raw is False or phase == "pre_send"

    def out(state, error_class="", post_id="", detail="", after_send=None):
        if after_send is None:
            after_send = state in ("posted", "unknown")
        return {
            "state": state,
            "error_class": str(error_class or ""),
            "error_detail": _safe_text(detail or error_detail, 500),
            "retry_after": retry_after,
            "x_request_id": x_request_id,
            "http_status": http_status,
            "reason_code": str(raw.get("reason_code") or ""),
            "post_id": str(post_id or ""),
            "after_send": bool(after_send),
        }

    # Explicit typed pre-send failures are definite failures even without an
    # HTTP status. Only unclassified/post-write exceptions remain unknown.
    if error_type in ("timeout", "transport", "network", "connection"):
        return out("unknown", error_type or "transport", after_send=True)
    if error_type in (
        "writer_lease_busy",
        "store_unavailable",
        "writer_lease_lost",
        "unclassified_endpoint",
    ):
        if after_send_raw is not True:
            return out("failed", error_type, after_send=False)
        return out("unknown", error_type, after_send=True)
    if error_type in ("rate_limited", "quota_paused", "usage_capped") and status_i is None:
        if after_send_raw is not True:
            return out("failed", error_type, after_send=False)
        return out("unknown", error_type, after_send=True)
    if error_type in ("rate_limited", "quota_paused", "usage_capped") and status_i is not None:
        return out(
            "failed",
            error_type,
            after_send=False if after_send_raw is False else True,
        )
    if (
        error_type == "missing_credentials"
        or (status_i is None and _is_missing_credentials_text(error_detail))
    ) and after_send_raw is not True:
        return out("failed", "missing_credentials", after_send=False)
    if error_type == "write_error" and status_i is None:
        if explicit_pre_send and _is_missing_credentials_text(error_detail):
            return out("failed", "missing_credentials", after_send=False)
        if isinstance(raw.get("error"), str):
            text = str(raw.get("error")).lower()
            if "time" in text and ("out" in text or "timed out" in text) or "timeout" in text:
                return out("unknown", "timeout", after_send=True)
            if any(t in text for t in ("connection", "reset", "network", "eof")):
                return out("unknown", "transport", after_send=True)
        # Unclassified post-write exceptions are ambiguous, never definite failures.
        return out("unknown", "exception", after_send=True)
    if status_i is None:
        if isinstance(raw.get("error"), str):
            text = str(raw.get("error")).lower()
            if "time" in text and ("out" in text or "timed out" in text) or "timeout" in text:
                return out("unknown", "timeout", after_send=True)
            if any(t in text for t in ("connection", "reset", "network", "eof")):
                return out("unknown", "transport", after_send=True)
        if error_text:
            return out("unknown", "transport", after_send=True)
        return out("unknown", "malformed_response", after_send=True)

    if 200 <= status_i < 300:
        payload = raw.get("data")
        if isinstance(payload, dict) and set(payload.keys()) == {"data"}:
            if isinstance(payload.get("data"), dict):
                payload = payload.get("data")
        elif isinstance(payload, dict) and isinstance(payload.get("data"), dict) and not any(
            key in payload for key in ("id", "liked", "liking")
        ):
            payload = payload.get("data")
        errors = raw.get("errors")
        if errors is None and isinstance(raw.get("data"), dict):
            errors = raw["data"].get("errors")
        if errors:
            return out("unknown", "malformed_response", detail="response contained errors")
        if not isinstance(payload, dict):
            return out("unknown", "malformed_response")
        if payload.get("errors"):
            return out("unknown", "malformed_response")
        if action_kind in ("like", "unlike"):
            value = None
            present = False
            for key in ("liking", "liked"):
                if key in payload:
                    value = payload.get(key)
                    present = True
                    break
            if not present or not isinstance(value, bool):
                return out("unknown", "malformed_response")
            if action_kind == "like":
                if value is True:
                    return out("posted", "")
                return out("unknown", "unexpected_like_state")
            if value is False:
                return out("posted", "")
            return out("unknown", "unexpected_unlike_state")
        post_id = payload.get("id")
        if post_id is None:
            post_id = (payload.get("data") or {}).get("id") if isinstance(payload.get("data"), dict) else None
        if not post_id:
            return out("unknown", "malformed_response")
        return out("posted", "", post_id=str(post_id))

    if status_i == 408 or status_i == 425:
        return out("unknown", "timeout", after_send=True)
    if status_i == 429:
        return out("failed", "rate_limited", after_send=True)
    if status_i == 402:
        return out("failed", "usage_capped", after_send=True)
    if 400 <= status_i < 500:
        return out("failed", f"http_{status_i}", after_send=True)
    if status_i >= 500:
        return out("unknown", "server_error", after_send=True)
    return out("unknown", "malformed_response", after_send=True)


def _canonical_tweet_text(text, entities) -> str:
    """Expand X-rewritten t.co URLs back to their canonical destination text."""
    value = str(text or "")
    if not isinstance(entities, dict):
        return value
    urls = entities.get("urls")
    if not isinstance(urls, list):
        return value
    replacements = []
    for entity in urls:
        if not isinstance(entity, dict):
            continue
        short = entity.get("url")
        expanded = entity.get("expanded_url")
        if (
            isinstance(short, str)
            and short
            and isinstance(expanded, str)
            and expanded
            and expanded != short
        ):
            replacements.append((short, expanded))
    for short, expanded in replacements:
        value = value.replace(short, expanded)
    return value


def evaluate_reply_proof(
    action,
    tweets,
    complete=False,
    errors=None,
    withheld=None,
    now=None,
) -> dict:
    """Evaluate official read evidence for a bound reply action.

    Requires exact account author, replied_to target, conversation, bound text
    (with entities.urls expanded for t.co rewrites), and a timestamp window;
    complete pagination with no errors/withheld data. One exact match -> posted;
    incomplete/errors/withheld/multiple/near-miss text mismatch -> unknown;
    complete, error-free zero match -> failed.
    """
    import xbot_xapi

    errors = errors or []
    withheld = withheld or []
    if errors:
        return {"outcome": "unknown", "reason": "read_errors", "post_id": None}
    if withheld:
        return {"outcome": "unknown", "reason": "withheld_data", "post_id": None}
    if not complete:
        return {"outcome": "unknown", "reason": "partial_pagination", "post_id": None}
    if not isinstance(action, dict):
        return {"outcome": "unknown", "reason": "missing_action", "post_id": None}
    account_id = str(action.get("account_id") or "").strip()
    if not account_id:
        return {"outcome": "unknown", "reason": "missing_account_binding", "post_id": None}
    target_id = str(action.get("target_tweet_id") or "").strip()
    conversation = str(action.get("conversation_id") or "").strip()
    args = action.get("args") if isinstance(action.get("args"), dict) else {}
    text = str(args.get("text") or "")
    if not target_id or not conversation or not text:
        return {"outcome": "unknown", "reason": "missing_proof_binding", "post_id": None}
    if str(args.get("tweet_id") or "") != target_id:
        return {"outcome": "unknown", "reason": "target_binding_mismatch", "post_id": None}
    write_started = _int_or_none(action.get("write_started_at"))
    now_i = _int_or_none(now)
    if write_started is None:
        return {"outcome": "unknown", "reason": "missing_write_start", "post_id": None}
    matches = {}
    near_misses = {}
    seen_ids = set()
    for tweet in tweets or []:
        if not isinstance(tweet, dict):
            continue
        tid = str(tweet.get("id") or "")
        if not tid:
            continue
        if tid in seen_ids:
            continue
        seen_ids.add(tid)
        if str(tweet.get("author_id") or "") != account_id:
            continue
        refs = tweet.get("referenced_tweets") or []
        replied_to = ""
        if isinstance(refs, list):
            for ref in refs:
                if isinstance(ref, dict) and str(ref.get("type") or "") == "replied_to":
                    replied_to = str(ref.get("id") or "")
                    break
        if not target_id or replied_to != target_id:
            continue
        if conversation and str(tweet.get("conversation_id") or "") != conversation:
            continue
        created = _parse_iso(tweet.get("created_at"))
        if created is None:
            continue
        lower = write_started - REPLY_PROOF_EARLY_SKEW
        upper = write_started + REPLY_PROOF_WINDOW
        if created < lower or created > upper:
            continue
        if now_i is not None and created > now_i + REPLY_PROOF_CLOCK_SKEW:
            continue
        tweet_text = _canonical_tweet_text(
            xbot_xapi.tweet_text(tweet), xbot_xapi.tweet_entities(tweet)
        )
        if tweet_text != text:
            near_misses[tid] = tweet
            continue
        matches[tid] = tweet
    if len(matches) == 1:
        post_id = next(iter(matches))
        return {
            "outcome": "posted",
            "reason": "exact_match",
            "post_id": post_id,
            "matched_count": 1,
        }
    if len(matches) > 1:
        return {
            "outcome": "unknown",
            "reason": "multiple_matches",
            "post_id": None,
            "matched_count": len(matches),
        }
    if near_misses:
        return {
            "outcome": "unknown",
            "reason": "near_miss_text_mismatch",
            "post_id": None,
            "matched_count": 0,
            "near_miss_count": len(near_misses),
        }
    return {
        "outcome": "failed",
        "reason": "complete_absence",
        "post_id": None,
        "matched_count": 0,
    }


def _scope_tokens(scope) -> set[str]:
    if not isinstance(scope, str) or not scope.strip():
        return set()
    return set(scope.replace(",", " ").split())


def _scope_has_liked_tweets_auth(scope) -> bool:
    tokens = _scope_tokens(scope)
    return {"like.read", "tweet.read", "users.read"} <= tokens


def evaluate_like_proof(
    action,
    liked_tweets,
    complete=False,
    scope=None,
    target_readable=False,
    errors=None,
    now=None,
) -> dict:
    """Evaluate complete ``liked_tweets`` read evidence for a like action."""
    errors = errors or []
    if not scope or not _scope_has_liked_tweets_auth(scope):
        return {"outcome": "unknown", "reason": "missing_like_read_scope", "post_id": None}
    if errors:
        return {"outcome": "unknown", "reason": "read_errors", "post_id": None}
    if not complete:
        return {"outcome": "unknown", "reason": "partial_pagination", "post_id": None}
    if not isinstance(action, dict):
        return {"outcome": "unknown", "reason": "missing_action", "post_id": None}
    target = str(action.get("target_tweet_id") or "")
    if not target:
        return {"outcome": "unknown", "reason": "missing_target", "post_id": None}
    ids = {
        str(item.get("id") or "")
        for item in (liked_tweets or [])
        if isinstance(item, dict) and str(item.get("id") or "")
    }
    if target in ids:
        return {"outcome": "posted", "reason": "like_present", "post_id": None}
    if not target_readable:
        return {"outcome": "unknown", "reason": "target_unreadable", "post_id": None}
    return {"outcome": "failed", "reason": "complete_absence", "post_id": None}


def evaluate_unlike_proof(
    action,
    liked_tweets,
    complete=False,
    scope=None,
    target_readable=False,
    errors=None,
    now=None,
) -> dict:
    """Evaluate complete ``liked_tweets`` read evidence for an unlike action."""
    errors = errors or []
    if not scope or not _scope_has_liked_tweets_auth(scope):
        return {"outcome": "unknown", "reason": "missing_like_read_scope", "post_id": None}
    if errors:
        return {"outcome": "unknown", "reason": "read_errors", "post_id": None}
    if not complete:
        return {"outcome": "unknown", "reason": "partial_pagination", "post_id": None}
    if not isinstance(action, dict):
        return {"outcome": "unknown", "reason": "missing_action", "post_id": None}
    target = str(action.get("target_tweet_id") or "")
    if not target:
        return {"outcome": "unknown", "reason": "missing_target", "post_id": None}
    ids = {
        str(item.get("id") or "")
        for item in (liked_tweets or [])
        if isinstance(item, dict) and str(item.get("id") or "")
    }
    if target in ids:
        return {"outcome": "failed", "reason": "like_still_present", "post_id": None}
    if not target_readable:
        return {"outcome": "unknown", "reason": "target_unreadable", "post_id": None}
    return {"outcome": "posted", "reason": "like_removed", "post_id": None}


def _decode_action(row) -> dict | None:
    if row is None:
        return None
    item = dict(row)
    item.pop("profile_id", None)
    item["scope"] = _json_load(item.get("scope_json"), {})
    item["args"] = _json_load(item.get("args_json"), {})
    item["override_scope"] = _json_load(item.get("override_scope_json"), {})
    if not item.get("post_id"):
        item["post_id"] = None
    evidence = _json_load(item.get("reconcile_evidence_json"), {})
    item["reconcile_evidence"] = evidence
    return item


def _decode_event(row) -> dict:
    item = dict(row)
    item.pop("profile_id", None)
    return item


def _tombstone_prewrite_reply_claim_tx(conn, store, row, tweet_id, now) -> bool:
    if str(row["status"] or "") not in ("reserved", "claimed"):
        return False
    cur = conn.execute(
        "UPDATE reply_claims SET status='failed', counted=0,"
        " send_started=0, failed_at=?, updated_at=?"
        " WHERE profile_id=? AND tweet_id=?"
        " AND status IN ('reserved','claimed')",
        (now, now, store.profile_id, tweet_id),
    )
    if cur.rowcount != 1:
        return False
    if int(row["counted"] or 0):
                claim_day = str(row["day"] or "") or xbot_store._utc_day(now)
                store.increment_usage_tx(conn, "reply", claim_day, "", -1)
                claim_author = xbot_store._claim_cap_subject(row)
                if claim_author:
                    store.increment_usage_tx(conn, "reply", claim_day, claim_author, -1)
    if str(row["kind"] or "") == "operator_reply":
        latest_row = conn.execute(
            "SELECT MAX(claimed_at) AS last FROM reply_claims"
            " WHERE profile_id=? AND kind IN"
            " ('operator_reply','direct_reply') AND status!='failed'",
            (store.profile_id,),
        ).fetchone()
        latest = int(
            (latest_row["last"] if latest_row is not None else 0) or 0
        )
        store.set_cooldown_tx(conn, "operator_reply", "", latest)
    eid = str(row["event_uuid"] or "")
    if eid:
        other_claim = conn.execute(
            "SELECT 1 FROM reply_claims WHERE profile_id=?"
            " AND event_uuid=? AND tweet_id<>?",
            (store.profile_id, eid, tweet_id),
        ).fetchone()
        if other_claim is None:
            conn.execute(
                "DELETE FROM event_dedupe WHERE profile_id=?"
                " AND event_uuid=?",
                (store.profile_id, eid),
            )
    return True


def fail_prewrite_reply_claim(store, tweet_id, now=None) -> bool:
    """Tombstone an unsent mention reply claim after a pre-write rejection."""
    tid = str(tweet_id or "").strip()
    if not tid:
        return False
    now_tx = int(store.now() if now is None else now)
    with store.transaction() as conn:
        row = conn.execute(
            "SELECT * FROM reply_claims WHERE profile_id=? AND tweet_id=?",
            (store.profile_id, tid),
        ).fetchone()
        if row is None:
            return False
        return _tombstone_prewrite_reply_claim_tx(conn, store, row, tid, now_tx)


def _approval_status_for(state: str, pre_write: bool = False) -> str:
    if state == "posted":
        return "dispatched"
    if state == "gate_rejected":
        return "gate_rejected"
    if state == "unknown":
        return "unknown"
    if state == "failed":
        return "dispatch_failed" if pre_write else "post_failed"
    return ""


def _next_seq_tx(conn, profile_id, name):
    row = conn.execute(
        "SELECT value FROM sequences WHERE profile_id=? AND name=?",
        (profile_id, str(name)),
    ).fetchone()
    if row is None:
        conn.execute(
            "INSERT INTO sequences(profile_id, name, value) VALUES(?,?,?)",
            (profile_id, str(name), 1),
        )
        return 1
    value = int(row["value"]) + 1
    conn.execute(
        "UPDATE sequences SET value=? WHERE profile_id=? AND name=?",
        (value, profile_id, str(name)),
    )
    return value


def _approval_audit_tx(conn, profile_id, action, target_status, error, now, audit_max=1000):
    rid = str(action.get("request_id") or "")
    if not rid:
        return
    # Keep the sequence aligned with any rows imported/inserted directly.
    max_row = conn.execute(
        "SELECT COALESCE(MAX(id),0) AS m FROM approval_audit WHERE profile_id=?",
        (profile_id,),
    ).fetchone()
    seq_row = conn.execute(
        "SELECT value FROM sequences WHERE profile_id=? AND name='approval_audit'",
        (profile_id,),
    ).fetchone()
    current = int(seq_row["value"]) if seq_row is not None else 0
    target = max(int(max_row["m"]) if max_row is not None else 0, current)
    if seq_row is None:
        conn.execute(
            "INSERT INTO sequences(profile_id, name, value) VALUES(?,?,?)",
            (profile_id, "approval_audit", target),
        )
    elif target != current:
        conn.execute(
            "UPDATE sequences SET value=? WHERE profile_id=? AND name='approval_audit'",
            (target, profile_id),
        )
    audit_id = _next_seq_tx(conn, profile_id, "approval_audit")
    conn.execute(
        "INSERT INTO approval_audit(profile_id, id, ts, request_id, action,"
        " actor_platform, actor_user_id, actor_chat_id, detail)"
        " VALUES(?,?,?,?,?,?,?,?,?)",
        (
            profile_id,
            int(audit_id),
            int(now),
            rid[:128],
            str(target_status or "")[:64],
            "",
            "",
            "",
            _safe_text(error, 300),
        ),
    )
    limit = max(1, int(audit_max or 1000))
    conn.execute(
        "DELETE FROM approval_audit WHERE profile_id=? AND id NOT IN ("
        "SELECT id FROM approval_audit WHERE profile_id=?"
        " ORDER BY id DESC LIMIT ?)",
        (profile_id, profile_id, limit),
    )


def _update_approval_tx(conn, profile_id, action, target_status, error="", now=0, audit_max=1000):
    """Update bound approval request status with source-state CAS."""
    rid = str(action.get("request_id") or "")
    if not rid or not target_status:
        return False
    row = conn.execute(
        "SELECT status FROM approval_requests WHERE profile_id=? AND request_id=?",
        (profile_id, rid),
    ).fetchone()
    if row is None:
        return False
    current = str(row["status"] or "")
    allowed = {
        "dispatched": ("approved", "dispatching", "unknown"),
        "post_failed": ("approved", "dispatching", "unknown"),
        "dispatch_failed": ("approved", "dispatching"),
        "gate_rejected": ("approved", "dispatching"),
        "unknown": ("approved", "dispatching"),
    }.get(target_status, ("approved", "dispatching"))
    if current not in allowed:
        return False
    safe = _safe_text(error, 300)
    conn.execute(
        "UPDATE approval_requests SET status=?, dispatch_result=?, error=?,"
        " terminal_at=?, version=version+1"
        " WHERE profile_id=? AND request_id=? AND status=?",
        (
            target_status,
            target_status,
            safe,
            int(now) if target_status != "dispatching" else None,
            profile_id,
            rid,
            current,
        ),
    )
    _approval_audit_tx(conn, profile_id, action, target_status, safe, now, audit_max=audit_max)
    return True


def _append_event_tx(conn, profile_id, action, event, state, detail="", now=0):
    action_id = str(action.get("action_id") or "")
    event_id = conn.execute(
        "SELECT COALESCE(MAX(id),0)+1 FROM outbound_action_events WHERE profile_id=?",
        (profile_id,),
    ).fetchone()[0]
    conn.execute(
        "INSERT INTO outbound_action_events(profile_id, id, action_id, ts, event,"
        " state, request_id, post_id, error_class, http_status, x_request_id,"
        " retry_after, detail) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            profile_id,
            int(event_id),
            action_id,
            int(now),
            str(event or "")[:64],
            str(state or "")[:32],
            str(action.get("request_id") or "")[:128],
            str(action.get("post_id") or "")[:64],
            str(action.get("error_class") or "")[:64],
            action.get("http_status"),
            str(action.get("x_request_id") or "")[:128],
            action.get("retry_after"),
            _safe_text(detail, 400),
        ),
    )
    conn.execute(
        "DELETE FROM outbound_action_events WHERE profile_id=? AND id NOT IN ("
        "SELECT id FROM outbound_action_events WHERE profile_id=?"
        " ORDER BY id DESC LIMIT ?)",
        (profile_id, profile_id, MAX_EVENTS),
    )


class OutboundLedger:
    """Profile-scoped durable outbound action ledger over ``xbot_store``."""

    def __init__(
        self,
        profile_home=None,
        store=None,
        state_dir=None,
        now=None,
        settings=None,
    ):
        if profile_home is None and store is not None:
            profile_home = getattr(store, "profile_home", None)
        self.profile_home = profile_home
        self.settings = settings
        self._now = now
        if store is not None:
            self.store = store
        else:
            now_arg = now
            if callable(now):
                now_fn = now
            elif now is not None:
                stamp = int(now)
                now_fn = lambda: stamp  # noqa: E731
            else:
                now_fn = time.time
            self.store = xbot_store.open_store(
                profile_home=profile_home,
                state_dir=state_dir,
                settings=settings,
                now=now_fn,
            )
        self._backfill_legacy_actions()

    # ── internal helpers ────────────────────────────────────────────────────
    def now(self, now=None) -> int:
        if now is not None:
            return int(now)
        fn = self._now
        if callable(fn):
            return int(fn())
        if fn is not None:
            return int(fn)
        return int(self.store.now())

    def _fresh_now(self) -> int:
        """Read the authoritative ledger clock inside an operation.

        Caller-supplied timestamps may have been captured before pre-write
        gates/network work; expiry checks and persisted timestamps must use the
        live clock instead.
        """
        return int(self.now())

    def _lease_ttl(self) -> int:
        try:
            timeout = float(os.environ.get("XBOT_HTTP_TIMEOUT", "20") or 20)
        except (TypeError, ValueError):
            timeout = 20.0
        # A read-only pre-write gate may retry fetch/owner lookups; keep the
        # dispatch lease valid across one full HTTP attempt with read retries.
        return max(int(timeout * 4) + 30, DEFAULT_DISPATCH_LEASE_TTL)

    def _plugin_config(self):
        try:
            import xbot_settings

            return xbot_settings.PluginConfig(
                settings=self.settings, profile_home=self.profile_home
            )
        except Exception:  # noqa: BLE001
            return None

    def _dispatch_ttl_seconds(self) -> int:
        cfg = self._plugin_config()
        if cfg is None:
            return 300
        try:
            return max(1, int(cfg.approval_cfg()["dispatch_ttl_seconds"]))
        except Exception:  # noqa: BLE001
            return 300

    def _approval_audit_max(self) -> int:
        cfg = self._plugin_config()
        if cfg is None:
            return 1000
        try:
            return max(1, int(cfg.approval_cfg()["audit_max"]))
        except Exception:  # noqa: BLE001
            return 1000

    def _reaction_audit_max(self) -> int:
        cfg = self._plugin_config()
        if cfg is None:
            return 1000
        try:
            return max(1, int(cfg.reactions_cfg()["audit_max"]))
        except Exception:  # noqa: BLE001
            return 1000

    def _approval_request_state_tx(self, conn, request_id, now, *, expire=True):
        """Inspect approval request status + dispatch TTL in the current transaction."""
        rid = str(request_id or "")
        if not rid:
            return None, "missing_request"
        row = conn.execute(
            "SELECT * FROM approval_requests WHERE profile_id=? AND request_id=?",
            (self.store.profile_id, rid),
        ).fetchone()
        if row is None:
            return None, "not_found"
        status = str(row["status"] or "")
        ttl = self._dispatch_ttl_seconds()
        if status == "approved":
            presend_attempts = int(row["presend_attempts"] or 0)
            if presend_attempts >= int(xbot_approval.PRESEND_MAX_DISPATCH_ATTEMPTS):
                if expire:
                    detail = xbot_approval._presend_terminal_detail(presend_attempts)
                    conn.execute(
                        "UPDATE approval_requests SET status='dispatch_failed',"
                        " dispatch_result='dispatch_failed', error=?,"
                        " dispatch_claimed_at=NULL, dispatch_owner='',"
                        " dispatch_fencing_token=0, terminal_at=?,"
                        " version=version+1, presend_next_attempt_at=0"
                        " WHERE profile_id=? AND request_id=? AND status='approved'",
                        (detail, int(now), self.store.profile_id, rid),
                    )
                    _approval_audit_tx(
                        conn,
                        self.store.profile_id,
                        {"request_id": rid},
                        "dispatch_failed",
                        detail,
                        now,
                        audit_max=self._approval_audit_max(),
                    )
                return row, "dispatch_failed"
            decided_at = int(row["decided_at"] or row["expires_at"] or now)
            if decided_at + ttl <= now:
                if expire:
                    if presend_attempts > 0:
                        detail = xbot_approval._presend_terminal_detail(
                            presend_attempts, ttl_expired=True
                        )
                        conn.execute(
                            "UPDATE approval_requests SET status='dispatch_failed',"
                            " dispatch_result='dispatch_failed', error=?,"
                            " dispatch_claimed_at=NULL, dispatch_owner='',"
                            " dispatch_fencing_token=0, terminal_at=?,"
                            " version=version+1, presend_next_attempt_at=0"
                            " WHERE profile_id=? AND request_id=? AND status='approved'",
                            (detail, int(now), self.store.profile_id, rid),
                        )
                        _approval_audit_tx(
                            conn,
                            self.store.profile_id,
                            {"request_id": rid},
                            "dispatch_failed",
                            detail,
                            now,
                            audit_max=self._approval_audit_max(),
                        )
                        return row, "dispatch_failed"
                    conn.execute(
                        "UPDATE approval_requests SET status='expired',"
                        " dispatch_result='expired', error=?, terminal_at=?,"
                        " version=version+1 WHERE profile_id=? AND request_id=?"
                        " AND status='approved'",
                        (
                            "approval expired before dispatch",
                            int(now),
                            self.store.profile_id,
                            rid,
                        ),
                    )
                    _approval_audit_tx(
                        conn,
                        self.store.profile_id,
                        {"request_id": rid},
                        "expired",
                        "approval expired before dispatch",
                        now,
                        audit_max=self._approval_audit_max(),
                    )
                return row, "expired"
            return row, "approved"
        if status == "dispatching":
            claimed_at = int(
                row["dispatch_claimed_at"]
                or row["decided_at"]
                or row["expires_at"]
                or 0
            )
            if claimed_at and claimed_at + ttl <= now:
                if expire:
                    conn.execute(
                        "UPDATE approval_requests SET status='dispatch_failed',"
                        " dispatch_result='dispatch_failed', error=?, terminal_at=?,"
                        " version=version+1 WHERE profile_id=? AND request_id=?"
                        " AND status='dispatching'",
                        (
                            "dispatch lease expired",
                            int(now),
                            self.store.profile_id,
                            rid,
                        ),
                    )
                    _approval_audit_tx(
                        conn,
                        self.store.profile_id,
                        {"request_id": rid},
                        "dispatch_failed",
                        "dispatch lease expired",
                        now,
                        audit_max=self._approval_audit_max(),
                    )
                return row, "dispatch_expired"
            return row, "dispatching"
        return row, status

    @staticmethod
    def _request_kind_matches(action_kind: str, request_kind: str) -> bool:
        if action_kind in ("mention_reply", "operator_reply"):
            return request_kind == "reply"
        if action_kind == "like":
            return request_kind == "like"
        if action_kind == "unlike":
            return request_kind in ("unlike", "like")
        return False

    def _backfill_legacy_actions(self) -> int:
        """One-time backfill after a legacy approvals.sqlite3 import."""
        created = 0
        try:
            with self.store.read() as conn:
                imported = conn.execute(
                    "SELECT 1 FROM migration_imports"
                    " WHERE profile_id=? AND source='approvals.sqlite3' LIMIT 1",
                    (self.store.profile_id,),
                ).fetchone()
                migrated = conn.execute(
                    "SELECT value FROM meta WHERE profile_id=?"
                    " AND key='outbound_migration_backfill' LIMIT 1",
                    (self.store.profile_id,),
                ).fetchone()
                if imported is None and migrated is None:
                    return 0
                marker = conn.execute(
                    "SELECT value FROM meta WHERE profile_id=? AND key='outbound_legacy_backfill_v1'",
                    (self.store.profile_id,),
                ).fetchone()
                if marker is not None:
                    return 0
                preflight_rows = [
                    dict(row)
                    for row in conn.execute(
                        "SELECT * FROM approval_requests"
                        " WHERE profile_id=? AND status='approved'"
                        " AND kind IN ('reply','like') ORDER BY id ASC",
                        (self.store.profile_id,),
                    ).fetchall()
                ]
        except Exception:  # noqa: BLE001 - missing table on older schema
            return 0
        stamp = self._fresh_now()
        dispatch_ttl = self._dispatch_ttl_seconds()
        # Account resolution may touch the store cache and network; resolve all
        # needed accounts once, outside any write transaction.
        resolved_default = None
        account_ids = {}
        for row in preflight_rows:
            rid = str(row.get("request_id") or "")
            if not rid:
                continue
            decided_at = int(row.get("decided_at") or row.get("expires_at") or stamp)
            if decided_at + dispatch_ttl <= stamp:
                continue
            summary = _json_load(row.get("summary_json"), {})
            meta = _json_load(row.get("meta_json"), {})
            account_id = str(
                (meta.get("account_id") if isinstance(meta, dict) else "")
                or (summary.get("account_id") if isinstance(summary, dict) else "")
                or ""
            ).strip()
            if not account_id:
                if resolved_default is None:
                    try:
                        resolved_default = str(
                            resolve_account_id(
                                self.profile_home,
                                now=stamp,
                                allow_network=True,
                            )
                            or os.environ.get("XBOT_USER_ID", "")
                            or ""
                        )[:64]
                    except Exception:  # noqa: BLE001 - fail closed to env/empty
                        resolved_default = os.environ.get("XBOT_USER_ID", "")[:64]
                account_id = resolved_default
            account_ids[rid] = account_id[:64]
        with self.store.transaction() as conn:
            marker = conn.execute(
                "SELECT value FROM meta WHERE profile_id=? AND key='outbound_legacy_backfill_v1'",
                (self.store.profile_id,),
            ).fetchone()
            if marker is not None:
                return 0
            rows = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND status='approved'"
                " AND kind IN ('reply','like') ORDER BY id ASC",
                (self.store.profile_id,),
            ).fetchall()
            for row in rows:
                rid = str(row["request_id"] or "")
                if not rid:
                    continue
                decided_at = int(
                    row["decided_at"] or row["expires_at"] or stamp
                )
                if decided_at + dispatch_ttl <= stamp:
                    # Only approved requests still inside their dispatch TTL
                    # are dispatchable; never backfill expired approvals.
                    continue
                if conn.execute(
                    "SELECT 1 FROM outbound_actions WHERE profile_id=? AND request_id=?",
                    (self.store.profile_id, rid),
                ).fetchone():
                    continue
                kind = str(row["kind"] or "")
                tweet_id = str(row["tweet_id"] or "")
                summary = _json_load(row["summary_json"], {})
                meta = _json_load(row["meta_json"], {})
                direct = (
                    kind == "reply"
                    and isinstance(summary, dict)
                    and isinstance(meta, dict)
                    and summary.get("direct_reply") is True
                    and meta.get("direct_reply") is True
                )
                action_kind = "operator_reply" if direct else ("mention_reply" if kind == "reply" else "like")
                account_id = account_ids.get(rid)
                if account_id is None:
                    account_id = str(
                        (meta.get("account_id") if isinstance(meta, dict) else "")
                        or (summary.get("account_id") if isinstance(summary, dict) else "")
                        or os.environ.get("XBOT_USER_ID", "")
                        or ""
                    )[:64]
                author_id = str(row["author_id"] or "")[:128]
                author_username = str(row["author_username"] or "").strip().lower().lstrip("@")[:80]
                conversation_id = str(row["conversation_id"] or tweet_id)[:64]
                override_scope = {}
                if isinstance(summary, dict) and isinstance(summary.get("override_scope"), dict):
                    override_scope = summary.get("override_scope")
                elif isinstance(meta, dict) and isinstance(meta.get("override_scope"), dict):
                    override_scope = meta.get("override_scope")
                scope = {
                    "kind": "outbound",
                    "account_id": account_id,
                    "target_tweet_id": tweet_id,
                    "author_id": author_id,
                    "author_username": author_username,
                    "conversation_id": conversation_id,
                }
                if action_kind in ("mention_reply", "operator_reply"):
                    text = ""
                    if isinstance(meta, dict):
                        text = str(meta.get("reply_text") or "")
                    if not text and isinstance(summary, dict):
                        text = str(summary.get("reply_text") or "")
                    args = {"text": text, "tweet_id": tweet_id}
                else:
                    args = {"tweet_id": tweet_id}
                if action_kind == "like":
                    claim_key = f"like:{account_id}:{tweet_id}"[:200]
                else:
                    claim_key = f"{action_kind}:{rid}:{tweet_id}"[:200]
                on_approve = int(row["decided_at"] or row["created_at"] or stamp)
                try:
                    conn.execute(
                        "INSERT INTO outbound_actions(profile_id, action_id, request_id,"
                        " action_source, action_kind, account_id, claim_key, target_tweet_id,"
                        " author_id, author_username, conversation_id, override_scope_json,"
                        " scope_json, scope_sha256, args_json, args_sha256, state, version,"
                        " created_at, updated_at, resolution_source, resolution_detail)"
                        " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            self.store.profile_id,
                            "oa_" + secrets.token_urlsafe(12),
                            rid,
                            "approval",
                            action_kind,
                            account_id,
                            claim_key,
                            tweet_id,
                            author_id,
                            author_username,
                            conversation_id,
                            _bounded_json(override_scope),
                            _bounded_json(scope),
                            canonical_sha256(scope),
                            _bounded_json(args),
                            canonical_sha256(args),
                            "approved",
                            0,
                            on_approve,
                            stamp,
                            "legacy_backfill",
                            "requires exact args/account rebind before dispatch",
                        ),
                    )
                    created += 1
                except Exception:  # noqa: BLE001 - duplicate race
                    continue
            conn.execute(
                "INSERT OR REPLACE INTO meta(profile_id, key, value) VALUES(?,?,?)",
                (self.store.profile_id, "outbound_legacy_backfill_v1", "1"),
            )
        return created

    def _decode(self, row):
        return _decode_action(row)

    def _get_row(self, conn, action_id):
        return conn.execute(
            "SELECT * FROM outbound_actions WHERE profile_id=? AND action_id=?",
            (self.store.profile_id, str(action_id or "")),
        ).fetchone()

    def _new_action_id(self) -> str:
        return "oa_" + secrets.token_urlsafe(12)

    def _validate_scope_binding(self, scope, action_fields) -> str:
        if not isinstance(scope, dict):
            return "scope must be an object"
        if scope.get("account_id") is not None and str(scope.get("account_id")) != str(action_fields.get("account_id") or ""):
            return "scope account mismatch"
        if scope.get("target_tweet_id") is not None and str(scope.get("target_tweet_id")) != str(action_fields.get("target_tweet_id") or ""):
            return "scope target mismatch"
        if scope.get("author_id") is not None and str(scope.get("author_id")) != str(action_fields.get("author_id") or ""):
            return "scope author mismatch"
        if scope.get("conversation_id") is not None and str(scope.get("conversation_id")) != str(action_fields.get("conversation_id") or ""):
            return "scope conversation mismatch"
        rid = action_fields.get("request_id")
        if rid is not None and scope.get("request_id") is not None and str(scope.get("request_id")) != str(rid):
            return "scope request mismatch"
        return ""

    # ── creation and reads ──────────────────────────────────────────────────
    def create_action(
        self,
        *,
        action_kind,
        action_source=None,
        request_id=None,
        account_id="",
        claim_key="",
        target_tweet_id="",
        author_id="",
        author_username="",
        conversation_id="",
        override_scope=None,
        scope=None,
        args=None,
        allow_dispatching=False,
        now=None,
    ) -> dict:
        now = self._fresh_now()
        kind = str(action_kind or "").strip().lower()
        if kind not in ACTION_KINDS:
            raise OutboundError("invalid action_kind")
        rid = str(request_id).strip() if request_id not in (None, "") else None
        source = str(action_source or ("approval" if rid else "operator_undo")).strip().lower()
        if source not in ACTION_SOURCES:
            raise OutboundError("invalid action_source")
        if source == "approval" and not rid:
            raise OutboundError("approval action requires request_id")
        if source == "operator_undo" and rid:
            raise OutboundError("operator_undo action must not bind request_id")
        claim_key_s = str(claim_key or "").strip()[:200]
        if not claim_key_s:
            raise OutboundError("claim_key is required")
        target = str(target_tweet_id or "").strip()[:64]
        if not target:
            raise OutboundError("target_tweet_id is required")
        account_s = str(account_id or "").strip()[:64]
        author_id_s = str(author_id or "").strip()[:128]
        author_u = str(author_username or "").strip().lower().lstrip("@")[:80]
        conversation_s = str(conversation_id or target).strip()[:64]
        scope_data_raw = scope if isinstance(scope, dict) else {}
        args_data = args if isinstance(args, dict) else {}
        override_data = override_scope if isinstance(override_scope, dict) else {}
        scope_data = dict(scope_data_raw)
        scoped_rid = scope_data.pop("request_id", None)
        if scoped_rid is not None and rid is not None and str(scoped_rid) != str(rid):
            raise OutboundError("scope request mismatch")
        fields = {
            "request_id": rid,
            "account_id": account_s,
            "target_tweet_id": target,
            "author_id": author_id_s,
            "author_username": author_u,
            "conversation_id": conversation_s,
        }
        scope_sha = canonical_sha256(scope_data)
        args_sha = canonical_sha256(args_data)
        if rid is not None:
            # Expire an approved request outside the insert transaction so the
            # expiration is committed even though creation then fails closed.
            with self.store.transaction() as pre_conn:
                pre_row, pre_state = self._approval_request_state_tx(
                    pre_conn, rid, now, expire=True
                )
            if pre_row is None:
                raise OutboundError("approval request not found in profile")
            if pre_state not in ("approved", "dispatching"):
                raise OutboundError(f"approval request is not dispatchable: {pre_state}")
        with self.store.transaction() as conn:
            request_row = None
            if rid is not None:
                request_row = conn.execute(
                    "SELECT * FROM approval_requests WHERE profile_id=? AND request_id=?",
                    (self.store.profile_id, rid),
                ).fetchone()
                if request_row is None:
                    raise OutboundError("approval request not found in profile")
                if str(request_row["kind"] or "") == "tool":
                    raise OutboundError("tool approval requests never get outbound actions")
                req_status = str(request_row["status"] or "")
                if req_status != "approved" and not (
                    allow_dispatching and req_status == "dispatching"
                ):
                    raise OutboundError("approval request is not approved")
                _req_row, req_state = self._approval_request_state_tx(
                    conn, rid, now, expire=True
                )
                if req_state not in ("approved", "dispatching"):
                    raise OutboundError(f"approval request is not dispatchable: {req_state}")
                if not self._request_kind_matches(kind, str(request_row["kind"] or "")):
                    raise OutboundError("action_kind does not match approval request kind")
            existing_req = None
            if rid is not None:
                existing_req = conn.execute(
                    "SELECT * FROM outbound_actions WHERE profile_id=? AND request_id=?",
                    (self.store.profile_id, rid),
                ).fetchone()
                if existing_req is not None:
                    raise OutboundConflict("request_id already bound to an outbound action")
            placeholders = ",".join("?" for _ in ACTIVE_CLAIM_STATES)
            existing_claim = conn.execute(
                "SELECT * FROM outbound_actions WHERE profile_id=? AND claim_key=?"
                f" AND state IN ({placeholders}) LIMIT 1",
                (self.store.profile_id, claim_key_s, *ACTIVE_CLAIM_STATES),
            ).fetchone()
            if existing_claim is not None:
                same = (
                    str(existing_claim["action_kind"] or "") == kind
                    and str(existing_claim["action_source"] or "") == source
                    and str(existing_claim["account_id"] or "") == account_s
                    and str(existing_claim["target_tweet_id"] or "") == target
                    and str(existing_claim["scope_sha256"] or "") == scope_sha
                    and str(existing_claim["args_sha256"] or "") == args_sha
                    and (rid is None or str(existing_claim["request_id"] or "") == rid)
                )
                if same:
                    item = self._decode(existing_claim)
                    item["created"] = False
                    return item
                raise OutboundConflict("claim_key already used by a different action")
            action_id = self._new_action_id()
            while conn.execute(
                "SELECT 1 FROM outbound_actions WHERE profile_id=? AND action_id=?",
                (self.store.profile_id, action_id),
            ).fetchone():
                action_id = self._new_action_id()
            conn.execute(
                "INSERT INTO outbound_actions(profile_id, action_id, request_id,"
                " action_source, action_kind, account_id, claim_key, target_tweet_id,"
                " author_id, author_username, conversation_id, override_scope_json,"
                " scope_json, scope_sha256, args_json, args_sha256, state, version,"
                " created_at, updated_at)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    self.store.profile_id,
                    action_id,
                    rid,
                    source,
                    kind,
                    account_s,
                    claim_key_s,
                    target,
                    author_id_s,
                    author_u,
                    conversation_s,
                    _bounded_json(override_data),
                    _bounded_json(scope_data),
                    scope_sha,
                    _bounded_json(args_data),
                    args_sha,
                    "approved",
                    0,
                    now,
                    now,
                ),
            )
            row = self._get_row(conn, action_id)
            action = self._decode(row)
            _append_event_tx(
                conn,
                self.store.profile_id,
                action,
                "created",
                "approved",
                detail=f"kind={kind} source={source}",
                now=now,
            )
            action["created"] = True
            return action

    def get_action(self, action_id):
        with self.store.read() as conn:
            return self._decode(self._get_row(conn, action_id))

    def list_actions(self, request_id=None, state=None, limit=500):
        with self.store.read() as conn:
            clauses = ["profile_id=?"]
            params = [self.store.profile_id]
            if request_id is not None:
                clauses.append("request_id=?")
                params.append(str(request_id))
            if state is not None:
                clauses.append("state=?")
                params.append(str(state))
            params.append(max(1, min(int(limit or 500), 2000)))
            rows = conn.execute(
                "SELECT * FROM outbound_actions WHERE "
                + " AND ".join(clauses)
                + " ORDER BY created_at ASC, action_id ASC LIMIT ?",
                tuple(params),
            ).fetchall()
            return [self._decode(row) for row in rows]

    def events(self, action_id):
        with self.store.read() as conn:
            rows = conn.execute(
                "SELECT * FROM outbound_action_events"
                " WHERE profile_id=? AND action_id=? ORDER BY id ASC LIMIT ?",
                (self.store.profile_id, str(action_id or ""), MAX_EVENTS),
            ).fetchall()
            return [_decode_event(row) for row in rows]

    # ── dispatch state machine ───────────────────────────────────────────────
    def claim_dispatch(self, action_id, owner, ttl=None, now=None) -> dict | None:
        now = self._fresh_now()
        owner_s = str(owner or "").strip()[:256]
        if not owner_s:
            return None
        ttl_i = self._lease_ttl() if ttl is None else max(1, int(ttl))
        action = self.get_action(action_id)
        if action is None or action.get("state") != "approved":
            return None
        lease_name = DISPATCH_LEASE_PREFIX + str(action_id)
        try:
            lease = self.store.acquire_lease(
                lease_name, owner_s, ttl_i, now=now
            )
        except Exception as exc:  # noqa: BLE001
            raise OutboundError(f"lease unavailable: {_safe_text(exc)}") from exc
        if lease is None:
            return None
        token = int(lease.fencing_token)
        claimed_ok = False
        try:
            with self.store.transaction() as conn:
                now_tx = self._fresh_now()
                if int(lease.expires_at) <= now_tx:
                    return None
                row = self._get_row(conn, action_id)
                if row is None or str(row["state"] or "") != "approved":
                    return None
                if int(row["version"] or 0) != int(action.get("version") or 0):
                    return None
                rid = row["request_id"]
                req = None
                if rid not in (None, ""):
                    req, req_state = self._approval_request_state_tx(
                        conn, rid, now_tx, expire=True
                    )
                    req_status = str(req["status"] or "") if req is not None else ""
                    if req is None or req_state not in ("approved", "dispatching"):
                        detail = (
                            "approval request missing"
                            if req is None
                            else f"approval request {req_state}"
                        )
                        cur = conn.execute(
                            "UPDATE outbound_actions SET state='failed',"
                            " terminal_at=?, updated_at=?, version=version+1,"
                            " error_class='dispatch_failed', error_detail=?,"
                            " resolution_source='approval_state',"
                            " resolution_detail=?"
                            " WHERE profile_id=? AND action_id=? AND state='approved'"
                            " AND version=? AND write_started_at IS NULL",
                            (
                                now_tx,
                                now_tx,
                                _safe_text(detail, 300),
                                _safe_text(detail, 300),
                                self.store.profile_id,
                                str(action_id),
                                int(row["version"] or 0),
                            ),
                        )
                        if cur.rowcount == 1:
                            updated = self._decode(self._get_row(conn, action_id))
                            self._apply_claim_effects_tx(
                                conn, updated, now_tx, pre_write_failure=True
                            )
                            _append_event_tx(
                                conn,
                                self.store.profile_id,
                                updated,
                                "dispatch_failed",
                                "failed",
                                detail=detail,
                                now=now_tx,
                            )
                        return None
                    if req_status == "dispatching":
                        if str(req["dispatch_owner"] or "") != owner_s:
                            return None
                cur = conn.execute(
                    "UPDATE outbound_actions SET state='dispatching',"
                    " dispatch_claimed_at=?, lease_owner=?, lease_fencing_token=?,"
                    " lease_expires_at=?, version=version+1, updated_at=?"
                    " WHERE profile_id=? AND action_id=? AND state='approved'"
                    " AND version=? AND write_started_at IS NULL",
                    (
                        now_tx,
                        owner_s,
                        token,
                        int(lease.expires_at),
                        now_tx,
                        self.store.profile_id,
                        str(action_id),
                        int(row["version"] or 0),
                    ),
                )
                if cur.rowcount != 1:
                    return None
                if rid not in (None, ""):
                    req_status = str(req["status"] or "") if req is not None else ""
                    if req_status == "approved":
                        conn.execute(
                            "UPDATE approval_requests SET status='dispatching',"
                            " dispatch_claimed_at=?, dispatch_owner=?,"
                            " dispatch_fencing_token=?, version=version+1"
                            " WHERE profile_id=? AND request_id=? AND status='approved'",
                            (
                                now_tx,
                                owner_s[:128],
                                token,
                                self.store.profile_id,
                                str(rid),
                            ),
                        )
                    elif req_status == "dispatching":
                        conn.execute(
                            "UPDATE approval_requests SET dispatch_claimed_at=?,"
                            " dispatch_owner=?, dispatch_fencing_token=?,"
                            " version=version+1 WHERE profile_id=? AND request_id=?"
                            " AND status='dispatching' AND dispatch_owner=?",
                            (
                                now_tx,
                                owner_s[:128],
                                token,
                                self.store.profile_id,
                                str(rid),
                                owner_s[:128],
                            ),
                        )
                updated = self._decode(self._get_row(conn, action_id))
                _append_event_tx(
                    conn,
                    self.store.profile_id,
                    updated,
                    "dispatch_claimed",
                    "dispatching",
                    detail=f"owner={owner_s[:64]} fence={token}",
                    now=now_tx,
                )
                claimed_ok = True
                return updated
        finally:
            if not claimed_ok:
                with contextlib.suppress(Exception):
                    self.store.release_lease(
                        lease_name, owner_s, token, now=self._fresh_now()
                    )

    def fail_prewrite_reply_claim(self, tweet_id, now=None) -> bool:
        """Tombstone an unsent reply claim for this ledger's profile."""
        return fail_prewrite_reply_claim(self.store, tweet_id, now=now)

    def _reject_gate_tx(
        self, conn, row, reason, owner, token, now, *, require_lease=True
    ):
        row_dict = self._decode(row)
        cur = conn.execute(
            "UPDATE outbound_actions SET state='gate_rejected', terminal_at=?,"
            " updated_at=?, version=version+1, error_class='gate_rejected',"
            " error_detail=?, resolution_source='gate', resolution_detail=?"
            " WHERE profile_id=? AND action_id=? AND state='dispatching'"
            " AND version=? AND lease_owner=? AND lease_fencing_token=?"
            " AND write_started_at IS NULL",
            (
                now,
                now,
                _safe_text(reason, 300),
                _safe_text(reason, 300),
                self.store.profile_id,
                str(row_dict["action_id"]),
                int(row["version"] or 0),
                str(owner or ""),
                int(token or 0),
            ),
        )
        if cur.rowcount != 1:
            return None
        updated = self._decode(self._get_row(conn, row_dict["action_id"]))
        self._apply_claim_effects_tx(
            conn, updated, now, pre_write_failure=True
        )
        _update_approval_tx(
            conn,
            self.store.profile_id,
            updated,
            "gate_rejected",
            reason,
            now,
            audit_max=self._approval_audit_max(),
        )
        _append_event_tx(
            conn,
            self.store.profile_id,
            updated,
            "gate_rejected",
            "gate_rejected",
            detail=reason,
            now=now,
        )
        return updated

    def reject_gate(
        self,
        action_id,
        owner=None,
        fencing_token=None,
        version=None,
        reason="",
        now=None,
    ) -> dict | None:
        now = self._fresh_now()
        reason_s = _safe_text(reason or "gate rejected", 300)
        with self.store.transaction() as conn:
            row = self._get_row(conn, action_id)
            if row is None:
                return None
            state = str(row["state"] or "")
            if state == "gate_rejected":
                return self._decode(row) if row["write_started_at"] is None else None
            if state == "dispatching":
                if row["write_started_at"] is not None:
                    return None
                if owner is None or fencing_token is None or version is None:
                    return None
                if (
                    str(row["lease_owner"] or "") != str(owner)
                    or int(row["lease_fencing_token"] or 0) != int(fencing_token)
                    or int(row["version"] or 0) != int(version)
                ):
                    return None
                if not self.store.lease_valid(
                    DISPATCH_LEASE_PREFIX + str(action_id),
                    str(owner),
                    int(fencing_token),
                    now=now,
                ):
                    return None
                updated = self._reject_gate_tx(
                    conn, row, reason_s, owner, fencing_token, now
                )
                return updated
            if state == "approved" and owner is None:
                cur = conn.execute(
                    "UPDATE outbound_actions SET state='gate_rejected', terminal_at=?,"
                    " updated_at=?, version=version+1, error_class='gate_rejected',"
                    " error_detail=?, resolution_source='gate', resolution_detail=?"
                    " WHERE profile_id=? AND action_id=? AND state='approved'"
                    " AND version=?",
                    (
                        now,
                        now,
                        reason_s,
                        reason_s,
                        self.store.profile_id,
                        str(action_id),
                        int(row["version"] or 0),
                    ),
                )
                if cur.rowcount != 1:
                    return None
                updated = self._decode(self._get_row(conn, action_id))
                self._apply_claim_effects_tx(
                    conn, updated, now, pre_write_failure=True
                )
                _update_approval_tx(
                    conn,
                    self.store.profile_id,
                    updated,
                    "gate_rejected",
                    reason_s,
                    now,
                    audit_max=self._approval_audit_max(),
                )
                _append_event_tx(
                    conn,
                    self.store.profile_id,
                    updated,
                    "gate_rejected",
                    "gate_rejected",
                    detail=reason_s,
                    now=now,
                )
                return updated
            return None

    def _dispatch_lease_valid_tx(self, conn, action_row, owner, token, now) -> bool:
        if (
            str(action_row["lease_owner"] or "") != str(owner or "")
            or int(action_row["lease_fencing_token"] or 0) != int(token or 0)
        ):
            return False
        if (
            action_row["lease_expires_at"] is None
            or int(action_row["lease_expires_at"]) <= int(now)
        ):
            return False
        lease = conn.execute(
            "SELECT owner, fencing_token, expires_at FROM leases"
            " WHERE profile_id=? AND lease_name=?",
            (
                self.store.profile_id,
                DISPATCH_LEASE_PREFIX + str(action_row["action_id"]),
            ),
        ).fetchone()
        return bool(
            lease is not None
            and str(lease["owner"]) == str(owner or "")
            and int(lease["fencing_token"]) == int(token or 0)
            and int(lease["expires_at"]) > int(now)
        )

    def _renew_dispatch_lease(self, action_id, owner, token, ttl=None):
        """Extend the dispatch lease/fence across pre-write gates."""
        now = self._fresh_now()
        ttl_i = self._lease_ttl() if ttl is None else max(1, int(ttl))
        try:
            token_i = int(token)
        except (TypeError, ValueError):
            return None
        lease = self.store.renew_lease(
            DISPATCH_LEASE_PREFIX + str(action_id),
            str(owner or ""),
            token_i,
            ttl_i,
            now=now,
        )
        if lease is None:
            return None
        with self.store.transaction() as conn:
            cur = conn.execute(
                "UPDATE outbound_actions SET lease_expires_at=?, updated_at=?"
                " WHERE profile_id=? AND action_id=? AND state='dispatching'"
                " AND lease_owner=? AND lease_fencing_token=?"
                " AND write_started_at IS NULL",
                (
                    int(lease.expires_at),
                    self._fresh_now(),
                    self.store.profile_id,
                    str(action_id),
                    str(owner or ""),
                    token_i,
                ),
            )
            if cur.rowcount != 1:
                return None
        return lease

    @staticmethod
    def _gate_result(result):
        if result is True:
            return True, ""
        if result is False or result is None:
            return False, "gate rejected"
        if isinstance(result, dict):
            if result.get("ok") is True:
                return True, ""
            reason = str(
                result.get("reason")
                or result.get("error")
                or result.get("detail")
                or "gate rejected"
            )
            return False, reason
        if isinstance(result, str):
            return False, result
        return False, "gate rejected"

    def bind_args_and_begin_write(
        self,
        action_id,
        owner,
        fencing_token,
        version,
        *,
        scope=None,
        args=None,
        account_id=None,
        gate_revalidator=None,
        now=None,
    ) -> dict | None:
        now = self._fresh_now()
        try:
            token_i = int(fencing_token)
            version_i = int(version)
        except (TypeError, ValueError):
            return None
        owner_s = str(owner or "").strip()[:256]
        with self.store.read() as conn:
            row = self._get_row(conn, action_id)
            if row is None:
                return None
            if str(row["state"] or "") != "dispatching":
                return None
            if int(row["version"] or 0) != version_i:
                return None
            if (
                str(row["lease_owner"] or "") != owner_s
                or int(row["lease_fencing_token"] or 0) != token_i
            ):
                return None
            if not self._dispatch_lease_valid_tx(conn, row, owner_s, token_i, now):
                return None
            action = self._decode(row)
        # Validate exact bindings before running gates.
        scope_data = scope if isinstance(scope, dict) else action.get("scope")
        args_data = args if isinstance(args, dict) else action.get("args")
        if not isinstance(scope_data, dict) or (
            scope_identity_sha256(scope_data)
            != scope_identity_sha256(action.get("scope"))
        ):
            return self._reject_bound(action_id, owner_s, token_i, version_i, "scope hash mismatch", now)
        if not isinstance(args_data, dict) or canonical_sha256(args_data) != str(action.get("args_sha256") or ""):
            return self._reject_bound(action_id, owner_s, token_i, version_i, "args hash mismatch", now)
        if account_id is not None and str(account_id) != str(action.get("account_id") or ""):
            return self._reject_bound(action_id, owner_s, token_i, version_i, "account binding mismatch", now)
        scope_reason = self._validate_scope_binding(scope_data, action)
        if scope_reason:
            return self._reject_bound(action_id, owner_s, token_i, version_i, scope_reason, now)
        if str(action.get("resolution_source") or "") == "legacy_backfill":
            return self._reject_bound(
                action_id,
                owner_s,
                token_i,
                version_i,
                "legacy backfill requires exact args/account rebind",
                now,
            )
        if not str(action.get("account_id") or "").strip():
            return self._reject_bound(
                action_id, owner_s, token_i, version_i, "account binding missing", now
            )
        kind = str(action.get("action_kind") or "")
        target_id = str(action.get("target_tweet_id") or "")
        if str(args_data.get("tweet_id") or "") != target_id:
            return self._reject_bound(
                action_id, owner_s, token_i, version_i, "target binding mismatch", now
            )
        if kind in ("mention_reply", "operator_reply"):
            text = args_data.get("text")
            if not isinstance(text, str) or not text.strip():
                return self._reject_bound(
                    action_id,
                    owner_s,
                    token_i,
                    version_i,
                    "reply text binding missing",
                    now,
                )
        # Renew the dispatch lease before and after the pre-write gate so a
        # slow but valid gate remains fenced while an expired lease cannot write.
        if self._renew_dispatch_lease(action_id, owner_s, token_i) is None:
            return None
        # Run the immediate pre-write gate outside the write transaction.
        if not callable(gate_revalidator):
            return self._reject_bound(
                action_id,
                owner_s,
                token_i,
                version_i,
                "gate revalidator unavailable",
                now,
            )
        renew_token = _GATE_LEASE_RENEW_HOOK.set(
            lambda: self._renew_dispatch_lease(action_id, owner_s, token_i)
        )
        try:
            try:
                gate_result = gate_revalidator(action)
            except Exception as exc:  # noqa: BLE001 - fail closed
                return self._reject_bound(
                    action_id,
                    owner_s,
                    token_i,
                    version_i,
                    f"gate revalidator error: {_safe_text(exc, 200)}",
                    now,
                )
        finally:
            _GATE_LEASE_RENEW_HOOK.reset(renew_token)
        ok, reason = self._gate_result(gate_result)
        if not ok:
            if isinstance(gate_result, dict) and gate_result.get("retryable") is True:
                deferred = self.defer_prewrite_dispatch(
                    action_id,
                    owner_s,
                    token_i,
                    version_i,
                    error=reason or "pre-send transient failure",
                    attempts=int(gate_result.get("attempts") or 0),
                    now=self._fresh_now(),
                )
                if deferred is not None:
                    deferred["pre_send_attempts"] = int(
                        gate_result.get("attempts") or 0
                    )
                    return deferred
            return self._reject_bound(
                action_id, owner_s, token_i, version_i, reason or "gate rejected", now
            )
        if self._renew_dispatch_lease(action_id, owner_s, token_i) is None:
            return None
        with self.store.transaction() as conn:
            now_tx = self._fresh_now()
            row = self._get_row(conn, action_id)
            if row is None:
                return None
            if (
                str(row["state"] or "") != "dispatching"
                or int(row["version"] or 0) != version_i
                or str(row["lease_owner"] or "") != owner_s
                or int(row["lease_fencing_token"] or 0) != token_i
            ):
                return None
            if not self._dispatch_lease_valid_tx(conn, row, owner_s, token_i, now_tx):
                return None
            if (
                str(row["args_sha256"] or "") != canonical_sha256(args_data)
                or scope_identity_sha256(scope_data)
                != scope_identity_sha256(action.get("scope"))
                or int(row["writer_fencing_token"] or 0) != 0
            ):
                return None
            rid = row["request_id"]
            if rid not in (None, ""):
                req_row, req_state = self._approval_request_state_tx(
                    conn, rid, now_tx, expire=True
                )
                if req_row is None or req_state not in ("approved", "dispatching"):
                    detail = (
                        "approval request missing"
                        if req_row is None
                        else f"approval request {req_state}"
                    )
                    cur = conn.execute(
                        "UPDATE outbound_actions SET state='failed',"
                        " terminal_at=?, updated_at=?, version=version+1,"
                        " error_class='dispatch_failed', error_detail=?,"
                        " resolution_source='approval_state',"
                        " resolution_detail=?"
                        " WHERE profile_id=? AND action_id=? AND state='dispatching'"
                        " AND version=? AND lease_owner=? AND lease_fencing_token=?"
                        " AND write_started_at IS NULL",
                        (
                            now_tx,
                            now_tx,
                            _safe_text(detail, 300),
                            _safe_text(detail, 300),
                            self.store.profile_id,
                            str(action_id),
                            version_i,
                            owner_s,
                            token_i,
                        ),
                    )
                    if cur.rowcount == 1:
                        updated = self._decode(self._get_row(conn, action_id))
                        self._apply_claim_effects_tx(
                            conn, updated, now_tx, pre_write_failure=True
                        )
                        _append_event_tx(
                            conn,
                            self.store.profile_id,
                            updated,
                            "dispatch_failed",
                            "failed",
                            detail=detail,
                            now=now_tx,
                        )
                        return updated
                    return None
            writer_token = self.store.next_seq(conn, "outbound_writer_fence")
            prev = int(row["writer_fencing_token"] or 0)
            if writer_token <= prev:
                writer_token = prev + 1
                self.store.set_seq_at_least(conn, "outbound_writer_fence", writer_token)
            cur = conn.execute(
                "UPDATE outbound_actions SET write_started_at=?,"
                " writer_fencing_token=?, args_json=?, args_sha256=?,"
                " scope_json=?, scope_sha256=?, updated_at=?,"
                " resolution_source=CASE"
                " WHEN resolution_source IN ('pre_send_deferred','pre_send_exhausted')"
                " THEN '' ELSE resolution_source END,"
                " resolution_detail=CASE"
                " WHEN resolution_source IN ('pre_send_deferred','pre_send_exhausted')"
                " THEN '' ELSE resolution_detail END,"
                " error_class=CASE"
                " WHEN resolution_source IN ('pre_send_deferred','pre_send_exhausted')"
                " THEN '' ELSE error_class END,"
                " error_detail=CASE"
                " WHEN resolution_source IN ('pre_send_deferred','pre_send_exhausted')"
                " THEN '' ELSE error_detail END"
                " WHERE profile_id=? AND action_id=? AND state='dispatching'"
                " AND version=? AND lease_owner=? AND lease_fencing_token=?"
                " AND write_started_at IS NULL",
                (
                    now_tx,
                    writer_token,
                    _bounded_json(args_data),
                    canonical_sha256(args_data),
                    _bounded_json(scope_data),
                    canonical_sha256(scope_data),
                    now_tx,
                    self.store.profile_id,
                    str(action_id),
                    version_i,
                    owner_s,
                    token_i,
                ),
            )
            if cur.rowcount != 1:
                return None
            updated = self._decode(self._get_row(conn, action_id))
            _append_event_tx(
                conn,
                self.store.profile_id,
                updated,
                "write_started",
                "dispatching",
                detail=f"owner={owner_s[:64]} writer_fence={writer_token}",
                now=now_tx,
            )
            return updated

    def abort_prewrite_gate(
        self,
        action_id,
        owner,
        fencing_token,
        version,
        reason="",
        now=None,
    ) -> dict | None:
        """Terminalize a bound-but-not-written action as gate_rejected safely.

        Used when a pre-POST generation/allowlist fence changes after
        bind_args_and_begin_write set write_started_at but before any X call.
        """
        now_i = self._fresh_now() if now is None else int(now)
        reason_s = _safe_text(reason or "pre-write gate rejected", 300)
        owner_s = str(owner or "").strip()[:256]
        try:
            token_i = int(fencing_token)
            version_i = int(version)
        except (TypeError, ValueError):
            return None
        with self.store.transaction() as conn:
            row = self._get_row(conn, action_id)
            if row is None:
                return None
            state = str(row["state"] or "")
            if state == "gate_rejected":
                return self._decode(row)
            if state != "dispatching":
                return None
            if (
                str(row["lease_owner"] or "") != owner_s
                or int(row["lease_fencing_token"] or 0) != token_i
                or int(row["version"] or 0) != version_i
                or row["write_started_at"] is None
            ):
                return None
            if not self._dispatch_lease_valid_tx(conn, row, owner_s, token_i, now_i):
                return None
            cur = conn.execute(
                "UPDATE outbound_actions SET state='gate_rejected', terminal_at=?,"
                " updated_at=?, version=version+1, error_class='gate_rejected',"
                " error_detail=?, resolution_source='gate', resolution_detail=?,"
                " write_started_at=NULL, writer_fencing_token=0"
                " WHERE profile_id=? AND action_id=? AND state='dispatching'"
                " AND version=? AND lease_owner=? AND lease_fencing_token=?"
                " AND write_started_at IS NOT NULL",
                (
                    now_i,
                    now_i,
                    reason_s,
                    reason_s,
                    self.store.profile_id,
                    str(action_id),
                    version_i,
                    owner_s,
                    token_i,
                ),
            )
            if cur.rowcount != 1:
                return None
            updated = self._decode(self._get_row(conn, action_id))
            self._apply_claim_effects_tx(
                conn, updated, now_i, pre_write_failure=True
            )
            _update_approval_tx(
                conn,
                self.store.profile_id,
                updated,
                "gate_rejected",
                reason_s,
                now_i,
                audit_max=self._approval_audit_max(),
            )
            _append_event_tx(
                conn,
                self.store.profile_id,
                updated,
                "gate_rejected",
                "gate_rejected",
                detail=reason_s,
                now=now_i,
            )
            return updated

    def _reject_bound(self, action_id, owner, token, version, reason, now):
        now = self._fresh_now()
        with self.store.transaction() as conn:
            row = self._get_row(conn, action_id)
            if row is None:
                return None
            if (
                str(row["state"] or "") != "dispatching"
                or int(row["version"] or 0) != int(version)
                or str(row["lease_owner"] or "") != str(owner)
                or int(row["lease_fencing_token"] or 0) != int(token)
            ):
                return None
            if not self._dispatch_lease_valid_tx(conn, row, owner, token, now):
                return None
            updated = self._reject_gate_tx(conn, row, reason, owner, token, now)
            return updated

    def complete_write(
        self,
        action_id,
        owner,
        fencing_token,
        version,
        result,
        now=None,
    ) -> dict | None:
        now = self._fresh_now()
        try:
            token_i = int(fencing_token)
            version_i = int(version)
        except (TypeError, ValueError):
            return None
        owner_s = str(owner or "").strip()[:256]
        with self.store.read() as conn:
            row = self._get_row(conn, action_id)
            if row is None or str(row["state"] or "") != "dispatching":
                return None
            if int(row["version"] or 0) != version_i:
                return None
            if str(row["lease_owner"] or "") != owner_s:
                return None
            lease_token = int(row["lease_fencing_token"] or 0)
            writer_token = row["writer_fencing_token"]
            if writer_token is None:
                return None
            if int(writer_token) != token_i and lease_token != token_i:
                return None
            if not self._dispatch_lease_valid_tx(conn, row, owner_s, lease_token, now):
                return None
            action = self._decode(row)
        classified = classify_write_result(result, action_kind=action.get("action_kind"))
        state = classified["state"]
        pre_write = action.get("write_started_at") is None
        pre_send_failure = pre_write or classified.get("after_send") is False
        if pre_send_failure and state != "posted":
            state = "failed"
            classified["error_class"] = classified.get("error_class") or "write_not_started"
        approval_status = _approval_status_for(state, pre_write=pre_send_failure)
        with self.store.transaction() as conn:
            now_tx = self._fresh_now()
            row = self._get_row(conn, action_id)
            if row is None:
                return None
            lease_token_tx = int(row["lease_fencing_token"] or 0)
            if (
                str(row["state"] or "") != "dispatching"
                or int(row["version"] or 0) != version_i
                or str(row["lease_owner"] or "") != owner_s
                or row["writer_fencing_token"] is None
                or (
                    int(row["writer_fencing_token"]) != token_i
                    and lease_token_tx != token_i
                )
            ):
                return None
            if not self._dispatch_lease_valid_tx(
                conn, row, owner_s, lease_token_tx, now_tx
            ):
                return None
            post_id = str(classified.get("post_id") or "")
            cur = conn.execute(
                "UPDATE outbound_actions SET state=?, version=version+1,"
                " updated_at=?, terminal_at=?, post_id=?, x_request_id=?,"
                " http_status=?, error_class=?, error_detail=?, retry_after=?,"
                " resolution_source='write_result', resolution_detail=?"
                " WHERE profile_id=? AND action_id=? AND state='dispatching'"
                " AND version=? AND lease_owner=? AND lease_fencing_token=?"
                " AND writer_fencing_token=?",
                (
                    state,
                    now_tx,
                    None if state in ("dispatching", "approved") else now_tx,
                    post_id[:64],
                    str(classified.get("x_request_id") or "")[:128],
                    classified.get("http_status"),
                    str(classified.get("error_class") or "")[:64],
                    _safe_text(classified.get("error_detail") or "", 500),
                    classified.get("retry_after"),
                    _safe_text(
                        f"state={state} error={classified.get('error_class') or ''} "
                        f"reason_code={classified.get('reason_code') or ''} "
                        f"status={classified.get('http_status')} "
                        f"pre_send_failure={pre_send_failure} "
                        f"x_request_id={classified.get('x_request_id') or ''}",
                        300,
                    ),
                    self.store.profile_id,
                    str(action_id),
                    version_i,
                    owner_s,
                    lease_token_tx,
                    int(row["writer_fencing_token"]),
                ),
            )
            if cur.rowcount != 1:
                return None
            updated = self._decode(self._get_row(conn, action_id))
            _update_approval_tx(
                conn,
                self.store.profile_id,
                updated,
                approval_status,
                updated.get("error_detail") or "",
                now_tx,
                audit_max=self._approval_audit_max(),
            )
            self._apply_claim_effects_tx(
                conn, updated, now_tx, pre_write_failure=pre_send_failure
            )
            detail = (
                f"state={state} error_class={updated.get('error_class') or ''} "
                f"http_status={updated.get('http_status')} "
                f"x_request_id={updated.get('x_request_id') or ''} "
                f"retry_after={updated.get('retry_after')} "
                f"post_id={updated.get('post_id') or ''} "
                f"error={updated.get('error_detail') or ''}"
            )
            _append_event_tx(
                conn,
                self.store.profile_id,
                updated,
                "write_completed",
                state,
                detail=detail,
                now=now_tx,
            )
            return updated

    def defer_prewrite_dispatch(
        self,
        action_id,
        owner,
        fencing_token,
        version,
        *,
        error="",
        attempts=0,
        now=None,
    ) -> dict | None:
        """Defer a bound pre-write action/request on transient read failure.

        Only valid before ``write_started_at`` / ``writer_fencing_token`` is
        stamped and while the dispatch lease is live. Atomically returns the
        outbound action and bound approval request to ``approved`` for a
        bounded retry (bounded by approval retry attempts + dispatch TTL),
        releasing the unsent mention reply claim and counters; once attempts
        or TTL are exhausted it terminalizes pre-write as failed/dispatch_failed
        and tombstones the claim. Never valid after any X write attempt.
        """
        now_i = self._fresh_now() if now is None else int(now)
        try:
            token_i = int(fencing_token)
            version_i = int(version)
        except (TypeError, ValueError):
            return None
        owner_s = str(owner or "").strip()[:256]
        if not owner_s:
            return None
        safe_reason = _safe_text(error or "pre-send transient failure", 300)
        attempt_i = max(0, int(attempts or 0))
        lease_name = DISPATCH_LEASE_PREFIX + str(action_id)
        lease_token_out = 0
        updated = None
        try:
            with self.store.transaction() as conn:
                now_tx = self._fresh_now()
                row = self._get_row(conn, action_id)
                if row is None or str(row["state"] or "") != "dispatching":
                    return None
                lease_token = int(row["lease_fencing_token"] or 0)
                if (
                    int(row["version"] or 0) != version_i
                    or str(row["lease_owner"] or "") != owner_s
                    or token_i != lease_token
                    or row["write_started_at"] is not None
                    or row["writer_fencing_token"] is not None
                ):
                    return None
                if not self._dispatch_lease_valid_tx(
                    conn, row, owner_s, lease_token, now_tx
                ):
                    return None
                rid = str(row["request_id"] or "")
                outcome = "deferred"
                if rid:
                    outcome = xbot_approval.defer_approval_dispatch_tx(
                        conn,
                        self.store,
                        rid,
                        owner=owner_s,
                        error=safe_reason,
                        attempts=attempt_i,
                        now=now_tx,
                        audit_max=self._approval_audit_max(),
                        dispatch_ttl=self._dispatch_ttl_seconds(),
                    )
                    if outcome not in ("deferred", "exhausted"):
                        return None
                detail = (
                    f"pre_send attempts={attempt_i} error={safe_reason}"
                )
                if outcome == "deferred":
                    cur = conn.execute(
                        "UPDATE outbound_actions SET state='approved',"
                        " version=version+1, updated_at=?, terminal_at=NULL,"
                        " dispatch_claimed_at=NULL, lease_owner='',"
                        " lease_fencing_token=NULL, lease_expires_at=NULL,"
                        " write_started_at=NULL, writer_fencing_token=NULL,"
                        " post_id='', x_request_id='', http_status=NULL,"
                        " error_class='', error_detail=?, retry_after=NULL,"
                        " resolution_source='pre_send_deferred',"
                        " resolution_detail=?"
                        " WHERE profile_id=? AND action_id=?"
                        " AND state='dispatching' AND version=?"
                        " AND lease_owner=? AND lease_fencing_token=?"
                        " AND write_started_at IS NULL"
                        " AND writer_fencing_token IS NULL",
                        (
                            now_tx,
                            safe_reason,
                            detail,
                            self.store.profile_id,
                            str(action_id),
                            version_i,
                            owner_s,
                            lease_token,
                        ),
                    )
                    if cur.rowcount != 1:
                        raise _DeferRollback()
                    updated = self._decode(self._get_row(conn, action_id))
                    kind = str(updated.get("action_kind") or "")
                    target = str(updated.get("target_tweet_id") or "")
                    if kind == "mention_reply" and target:
                        claim_row = conn.execute(
                            "SELECT status FROM reply_claims"
                            " WHERE profile_id=? AND tweet_id=?",
                            (self.store.profile_id, target),
                        ).fetchone()
                        if claim_row is not None and str(
                            claim_row["status"] or ""
                        ) in ("reserved", "claimed"):
                            if not self.store.release_claim_tx(
                                conn,
                                target,
                                now=now_tx,
                                allow_send_started=True,
                            ):
                                raise _DeferRollback()
                    _append_event_tx(
                        conn,
                        self.store.profile_id,
                        updated,
                        "dispatch_deferred",
                        "approved",
                        detail=detail,
                        now=now_tx,
                    )
                else:
                    cur = conn.execute(
                        "UPDATE outbound_actions SET state='failed',"
                        " version=version+1, updated_at=?, terminal_at=?,"
                        " dispatch_claimed_at=NULL, lease_owner='',"
                        " lease_fencing_token=NULL, lease_expires_at=NULL,"
                        " post_id='', x_request_id='', http_status=NULL,"
                        " error_class='dispatch_failed', error_detail=?,"
                        " retry_after=NULL, resolution_source='pre_send_exhausted',"
                        " resolution_detail=?"
                        " WHERE profile_id=? AND action_id=?"
                        " AND state='dispatching' AND version=?"
                        " AND lease_owner=? AND lease_fencing_token=?"
                        " AND write_started_at IS NULL"
                        " AND writer_fencing_token IS NULL",
                        (
                            now_tx,
                            now_tx,
                            safe_reason,
                            detail,
                            self.store.profile_id,
                            str(action_id),
                            version_i,
                            owner_s,
                            lease_token,
                        ),
                    )
                    if cur.rowcount != 1:
                        raise _DeferRollback()
                    updated = self._decode(self._get_row(conn, action_id))
                    self._apply_claim_effects_tx(
                        conn, updated, now_tx, pre_write_failure=True
                    )
                    _append_event_tx(
                        conn,
                        self.store.profile_id,
                        updated,
                        "pre_send_exhausted",
                        "failed",
                        detail=detail,
                        now=now_tx,
                    )
                lease_token_out = lease_token
        except _DeferRollback:
            return None
        if updated is None:
            return None
        with contextlib.suppress(Exception):
            self.store.release_lease(
                lease_name, owner_s, lease_token_out, now=self._fresh_now()
            )
        return updated

    def revert_prewrite_dispatch(
        self,
        action_id,
        owner,
        fencing_token,
        version,
        *,
        error="",
        now=None,
    ) -> dict | None:
        """Return a typed pre-send transient failure to approved for retry.

        Only valid while the dispatch lease is live and before any post id or
        write completion was recorded. Generic ``complete_write`` behavior is
        unchanged; callers use this only when the adapter reports a no-HTTP
        pre-send failure.
        """
        now = self._fresh_now()
        try:
            token_i = int(fencing_token)
            version_i = int(version)
        except (TypeError, ValueError):
            return None
        owner_s = str(owner or "").strip()[:256]
        if not owner_s:
            return None
        safe_error = _safe_text(error, 300)
        lease_name = ""
        lease_token_out = 0
        with self.store.transaction() as conn:
            now_tx = self._fresh_now()
            row = self._get_row(conn, action_id)
            if row is None or str(row["state"] or "") != "dispatching":
                return None
            lease_token = int(row["lease_fencing_token"] or 0)
            writer_token = row["writer_fencing_token"]
            if (
                int(row["version"] or 0) != version_i
                or str(row["lease_owner"] or "") != owner_s
                or writer_token is None
                or token_i not in (int(writer_token), lease_token)
            ):
                return None
            if not self._dispatch_lease_valid_tx(
                conn, row, owner_s, lease_token, now_tx
            ):
                return None
            if row["write_started_at"] is None:
                return None
            cur = conn.execute(
                "UPDATE outbound_actions SET state='approved', version=version+1,"
                " updated_at=?, terminal_at=NULL, dispatch_claimed_at=NULL,"
                " lease_owner='', lease_fencing_token=NULL, lease_expires_at=NULL,"
                " write_started_at=NULL, writer_fencing_token=NULL, post_id='',"
                " x_request_id='', http_status=NULL, error_class='',"
                " error_detail='', retry_after=NULL,"
                " resolution_source='pre_send_deferred', resolution_detail=?"
                " WHERE profile_id=? AND action_id=? AND state='dispatching'"
                " AND version=? AND lease_owner=? AND lease_fencing_token=?"
                " AND writer_fencing_token=? AND write_started_at IS NOT NULL",
                (
                    now_tx,
                    safe_error,
                    self.store.profile_id,
                    str(action_id),
                    version_i,
                    owner_s,
                    lease_token,
                    int(writer_token),
                ),
            )
            if cur.rowcount != 1:
                return None
            updated = self._decode(self._get_row(conn, action_id))
            _append_event_tx(
                conn,
                self.store.profile_id,
                updated,
                "dispatch_reverted",
                "approved",
                detail=f"pre_send error={safe_error}",
                now=now_tx,
            )
            lease_name = DISPATCH_LEASE_PREFIX + str(action_id)
            lease_token_out = lease_token
        with contextlib.suppress(Exception):
            self.store.release_lease(
                lease_name, owner_s, lease_token_out, now=self._fresh_now()
            )
        return updated

    def _reaction_audit_tx(self, conn, action, audit_action, status, detail="", now=0):
        tweet_id = str(action.get("target_tweet_id") or "")
        if not tweet_id:
            return
        audit_id = self.store.next_seq(conn, "reaction_audit")
        conn.execute(
            "INSERT INTO reaction_audit(profile_id, id, ts, tweet_id, action,"
            " status, actor, detail) VALUES(?,?,?,?,?,?,?,?)",
            (
                self.store.profile_id,
                audit_id,
                int(now),
                tweet_id[:64],
                str(audit_action or "")[:64],
                str(status or "")[:64],
                "",
                _safe_text(detail, 300),
            ),
        )
        limit = self._reaction_audit_max()
        conn.execute(
            "DELETE FROM reaction_audit WHERE profile_id=? AND id NOT IN ("
            "SELECT id FROM reaction_audit WHERE profile_id=?"
            " ORDER BY id DESC LIMIT ?)",
            (self.store.profile_id, self.store.profile_id, limit),
        )

    def _release_reaction_reservation_tx(self, conn, row, action, now):
        """Release a like reservation claimed but never sent to X."""
        tweet_id = str(row["tweet_id"] or "")
        day = str(row["day"] or "") or xbot_store._utc_day(now)
        author = xbot_store._normalize_author(row["author_username"])
        conn.execute(
            "UPDATE reaction_claims SET status='failed', error=?, updated_at=?"
            " WHERE profile_id=? AND tweet_id=? AND status='claimed'",
            (
                _safe_text(action.get("error_detail") or "outbound dispatch failed before write", 300),
                now,
                self.store.profile_id,
                tweet_id,
            ),
        )
        self.store.increment_usage_tx(conn, "like", day, "", -1)
        if author:
            self.store.increment_usage_tx(conn, "like", day, author, -1)
        latest_row = conn.execute(
            "SELECT MAX(claimed_at) AS last FROM reaction_claims"
            " WHERE profile_id=? AND status!='failed'",
            (self.store.profile_id,),
        ).fetchone()
        latest = int((latest_row["last"] if latest_row is not None else 0) or 0)
        self.store.set_cooldown_tx(conn, "like", "", latest)
        self.store.prune_usage_counters(conn, xbot_store._utc_day(now))

    def _apply_claim_effects_tx(self, conn, action, now, *, pre_write_failure=None):
        kind = str(action.get("action_kind") or "")
        state = str(action.get("state") or "")
        tweet_id = str(action.get("target_tweet_id") or "")
        if not tweet_id:
            return
        if kind in ("mention_reply", "operator_reply"):
            row = conn.execute(
                "SELECT * FROM reply_claims WHERE profile_id=? AND tweet_id=?",
                (self.store.profile_id, tweet_id),
            ).fetchone()
            if row is None:
                return
            if state == "posted":
                direct = 1 if kind == "operator_reply" else int(row["direct"] or 0)
                conn.execute(
                    "UPDATE reply_claims SET status='replied', send_started=1,"
                    " reply_id=CASE WHEN ?!='' THEN ? ELSE reply_id END,"
                    " direct=?, updated_at=? WHERE profile_id=? AND tweet_id=?"
                    " AND status NOT IN ('replied','direct_replied')",
                    (
                        str(action.get("post_id") or "")[:64],
                        str(action.get("post_id") or "")[:64],
                        direct,
                        now,
                        self.store.profile_id,
                        tweet_id,
                    ),
                )
            elif state in ("failed", "gate_rejected"):
                if state == "gate_rejected":
                    pre_write_failure = True
                elif pre_write_failure is None:
                    pre_write_failure = action.get("write_started_at") is None
                if pre_write_failure:
                    _tombstone_prewrite_reply_claim_tx(
                        conn, self.store, row, tweet_id, now
                    )
                else:
                    # Post-write definite failures keep the claim reservation and
                    # counters held; only the tombstone status changes so replay
                    # remains impossible without releasing caps/cooldown.
                    conn.execute(
                        "UPDATE reply_claims SET status='failed',"
                        " failed_at=?, updated_at=?"
                        " WHERE profile_id=? AND tweet_id=?"
                        " AND status IN ('reserved','claimed')",
                        (now, now, self.store.profile_id, tweet_id),
                    )
            return
        if kind in ("like", "unlike"):
            row = conn.execute(
                "SELECT * FROM reaction_claims WHERE profile_id=? AND tweet_id=?",
                (self.store.profile_id, tweet_id),
            ).fetchone()
            if pre_write_failure is None:
                pre_write_failure = action.get("write_started_at") is None
            if kind == "like" and state == "posted":
                if row is not None and str(row["status"] or "") == "claimed":
                    args = action.get("args") if isinstance(action.get("args"), dict) else {}
                    window = _int_or_none(args.get("undo_window_seconds"))
                    deadline = now + (window if window is not None else 86400)
                    conn.execute(
                        "UPDATE reaction_claims SET status='posted', posted_at=?,"
                        " undo_deadline=?, error='', updated_at=?"
                        " WHERE profile_id=? AND tweet_id=? AND status='claimed'",
                        (now, deadline, now, self.store.profile_id, tweet_id),
                    )
                    self._reaction_audit_tx(
                        conn, action, "posted", "posted", "outbound_like", now
                    )
                elif row is None:
                    self._reaction_audit_tx(
                        conn, action, "posted", "posted", "outbound_like", now
                    )
            elif kind == "like" and state == "failed":
                if row is not None and str(row["status"] or "") == "claimed":
                    if pre_write_failure:
                        self._release_reaction_reservation_tx(conn, row, action, now)
                    else:
                        conn.execute(
                            "UPDATE reaction_claims SET status='failed', error=?,"
                            " updated_at=? WHERE profile_id=? AND tweet_id=?"
                            " AND status='claimed'",
                            (
                                _safe_text(action.get("error_detail") or "x api failed", 300),
                                now,
                                self.store.profile_id,
                                tweet_id,
                            ),
                        )
                    self._reaction_audit_tx(
                        conn,
                        action,
                        "failed",
                        "failed",
                        action.get("error_detail") or "outbound_like_failed",
                        now,
                    )
                elif row is None:
                    self._reaction_audit_tx(
                        conn, action, "failed", "failed", action.get("error_detail") or "", now
                    )
            elif kind == "like" and state == "unknown":
                self._reaction_audit_tx(
                    conn, action, "unknown", "unknown", action.get("error_detail") or "unknown X outcome", now
                )
            elif kind == "unlike" and state == "posted":
                if row is not None and str(row["status"] or "") == "posted":
                    conn.execute(
                        "UPDATE reaction_claims SET status='undone', error='',"
                        " updated_at=? WHERE profile_id=? AND tweet_id=?"
                        " AND status='posted'",
                        (now, self.store.profile_id, tweet_id),
                    )
                    existing_opt = conn.execute(
                        "SELECT 1 FROM reaction_optouts WHERE profile_id=?"
                        " AND kind='tweet' AND value=?",
                        (self.store.profile_id, tweet_id),
                    ).fetchone()
                    seq = self.store.next_seq(conn, "reaction_optout")
                    if existing_opt is None:
                        conn.execute(
                            "INSERT INTO reaction_optouts(profile_id, kind, value,"
                            " created_at, seq) VALUES(?,?,?,?,?)",
                            (self.store.profile_id, "tweet", tweet_id, now, seq),
                        )
                    else:
                        conn.execute(
                            "UPDATE reaction_optouts SET created_at=?, seq=?"
                            " WHERE profile_id=? AND kind='tweet' AND value=?",
                            (now, seq, self.store.profile_id, tweet_id),
                        )
                    self.store.prune_reaction_optouts(conn, 5000)
                    self._reaction_audit_tx(
                        conn, action, "undone", "undone", "outbound_undo", now
                    )
                elif row is None:
                    self._reaction_audit_tx(
                        conn, action, "undone", "undone", "outbound_undo", now
                    )
            elif kind == "unlike" and state == "failed":
                self._reaction_audit_tx(
                    conn, action, "failed", "failed", action.get("error_detail") or "undo_failed", now
                )
            elif kind == "unlike" and state == "unknown":
                self._reaction_audit_tx(
                    conn, action, "unknown", "unknown", action.get("error_detail") or "unknown X outcome", now
                )

    def dispatch_action(
        self,
        action_id,
        owner,
        *,
        write,
        gate_revalidate=None,
        scope=None,
        args=None,
        account_id=None,
        now=None,
    ) -> dict:
        now = self._fresh_now()
        current = self.get_action(action_id)
        if current is None:
            return {"action_id": str(action_id), "dispatched": False, "state": "missing"}
        if current.get("state") in ("posted", "failed", "unknown", "gate_rejected"):
            result = dict(current)
            result["dispatched"] = False
            return result
        claimed = self.claim_dispatch(action_id, owner, now=now)
        if claimed is None:
            latest = self.get_action(action_id) or current
            result = dict(latest)
            result["dispatched"] = False
            return result
        bind_scope = scope if scope is not None else claimed.get("scope")
        bind_args = args if args is not None else claimed.get("args")
        bind_account = account_id if account_id is not None else claimed.get("account_id")
        bound = self.bind_args_and_begin_write(
            action_id,
            owner,
            claimed["lease_fencing_token"],
            claimed["version"],
            scope=bind_scope,
            args=bind_args,
            account_id=bind_account,
            gate_revalidator=gate_revalidate,
            now=now,
        )
        if bound is None:
            latest = self.get_action(action_id) or claimed
            result = dict(latest)
            result["dispatched"] = False
            return result
        if str(bound.get("state") or "") != "dispatching":
            result = dict(bound)
            result["dispatched"] = False
            return result
        try:
            write_result = write(bound)
        except Exception as exc:  # noqa: BLE001 - unknown after write start
            write_result = exc
        completed = self.complete_write(
            action_id,
            owner,
            bound.get("writer_fencing_token") or claimed["lease_fencing_token"],
            bound["version"],
            write_result,
            now=now,
        )
        if completed is None:
            latest = self.get_action(action_id) or bound
            result = dict(latest)
            result["dispatched"] = False
            return result
        result = dict(completed)
        result["dispatched"] = str(result.get("state") or "") == "posted"
        return result

    def recover_expired(self, now=None) -> list[dict]:
        recovered = []
        with self.store.transaction() as conn:
            now_tx = self._fresh_now()
            approved_rows = conn.execute(
                "SELECT * FROM outbound_actions WHERE profile_id=? AND state='approved'"
                " AND action_source='approval'"
                " ORDER BY created_at ASC, action_id ASC LIMIT 200",
                (self.store.profile_id,),
            ).fetchall()
            for row in approved_rows:
                action = self._decode(row)
                rid = action.get("request_id")
                detail = ""
                if rid in (None, ""):
                    detail = "approval request missing"
                else:
                    req_row, req_state = self._approval_request_state_tx(
                        conn, rid, now_tx, expire=True
                    )
                    if req_row is None:
                        detail = "approval request missing"
                    elif req_state not in ("approved", "dispatching"):
                        detail = f"approval request {req_state}"
                if not detail:
                    continue
                cur = conn.execute(
                    "UPDATE outbound_actions SET state='failed', version=version+1,"
                    " updated_at=?, terminal_at=?, error_class='dispatch_failed',"
                    " error_detail=?, resolution_source='approval_state',"
                    " resolution_detail=?"
                    " WHERE profile_id=? AND action_id=? AND state='approved'"
                    " AND version=? AND write_started_at IS NULL",
                    (
                        now_tx,
                        now_tx,
                        _safe_text(detail, 300),
                        _safe_text(detail, 300),
                        self.store.profile_id,
                        str(action["action_id"]),
                        int(row["version"] or 0),
                    ),
                )
                if cur.rowcount != 1:
                    continue
                updated = self._decode(self._get_row(conn, action["action_id"]))
                self._apply_claim_effects_tx(
                    conn, updated, now_tx, pre_write_failure=True
                )
                _append_event_tx(
                    conn,
                    self.store.profile_id,
                    updated,
                    "recovered",
                    "failed",
                    detail=f"error_class=dispatch_failed detail={detail}",
                    now=now_tx,
                )
                recovered.append(updated)
            rows = conn.execute(
                "SELECT * FROM outbound_actions WHERE profile_id=? AND state='dispatching'"
                " AND (lease_expires_at IS NULL OR lease_expires_at <= ?)"
                " ORDER BY created_at ASC, action_id ASC LIMIT 200",
                (self.store.profile_id, now_tx),
            ).fetchall()
            for row in rows:
                action = self._decode(row)
                # If the generic lease was renewed with a later expiry, respect it.
                lease = conn.execute(
                    "SELECT owner, fencing_token, expires_at FROM leases"
                    " WHERE profile_id=? AND lease_name=?",
                    (
                        self.store.profile_id,
                        DISPATCH_LEASE_PREFIX + str(action["action_id"]),
                    ),
                ).fetchone()
                if (
                    lease is not None
                    and str(lease["owner"]) == str(row["lease_owner"] or "")
                    and int(lease["fencing_token"] or 0) == int(row["lease_fencing_token"] or 0)
                    and int(lease["expires_at"] or 0) > now_tx
                ):
                    continue
                pre_write = action.get("write_started_at") is None
                new_state = "failed" if pre_write else "unknown"
                error_class = (
                    "interrupted_before_write" if pre_write else "interrupted_after_write"
                )
                approval_status = _approval_status_for(new_state, pre_write=pre_write)
                cur = conn.execute(
                    "UPDATE outbound_actions SET state=?, version=version+1,"
                    " updated_at=?, terminal_at=?, error_class=?, error_detail=?,"
                    " resolution_source='lease_recovery', resolution_detail=?"
                    " WHERE profile_id=? AND action_id=? AND state='dispatching'"
                    " AND version=?",
                    (
                        new_state,
                        now_tx,
                        now_tx,
                        error_class,
                        _safe_text("dispatch lease expired", 300),
                        "lease expired; pre-write failed" if pre_write else "lease expired after write start; unknown requires read proof",
                        self.store.profile_id,
                        str(action["action_id"]),
                        int(row["version"] or 0),
                    ),
                )
                if cur.rowcount != 1:
                    continue
                updated = self._decode(self._get_row(conn, action["action_id"]))
                _update_approval_tx(
                    conn,
                    self.store.profile_id,
                    updated,
                    approval_status,
                    "dispatch lease expired",
                    now_tx,
                    audit_max=self._approval_audit_max(),
                )
                self._apply_claim_effects_tx(
                    conn, updated, now_tx, pre_write_failure=pre_write
                )
                _append_event_tx(
                    conn,
                    self.store.profile_id,
                    updated,
                    "recovered",
                    new_state,
                    detail=f"error_class={error_class} approval={approval_status}",
                    now=now_tx,
                )
                recovered.append(updated)
        return recovered

    # ── read-only reconciliation fencing ────────────────────────────────────
    def claim_reconcile(
        self, action_id, owner, ttl=None, now=None
    ) -> dict | None:
        now = self._fresh_now()
        owner_s = str(owner or "").strip()[:256]
        if not owner_s:
            return None
        ttl_i = self._lease_ttl() if ttl is None else max(1, int(ttl))
        action = self.get_action(action_id)
        if action is None or action.get("state") != "unknown":
            return None
        lease_name = RECONCILE_LEASE_PREFIX + str(action_id)
        try:
            lease = self.store.acquire_lease(lease_name, owner_s, ttl_i, now=now)
        except Exception as exc:  # noqa: BLE001
            raise OutboundError(f"reconcile lease unavailable: {_safe_text(exc)}") from exc
        if lease is None:
            return None
        token = int(lease.fencing_token)
        claimed_ok = False
        try:
            with self.store.transaction() as conn:
                now_tx = self._fresh_now()
                if int(lease.expires_at) <= now_tx:
                    return None
                row = self._get_row(conn, action_id)
                if row is None or str(row["state"] or "") != "unknown":
                    return None
                cur = conn.execute(
                    "UPDATE outbound_actions SET reconcile_owner=?,"
                    " reconcile_fencing_token=?, reconcile_expires_at=?,"
                    " reconcile_attempts=reconcile_attempts+1, last_reconcile_at=?,"
                    " updated_at=?, version=version+1"
                    " WHERE profile_id=? AND action_id=? AND state='unknown'"
                    " AND version=?",
                    (
                        owner_s,
                        token,
                        int(lease.expires_at),
                        now_tx,
                        now_tx,
                        self.store.profile_id,
                        str(action_id),
                        int(row["version"] or 0),
                    ),
                )
                if cur.rowcount != 1:
                    return None
                updated = self._decode(self._get_row(conn, action_id))
                _append_event_tx(
                    conn,
                    self.store.profile_id,
                    updated,
                    "reconcile_claimed",
                    "unknown",
                    detail=f"owner={owner_s[:64]} fence={token}",
                    now=now_tx,
                )
                claimed_ok = True
                return updated
        finally:
            if not claimed_ok:
                with contextlib.suppress(Exception):
                    self.store.release_lease(
                        lease_name, owner_s, token, now=self._fresh_now()
                    )

    def _reconcile_lease_valid_tx(self, conn, row, owner, token, now) -> bool:
        if (
            str(row["reconcile_owner"] or "") != str(owner or "")
            or int(row["reconcile_fencing_token"] or 0) != int(token or 0)
        ):
            return False
        if (
            row["reconcile_expires_at"] is None
            or int(row["reconcile_expires_at"]) <= int(now)
        ):
            return False
        lease = conn.execute(
            "SELECT owner, fencing_token, expires_at FROM leases"
            " WHERE profile_id=? AND lease_name=?",
            (
                self.store.profile_id,
                RECONCILE_LEASE_PREFIX + str(row["action_id"]),
            ),
        ).fetchone()
        return bool(
            lease is not None
            and str(lease["owner"]) == str(owner or "")
            and int(lease["fencing_token"]) == int(token or 0)
            and int(lease["expires_at"]) > int(now)
        )

    def resolve_unknown(
        self,
        action_id,
        owner,
        fencing_token,
        proof,
        now=None,
    ) -> dict | None:
        now = self._fresh_now()
        owner_s = str(owner or "").strip()[:256]
        try:
            token_i = int(fencing_token)
        except (TypeError, ValueError):
            return None
        if not isinstance(proof, dict):
            return None
        outcome = str(proof.get("outcome") or "").strip().lower()
        if outcome not in ("posted", "failed"):
            return None
        with self.store.transaction() as conn:
            now_tx = self._fresh_now()
            row = self._get_row(conn, action_id)
            if row is None or str(row["state"] or "") != "unknown":
                return None
            if not self._reconcile_lease_valid_tx(conn, row, owner_s, token_i, now_tx):
                return None
            approval_status = _approval_status_for(outcome)
            post_id = str(proof.get("post_id") or "")[:64] if outcome == "posted" else ""
            reason = str(proof.get("reason") or ("read_proof_posted" if outcome == "posted" else "read_proof_absent"))
            evidence = {
                "outcome": outcome,
                "reason": _safe_text(reason, 200),
                "post_id": post_id,
                "matched_count": _int_or_none(proof.get("matched_count")),
                "source": _safe_text(proof.get("source") or "official_x_read", 80),
            }
            cur = conn.execute(
                "UPDATE outbound_actions SET state=?, version=version+1,"
                " updated_at=?, terminal_at=?, post_id=?,"
                " error_class=CASE WHEN ?='failed' THEN 'reconciled_failed' ELSE error_class END,"
                " error_detail=CASE WHEN ?='failed' THEN ? ELSE error_detail END,"
                " resolution_source=?, resolution_detail=?,"
                " reconcile_evidence_json=?, reconcile_expires_at=?"
                " WHERE profile_id=? AND action_id=? AND state='unknown'"
                " AND version=? AND reconcile_owner=? AND reconcile_fencing_token=?",
                (
                    outcome,
                    now_tx,
                    now_tx,
                    post_id,
                    outcome,
                    outcome,
                    _safe_text(reason, 300),
                    "x_read_proof",
                    _safe_text(reason, 300),
                    _bounded_json(evidence, 2000),
                    None,
                    self.store.profile_id,
                    str(action_id),
                    int(row["version"] or 0),
                    owner_s,
                    token_i,
                ),
            )
            if cur.rowcount != 1:
                return None
            updated = self._decode(self._get_row(conn, action_id))
            _update_approval_tx(
                conn,
                self.store.profile_id,
                updated,
                approval_status,
                updated.get("error_detail") or "",
                now_tx,
                audit_max=self._approval_audit_max(),
            )
            self._apply_claim_effects_tx(conn, updated, now_tx)
            _append_event_tx(
                conn,
                self.store.profile_id,
                updated,
                "reconciled",
                outcome,
                detail=f"outcome={outcome} reason={_safe_text(reason, 120)} post_id={post_id}",
                now=now_tx,
            )
        with contextlib.suppress(Exception):
            self.store.release_lease(
                RECONCILE_LEASE_PREFIX + str(action_id),
                owner_s or "",
                token_i,
                now=self._fresh_now(),
            )
        return updated


    def ensure_action_for_request(
        self,
        request,
        *,
        action_kind,
        account_id="",
        scope=None,
        args=None,
        override_scope=None,
        allow_dispatching=True,
        now=None,
    ):
        """Return (action, created) for an exactly bound approval request.

        Existing active actions are validated against kind/account/scope/args/claim
        key; a stale or mismatched action is rejected rather than reused. Once a
        legacy-backfilled placeholder (empty/unknown reply text or unresolved
        account) is rebound transactionally with the exact final args/account,
        it becomes dispatchable.
        """
        now = self._fresh_now()
        if not isinstance(request, dict):
            raise OutboundError("request is required")
        rid = str(request.get("request_id") or "").strip()
        if not rid:
            raise OutboundError("request_id is required")
        kind = str(action_kind or "").strip().lower()
        if kind not in ACTION_KINDS:
            raise OutboundError("invalid action_kind")
        account_s = str(account_id or "").strip()[:64]
        if not account_s:
            raise OutboundError("bot account id unavailable; refusing outbound action")
        tweet_id = str(request.get("tweet_id") or "").strip()
        if not tweet_id:
            raise OutboundError("target_tweet_id is required")
        author_id = str(request.get("author_id") or "")[:128]
        author_username = str(request.get("author_username") or "").strip().lower().lstrip("@")[:80]
        conversation_id = str(request.get("conversation_id") or tweet_id)[:64]
        summary = request.get("summary") if isinstance(request.get("summary"), dict) else {}
        meta = request.get("meta") if isinstance(request.get("meta"), dict) else {}
        scope_data = dict(scope) if isinstance(scope, dict) else {}
        scope_data.pop("request_id", None)
        if not scope_data:
            scope_data = {
                "kind": "outbound",
                "account_id": account_s,
                "target_tweet_id": tweet_id,
                "author_id": author_id,
                "author_username": author_username,
                "conversation_id": conversation_id,
            }
        scope_reason = self._validate_scope_binding(
            scope_data,
            {
                "request_id": rid,
                "account_id": account_s,
                "target_tweet_id": tweet_id,
                "author_id": author_id,
                "author_username": author_username,
                "conversation_id": conversation_id,
            },
        )
        if scope_reason:
            raise OutboundError(scope_reason)
        if override_scope is None:
            if isinstance(meta.get("override_scope"), dict):
                override_scope = meta.get("override_scope")
            elif isinstance(summary.get("override_scope"), dict):
                override_scope = summary.get("override_scope")
        override_data = override_scope if isinstance(override_scope, dict) else {}
        if args is None:
            if kind in ("mention_reply", "operator_reply"):
                text = ""
                if isinstance(meta, dict):
                    text = str(meta.get("reply_text") or "")
                if not text and isinstance(summary, dict):
                    text = str(summary.get("reply_text") or "")
                args = {"text": text, "tweet_id": tweet_id}
            else:
                args = {"tweet_id": tweet_id}
        if not isinstance(args, dict):
            raise OutboundError("args must be an object")
        args_data = dict(args)
        if str(args_data.get("tweet_id") or "") != tweet_id:
            raise OutboundError("args target mismatch")
        if kind in ("mention_reply", "operator_reply"):
            text = args_data.get("text")
            if not isinstance(text, str) or not text.strip():
                raise OutboundError("reply text is required before dispatch")
        scope_sha = canonical_sha256(scope_data)
        args_sha = canonical_sha256(args_data)
        override_sha = canonical_sha256(override_data)
        if str(request.get("kind") or "") == "like":
            claim_key = f"like:{account_s}:{tweet_id}"
        else:
            claim_key = f"{kind}:{rid}:{tweet_id}"
        with self.store.transaction() as pre_conn:
            pre_req = pre_conn.execute(
                "SELECT status FROM approval_requests WHERE profile_id=? AND request_id=?",
                (self.store.profile_id, rid),
            ).fetchone()
            if pre_req is not None and str(pre_req["status"] or "") in (
                "approved",
                "dispatching",
            ):
                _pre_row, pre_state = self._approval_request_state_tx(
                    pre_conn, rid, now, expire=True
                )
                if pre_state not in ("approved", "dispatching"):
                    raise OutboundError(
                        f"approval request is not dispatchable: {pre_state}"
                    )
        with self.store.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM outbound_actions WHERE profile_id=? AND request_id=?",
                (self.store.profile_id, rid),
            ).fetchone()
            if row is not None:
                action = self._decode(row)
                if str(action.get("action_kind") or "") != kind:
                    raise OutboundError("existing outbound action kind mismatch")
                if (
                    str(action.get("target_tweet_id") or "") != tweet_id
                    or str(action.get("author_id") or "") != author_id
                    or str(action.get("conversation_id") or "") != conversation_id
                ):
                    raise OutboundError("existing outbound action request binding mismatch")
                legacy_placeholder = (
                    str(action.get("resolution_source") or "") == "legacy_backfill"
                    and str(action.get("state") or "") == "approved"
                    and action.get("write_started_at") is None
                    and action.get("lease_fencing_token") is None
                )
                pre_send_deferred = (
                    str(action.get("resolution_source") or "") == "pre_send_deferred"
                    and str(action.get("state") or "") == "approved"
                    and action.get("write_started_at") is None
                    and action.get("lease_fencing_token") is None
                )
                diffs = (
                    str(action.get("account_id") or "") != account_s
                    or scope_identity_sha256(action.get("scope"))
                    != scope_identity_sha256(scope_data)
                    or str(action.get("args_sha256") or "") != args_sha
                    or canonical_sha256(action.get("override_scope") or {}) != override_sha
                    or str(action.get("claim_key") or "") != claim_key
                )
                if diffs:
                    if not legacy_placeholder and not pre_send_deferred:
                        raise OutboundError("existing outbound action binding mismatch")
                    req_row, req_state = self._approval_request_state_tx(
                        conn, rid, now, expire=True
                    )
                    if req_row is None or req_state not in ("approved", "dispatching"):
                        raise OutboundError(f"approval request is not dispatchable: {req_state}")
                    placeholders = ",".join("?" for _ in ACTIVE_CLAIM_STATES)
                    conflict = conn.execute(
                        "SELECT 1 FROM outbound_actions WHERE profile_id=?"
                        " AND claim_key=? AND action_id<>?"
                        f" AND state IN ({placeholders}) LIMIT 1",
                        (
                            self.store.profile_id,
                            claim_key,
                            str(action["action_id"]),
                            *ACTIVE_CLAIM_STATES,
                        ),
                    ).fetchone()
                    if conflict is not None:
                        raise OutboundConflict("claim_key already used by another action")
                    rebind_detail = (
                        "pre_send_deferred rebound with retry final args/account"
                        if pre_send_deferred
                        else "legacy placeholder rebound with exact args/account before dispatch"
                    )
                    cur = conn.execute(
                        "UPDATE outbound_actions SET account_id=?, claim_key=?,"
                        " override_scope_json=?, scope_json=?, scope_sha256=?,"
                        " args_json=?, args_sha256=?, version=version+1,"
                        " updated_at=?, error_class='', error_detail='',"
                        " resolution_source='', resolution_detail=?"
                        " WHERE profile_id=? AND action_id=? AND state='approved'"
                        " AND write_started_at IS NULL"
                        " AND lease_fencing_token IS NULL AND version=?",
                        (
                            account_s,
                            claim_key,
                            _bounded_json(override_data),
                            _bounded_json(scope_data),
                            scope_sha,
                            _bounded_json(args_data),
                            args_sha,
                            now,
                            rebind_detail,
                            self.store.profile_id,
                            str(action["action_id"]),
                            int(row["version"] or 0),
                        ),
                    )
                    if cur.rowcount != 1:
                        raise OutboundError("outbound action changed during rebind")
                    action = self._decode(self._get_row(conn, action["action_id"]))
                    _append_event_tx(
                        conn,
                        self.store.profile_id,
                        action,
                        "rebound",
                        "approved",
                        detail=f"account={account_s[:32]} args_sha256={args_sha[:16]} source={'pre_send_deferred' if pre_send_deferred else 'legacy_backfill'}",
                        now=now,
                    )
                    return action, False
                if legacy_placeholder:
                    req_row, req_state = self._approval_request_state_tx(
                        conn, rid, now, expire=True
                    )
                    if req_row is None or req_state not in ("approved", "dispatching"):
                        raise OutboundError(f"approval request is not dispatchable: {req_state}")
                    cur = conn.execute(
                        "UPDATE outbound_actions SET resolution_source='',"
                        " resolution_detail=?, updated_at=?"
                        " WHERE profile_id=? AND action_id=? AND state='approved'"
                        " AND write_started_at IS NULL AND lease_fencing_token IS NULL"
                        " AND version=?",
                        (
                            "legacy placeholder validated with exact args/account before dispatch",
                            now,
                            self.store.profile_id,
                            str(action["action_id"]),
                            int(row["version"] or 0),
                        ),
                    )
                    if cur.rowcount == 1:
                        action = self._decode(self._get_row(conn, action["action_id"]))
                        _append_event_tx(
                            conn,
                            self.store.profile_id,
                            action,
                            "rebound",
                            "approved",
                            detail="legacy placeholder exact args/account validated",
                            now=now,
                        )
                        return action, False
                    raise OutboundError("outbound action changed during rebind")
                if str(action.get("state") or "") == "approved":
                    req_row, req_state = self._approval_request_state_tx(
                        conn, rid, now, expire=True
                    )
                    if req_row is None or req_state not in ("approved", "dispatching"):
                        raise OutboundError(f"approval request is not dispatchable: {req_state}")
                return action, False
        try:
            action = self.create_action(
                action_kind=kind,
                action_source="approval",
                request_id=rid,
                account_id=account_s,
                claim_key=claim_key,
                target_tweet_id=tweet_id,
                author_id=author_id,
                author_username=author_username,
                conversation_id=conversation_id,
                override_scope=override_data,
                scope=scope_data,
                args=args_data,
                allow_dispatching=bool(allow_dispatching),
                now=now,
            )
            return action, bool(action.get("created", True))
        except OutboundConflict:
            with self.store.read() as conn:
                row = conn.execute(
                    "SELECT * FROM outbound_actions WHERE profile_id=? AND request_id=?",
                    (self.store.profile_id, rid),
                ).fetchone()
                existing = self._decode(row)
            if existing is not None:
                if existing.get("state") != "approved":
                    raise OutboundError("existing outbound action binding mismatch")
                raise
            raise

    def _complete_approved_external_result(
        self, action_id, version, status_s, safe_error, now_tx
    ):
        with self.store.transaction() as conn:
            now_tx = self._fresh_now()
            row = self._get_row(conn, action_id)
            if (
                row is None
                or str(row["state"] or "") != "approved"
                or str(row["resolution_source"] or "") != "pre_send_deferred"
                or row["write_started_at"] is not None
            ):
                return None
            try:
                version_i = int(version)
            except (TypeError, ValueError):
                return None
            if int(row["version"] or 0) != version_i:
                return None
            if status_s == "gate_rejected":
                next_state = "gate_rejected"
                approval_status = "gate_rejected"
                error_class = "gate_rejected"
                event_name = "gate_rejected"
            elif status_s in ("dispatch_failed", "post_failed", "failed"):
                next_state = "failed"
                approval_status = "dispatch_failed"
                error_class = "dispatch_failed"
                event_name = "dispatch_failed"
            else:
                return None
            detail = safe_error or (
                "gate rejected" if status_s == "gate_rejected" else "dispatch failed"
            )
            cur = conn.execute(
                "UPDATE outbound_actions SET state=?, version=version+1,"
                " updated_at=?, terminal_at=?, error_class=?, error_detail=?,"
                " resolution_source='external_result', resolution_detail=?"
                " WHERE profile_id=? AND action_id=? AND state='approved'"
                " AND resolution_source='pre_send_deferred'"
                " AND write_started_at IS NULL AND version=?",
                (
                    next_state,
                    now_tx,
                    now_tx,
                    error_class,
                    detail,
                    _safe_text(f"status={status_s} write_started=False", 200),
                    self.store.profile_id,
                    str(action_id),
                    version_i,
                ),
            )
            if cur.rowcount != 1:
                return None
            updated = self._decode(self._get_row(conn, action_id))
            self._apply_claim_effects_tx(
                conn, updated, now_tx, pre_write_failure=True
            )
            _update_approval_tx(
                conn,
                self.store.profile_id,
                updated,
                approval_status,
                detail,
                now_tx,
                audit_max=self._approval_audit_max(),
            )
            _append_event_tx(
                conn,
                self.store.profile_id,
                updated,
                event_name,
                next_state,
                detail=detail,
                now=now_tx,
            )
            return updated

    def complete_external_result(
        self,
        action_id,
        owner,
        fencing_token,
        version,
        status,
        error="",
        post_id="",
        now=None,
    ) -> dict | None:
        """Record a trusted in-process result with pre/post-write semantics."""
        now = self._fresh_now()
        status_s = str(status or "").strip().lower()
        with self.store.read() as pre_conn:
            pre_row = self._get_row(pre_conn, action_id)
        if pre_row is None:
            return None
        if str(pre_row["state"] or "") == "approved":
            return self._complete_approved_external_result(
                action_id,
                version,
                status_s,
                _safe_text(error, 300),
                self._fresh_now(),
            )
        try:
            token_i = int(fencing_token)
            version_i = int(version)
        except (TypeError, ValueError):
            return None
        owner_s = str(owner or "").strip()[:256]
        with self.store.transaction() as conn:
            now_tx = self._fresh_now()
            row = self._get_row(conn, action_id)
            if row is None or str(row["state"] or "") != "dispatching":
                return None
            if (
                int(row["version"] or 0) != version_i
                or str(row["lease_owner"] or "") != owner_s
                or int(row["lease_fencing_token"] or 0) != token_i
            ):
                return None
            if not self._dispatch_lease_valid_tx(conn, row, owner_s, token_i, now_tx):
                return None
            write_started = row["write_started_at"] is not None
            safe_error = _safe_text(error, 300)
            if status_s == "gate_rejected":
                if write_started:
                    return None
                updated = self._reject_gate_tx(
                    conn, row, safe_error or "gate rejected", owner_s, token_i, now_tx
                )
                return updated
            mapping = {
                "dispatched": "posted",
                "dispatched_record_error": "posted",
                "posted": "posted",
                "post_failed": "failed",
                "dispatch_failed": "failed",
                "failed": "failed",
                "unknown": "unknown",
            }
            state = mapping.get(status_s)
            if state is None:
                state = "unknown"
                safe_error = safe_error or f"invalid external result status: {status_s}"
            error_class = ""
            if state == "posted":
                approval_status = "dispatched"
            elif state == "unknown":
                approval_status = "unknown"
                error_class = "interrupted_after_write" if write_started else "unknown_result"
            elif state == "failed":
                if write_started:
                    # A post-write failure claim is ambiguous: never release claims as definite.
                    state = "unknown"
                    approval_status = "unknown"
                    error_class = "interrupted_after_write"
                else:
                    approval_status = "dispatch_failed"
                    error_class = "dispatch_failed"
            else:
                approval_status = ""
            cur = conn.execute(
                "UPDATE outbound_actions SET state=?, version=version+1,"
                " updated_at=?, terminal_at=?, post_id=?,"
                " error_class=?, error_detail=?, resolution_source='external_result',"
                " resolution_detail=?"
                " WHERE profile_id=? AND action_id=? AND state='dispatching'"
                " AND version=? AND lease_owner=? AND lease_fencing_token=?",
                (
                    state,
                    now_tx,
                    None if state == "dispatching" else now_tx,
                    str(post_id or "")[:64] if state == "posted" else "",
                    error_class,
                    safe_error,
                    _safe_text(f"status={status_s} write_started={write_started}", 200),
                    self.store.profile_id,
                    str(action_id),
                    version_i,
                    owner_s,
                    token_i,
                ),
            )
            if cur.rowcount != 1:
                return None
            updated = self._decode(self._get_row(conn, action_id))
            _update_approval_tx(
                conn,
                self.store.profile_id,
                updated,
                approval_status,
                safe_error,
                now_tx,
                audit_max=self._approval_audit_max(),
            )
            if state != "unknown":
                self._apply_claim_effects_tx(conn, updated, now_tx)
            _append_event_tx(
                conn,
                self.store.profile_id,
                updated,
                "external_result",
                state,
                detail=f"status={status_s} state={state} write_started={write_started} error={safe_error}",
                now=now_tx,
            )
            return updated

    # ── reconciliation scheduling ────────────────────────────────────────────
    def list_reconcilable(self, now=None, limit=10) -> list[dict]:
        now = self.now(now)
        with self.store.read() as conn:
            rows = conn.execute(
                "SELECT * FROM outbound_actions WHERE profile_id=? AND state='unknown'"
                " AND next_reconcile_at <= ? ORDER BY updated_at ASC, created_at ASC"
                " LIMIT ?",
                (self.store.profile_id, int(now), max(1, min(int(limit or 10), 100))),
            ).fetchall()
            return [self._decode(row) for row in rows]

    def defer_reconcile(
        self,
        action_id,
        owner,
        fencing_token,
        delay_seconds,
        reason="",
        now=None,
    ) -> dict | None:
        now = self._fresh_now()
        owner_s = str(owner or "").strip()[:256]
        try:
            token_i = int(fencing_token)
            delay_i = max(1, int(delay_seconds))
        except (TypeError, ValueError):
            return None
        released = False
        with self.store.transaction() as conn:
            now_tx = self._fresh_now()
            row = self._get_row(conn, action_id)
            if row is None or str(row["state"] or "") != "unknown":
                return None
            if not self._reconcile_lease_valid_tx(conn, row, owner_s, token_i, now_tx):
                return None
            cur = conn.execute(
                "UPDATE outbound_actions SET next_reconcile_at=?,"
                " reconcile_expires_at=NULL, updated_at=?, version=version+1"
                " WHERE profile_id=? AND action_id=? AND state='unknown'"
                " AND version=? AND reconcile_owner=? AND reconcile_fencing_token=?",
                (
                    now_tx + delay_i,
                    now_tx,
                    self.store.profile_id,
                    str(action_id),
                    int(row["version"] or 0),
                    owner_s,
                    token_i,
                ),
            )
            if cur.rowcount != 1:
                return None
            updated = self._decode(self._get_row(conn, action_id))
            _append_event_tx(
                conn,
                self.store.profile_id,
                updated,
                "reconcile_deferred",
                "unknown",
                detail=f"delay_seconds={delay_i} reason={_safe_text(reason, 160)}",
                now=now_tx,
            )
            released = True
        if released:
            with contextlib.suppress(Exception):
                self.store.release_lease(
                    RECONCILE_LEASE_PREFIX + str(action_id),
                    owner_s,
                    token_i,
                    now=self._fresh_now(),
                )
        return updated


# ── read-only official X reconciliation worker ──────────────────────────────
def _iso_utc(ts) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(int(ts)))


def _payload_errors(payload) -> list:
    out = []
    if isinstance(payload, dict):
        for key in ("errors",):
            value = payload.get(key)
            if value:
                out.extend(value if isinstance(value, list) else [value])
        meta = payload.get("meta")
        if isinstance(meta, dict):
            for key in ("errors", "withheld"):
                value = meta.get(key)
                if value:
                    out.extend(value if isinstance(value, list) else [value])
    return out


def _payload_withheld(payload) -> list:
    out = []
    if isinstance(payload, dict):
        for key in ("withheld",):
            value = payload.get(key)
            if value:
                out.extend(value if isinstance(value, list) else [value])
        meta = payload.get("meta")
        if isinstance(meta, dict) and meta.get("withheld"):
            value = meta.get("withheld")
            out.extend(value if isinstance(value, list) else [value])
    return out


def _valid_referenced_tweets(value) -> bool:
    if not isinstance(value, list):
        return False
    for ref in value:
        if not isinstance(ref, dict):
            return False
        if not isinstance(ref.get("type"), str) or not ref["type"].strip():
            return False
        if not isinstance(ref.get("id"), str) or not ref["id"].strip():
            return False
    return True


def _validate_tweet_item(item, *, require_referenced=False) -> str:
    """Strictly validate one official tweet object for reconciliation.

    Returns an empty string when valid, otherwise a stable malformed reason.
    Partial/malformed items are never skipped into absence evidence.
    """
    if not isinstance(item, dict):
        return "item_not_object"
    tid = item.get("id")
    if not isinstance(tid, str) or not tid.strip():
        return "id_invalid"
    author_id = item.get("author_id")
    if not isinstance(author_id, str) or not author_id.strip():
        return "author_id_invalid"
    created_at = item.get("created_at")
    if not isinstance(created_at, str) or _parse_iso(created_at) is None:
        return "created_at_invalid"
    text = item.get("text")
    if not isinstance(text, str):
        return "text_invalid"
    conversation_id = item.get("conversation_id")
    if not isinstance(conversation_id, str) or not conversation_id.strip():
        return "conversation_id_invalid"
    if "referenced_tweets" in item:
        if not _valid_referenced_tweets(item.get("referenced_tweets")):
            return "referenced_tweets_invalid"
    # X v2 omits optional referenced_tweets for tweets without references;
    # absence is treated as an empty reference list by the proof evaluator.
    return ""


def _validate_page_payload(payload, *, require_referenced=False) -> dict:
    """Validate an official X paginated response before treating it as evidence."""
    if not isinstance(payload, dict):
        return {"items": [], "next_token": None, "errors": [], "withheld": [], "malformed": "payload_not_object"}
    errors = _payload_errors(payload)
    withheld = _payload_withheld(payload)
    meta = payload.get("meta")
    if not isinstance(meta, dict):
        return {"items": [], "next_token": None, "errors": errors, "withheld": withheld, "malformed": "meta_missing_or_invalid"}
    result_count = meta.get("result_count")
    if (
        isinstance(result_count, bool)
        or not isinstance(result_count, int)
        or result_count < 0
    ):
        return {"items": [], "next_token": None, "errors": errors, "withheld": withheld, "malformed": "result_count_invalid"}
    next_token = meta.get("next_token")
    if next_token is not None:
        if not isinstance(next_token, str) or not next_token.strip():
            return {"items": [], "next_token": None, "errors": errors, "withheld": withheld, "malformed": "next_token_invalid"}
        next_token = next_token.strip()
    if "data" in payload:
        data = payload.get("data")
        if not isinstance(data, list):
            return {"items": [], "next_token": next_token, "errors": errors, "withheld": withheld, "malformed": "data_not_list"}
    else:
        data = []
    if result_count != len(data):
        return {"items": data, "next_token": next_token, "errors": errors, "withheld": withheld, "malformed": "result_count_mismatch"}
    valid_items = []
    for item in data:
        if isinstance(item, dict) and item.get("withheld"):
            withheld.append(
                {
                    "tweet_id": str(item.get("id") or ""),
                    "withheld": _bounded_json(item.get("withheld"), 300),
                }
            )
            continue
        reason = _validate_tweet_item(item, require_referenced=require_referenced)
        if reason:
            return {"items": data, "next_token": next_token, "errors": errors, "withheld": withheld, "malformed": f"invalid_data_item:{reason}"}
        valid_items.append(item)
    return {"items": valid_items, "next_token": next_token, "errors": errors, "withheld": withheld, "malformed": ""}


def _validate_target_payload(payload, target_id) -> tuple[bool, list, list, str]:
    if not isinstance(payload, dict):
        return False, [], [], "payload_not_object"
    errors = _payload_errors(payload)
    withheld = _payload_withheld(payload)
    if errors or withheld:
        return False, errors, withheld, "payload_errors"
    if "meta" in payload:
        meta = payload.get("meta")
        if not isinstance(meta, dict):
            return False, errors, withheld, "meta_invalid"
        rc = meta.get("result_count")
        if isinstance(rc, bool) or not isinstance(rc, int) or rc < 0:
            return False, errors, withheld, "result_count_invalid"
    else:
        rc = None
    if "data" not in payload:
        if rc not in (None, 0):
            return False, errors, withheld, "result_count_mismatch"
        return False, errors, withheld, ""
    data = payload.get("data")
    if not isinstance(data, list):
        return False, errors, withheld, "data_not_list"
    if rc is not None and rc != len(data):
        return False, errors, withheld, "result_count_mismatch"
    valid_ids = []
    for item in data:
        if isinstance(item, dict) and item.get("withheld"):
            withheld.append(
                {
                    "tweet_id": str(item.get("id") or ""),
                    "withheld": _bounded_json(item.get("withheld"), 300),
                }
            )
            continue
        reason = _validate_tweet_item(item, require_referenced=False)
        if reason:
            return False, errors, withheld, f"invalid_tweet_item:{reason}"
        valid_ids.append(str(item.get("id") or ""))
    if withheld:
        return False, errors, withheld, "item_withheld"
    if str(target_id or "") in valid_ids:
        return True, errors, withheld, ""
    return False, errors, withheld, ""


class OfficialXReader:
    """Thin official-API read adapter used only by the reconciler."""

    def __init__(self, profile_home=None, now=None, settings=None):
        self.profile_home = profile_home
        self._now = now
        self.settings = settings

    def now(self, now=None):
        if now is not None:
            return int(now)
        if callable(self._now):
            return int(self._now())
        if self._now is not None:
            return int(self._now)
        return int(time.time())

    def token_scope(self):
        try:
            import xbot_oauth2

            tokens = xbot_oauth2.load_tokens()
            return str((tokens or {}).get("scope") or "")
        except Exception:  # noqa: BLE001
            return ""

    def account_id(self, action):
        account = str((action or {}).get("account_id") or "").strip()
        if account:
            return account
        env = os.environ.get("XBOT_USER_ID", "").strip()
        if env:
            return env
        try:
            import xbot_rate_limit

            cached = xbot_rate_limit.cached_account_id(self.profile_home, now=self.now())
            if cached:
                return str(cached)
        except Exception:  # noqa: BLE001
            pass
        return ""

    def _read_allowed(self, endpoint_key, account_id, now):
        try:
            import xbot_rate_limit

            profile = xbot_rate_limit.resolve_profile_home(self.profile_home)
            app_id = xbot_rate_limit.app_id_from_env()
            budget = xbot_rate_limit.peek(
                profile, account_id, app_id, endpoint_key, now=now
            )
            if not getattr(budget, "allowed", False):
                return False, str(getattr(budget, "kind", "") or "rate_limited")
        except Exception as exc:  # noqa: BLE001 - fail closed on budget/store errors
            kind = str(getattr(exc, "kind", "") or "store_unavailable")
            return False, kind
        return True, ""

    def fetch_reply_evidence(self, action, now, max_pages=5):
        import xbot_xapi

        account = self.account_id(action)
        if not account:
            return {
                "tweets": [],
                "errors": [{"title": "missing account id"}],
                "withheld": [],
                "complete": False,
            }
        write_started = _int_or_none(action.get("write_started_at")) or now
        start_ts = write_started - REPLY_PROOF_EARLY_SKEW
        end_ts = write_started + REPLY_PROOF_WINDOW
        tweets = []
        errors = []
        withheld = []
        pagination_token = None
        complete = False
        for _page in range(max(1, int(max_pages))):
            allowed, block_kind = self._read_allowed("user_tweets_read", account, now)
            if not allowed:
                errors.append({"title": f"read_budget_unavailable:{block_kind}"})
                break
            try:
                payload = xbot_xapi.get_user_tweets_page(
                    account,
                    max_results=100,
                    start_time=_iso_utc(start_ts),
                    end_time=_iso_utc(end_ts),
                    pagination_token=pagination_token,
                    profile_home=self.profile_home,
                    now=now,
                )
            except Exception as exc:  # noqa: BLE001
                errors.append(
                    {
                        "title": xbot_approval.safe_error(exc, 200),
                        "status": getattr(exc, "status", None),
                        "kind": getattr(exc, "kind", ""),
                    }
                )
                break
            checked = _validate_page_payload(payload, require_referenced=True)
            if checked["malformed"]:
                errors.append({"title": f"malformed_read_payload:{checked['malformed']}"})
                break
            tweets.extend(checked["items"])
            errors.extend(checked["errors"])
            withheld.extend(checked["withheld"])
            if checked["errors"] or checked["withheld"]:
                break
            pagination_token = checked["next_token"]
            if not pagination_token:
                complete = True
                break
        return {
            "tweets": tweets,
            "errors": errors,
            "withheld": withheld,
            "complete": complete and not errors and not withheld,
        }

    def fetch_like_evidence(self, action, now, max_pages=5, kind="like"):
        import xbot_xapi

        scope = self.token_scope()
        account = self.account_id(action)
        if not _scope_has_liked_tweets_auth(scope):
            return {
                "liked": [],
                "scope": scope,
                "errors": [{"title": "missing like.read/tweet.read scope"}],
                "withheld": [],
                "complete": False,
                "target_readable": False,
            }
        if not account:
            return {
                "liked": [],
                "scope": scope,
                "errors": [{"title": "missing account id"}],
                "withheld": [],
                "complete": False,
                "target_readable": False,
            }
        liked = []
        errors = []
        withheld = []
        pagination_token = None
        complete = False
        for _page in range(max(1, int(max_pages))):
            allowed, block_kind = self._read_allowed("liked_tweets_read", account, now)
            if not allowed:
                errors.append({"title": f"read_budget_unavailable:{block_kind}"})
                break
            try:
                payload = xbot_xapi.get_liked_tweets(
                    account,
                    max_results=100,
                    pagination_token=pagination_token,
                    profile_home=self.profile_home,
                    now=now,
                )
            except Exception as exc:  # noqa: BLE001
                errors.append(
                    {
                        "title": xbot_approval.safe_error(exc, 200),
                        "status": getattr(exc, "status", None),
                        "kind": getattr(exc, "kind", ""),
                    }
                )
                break
            checked = _validate_page_payload(payload)
            if checked["malformed"]:
                errors.append({"title": f"malformed_read_payload:{checked['malformed']}"})
                break
            liked.extend(checked["items"])
            errors.extend(checked["errors"])
            withheld.extend(checked["withheld"])
            if checked["errors"] or checked["withheld"]:
                break
            pagination_token = checked["next_token"]
            if not pagination_token:
                complete = True
                break
        target_id = str(action.get("target_tweet_id") or "")
        target_readable = False
        target_errors = []
        target_withheld = []
        target_present = target_id in {
            str(item.get("id") or "") for item in liked if isinstance(item, dict)
        }
        liked_complete = complete and not errors and not withheld
        if target_id and liked_complete:
            allowed, block_kind = self._read_allowed("tweet_read", account, now)
            if not allowed:
                target_errors.append({"title": f"read_budget_unavailable:{block_kind}"})
            else:
                try:
                    payload = xbot_xapi.get_tweets_by_ids(
                        [target_id],
                        profile_home=self.profile_home,
                        now=now,
                    )
                except Exception as exc:  # noqa: BLE001
                    target_errors.append(
                        {
                            "title": xbot_approval.safe_error(exc, 200),
                            "status": getattr(exc, "status", None),
                            "kind": getattr(exc, "kind", ""),
                        }
                    )
                else:
                    readable, more_errors, more_withheld, malformed = _validate_target_payload(
                        payload, target_id
                    )
                    if malformed:
                        target_errors.append(
                            {"title": f"malformed_read_payload:{malformed}"}
                        )
                    target_errors.extend(more_errors)
                    target_withheld.extend(more_withheld)
                    target_readable = bool(readable)
        return {
            "liked": liked,
            "scope": scope,
            "errors": errors if target_present else errors + target_errors,
            "withheld": withheld + target_withheld,
            "target_errors": target_errors,
            "target_withheld": target_withheld,
            "complete": liked_complete,
            "target_readable": target_readable,
        }


class OutboundReconciler:
    """Bounded read-only reconciliation worker for ``unknown`` outbound actions."""

    def __init__(
        self,
        ledger,
        *,
        profile_home=None,
        settings=None,
        now=None,
        reader=None,
        max_actions=5,
        max_pages=5,
        base_backoff=60,
        max_backoff=3600,
    ):
        self.ledger = ledger
        self.profile_home = profile_home
        self.settings = settings
        self._now = now
        self.reader = reader or OfficialXReader(
            profile_home=profile_home, now=now, settings=settings
        )
        self.max_actions = max(1, int(max_actions or 5))
        self.max_pages = max(1, int(max_pages or 5))
        self.base_backoff = max(1, int(base_backoff or 60))
        self.max_backoff = max(self.base_backoff, int(max_backoff or 3600))

    def now(self, now=None):
        return self.ledger.now(now if now is not None else self._now)

    def _backoff(self, action) -> int:
        attempts = int(action.get("reconcile_attempts") or 0)
        delay = self.base_backoff * (2 ** max(0, min(attempts, 10) - 1))
        return min(int(delay), self.max_backoff)

    def run_once(self, now=None, owner=None) -> dict:
        now_i = self.now(now)
        owner_s = str(owner or f"reconciler:{os.getpid()}").strip()[:256]
        summary = {"checked": 0, "resolved": [], "deferred": [], "remaining": 0}
        actions = self.ledger.list_reconcilable(now_i, limit=self.max_actions)
        for action in actions:
            action_id = str(action.get("action_id") or "")
            claimed = self.ledger.claim_reconcile(action_id, owner_s, now=now_i)
            if claimed is None:
                continue
            summary["checked"] += 1
            kind = str(claimed.get("action_kind") or "")
            proof = None
            try:
                if kind in ("mention_reply", "operator_reply"):
                    evidence = self.reader.fetch_reply_evidence(
                        claimed, now_i, max_pages=self.max_pages
                    )
                    proof = evaluate_reply_proof(
                        claimed,
                        evidence.get("tweets") or [],
                        complete=bool(evidence.get("complete")),
                        errors=evidence.get("errors") or [],
                        withheld=evidence.get("withheld") or [],
                        now=now_i,
                    )
                elif kind == "like":
                    evidence = self.reader.fetch_like_evidence(
                        claimed, now_i, max_pages=self.max_pages, kind="like"
                    )
                    proof = evaluate_like_proof(
                        claimed,
                        evidence.get("liked") or [],
                        complete=bool(evidence.get("complete")),
                        scope=evidence.get("scope"),
                        target_readable=bool(evidence.get("target_readable")),
                        errors=evidence.get("errors") or [],
                        now=now_i,
                    )
                elif kind == "unlike":
                    evidence = self.reader.fetch_like_evidence(
                        claimed, now_i, max_pages=self.max_pages, kind="unlike"
                    )
                    proof = evaluate_unlike_proof(
                        claimed,
                        evidence.get("liked") or [],
                        complete=bool(evidence.get("complete")),
                        scope=evidence.get("scope"),
                        target_readable=bool(evidence.get("target_readable")),
                        errors=evidence.get("errors") or [],
                        now=now_i,
                    )
                else:
                    proof = {"outcome": "unknown", "reason": "unsupported_action_kind"}
            except Exception as exc:  # noqa: BLE001 - reconcile never crashes caller
                proof = {
                    "outcome": "unknown",
                    "reason": f"read_error:{xbot_approval.safe_error(exc, 120)}",
                }
            if proof and str(proof.get("outcome")) in ("posted", "failed"):
                resolved = self.ledger.resolve_unknown(
                    action_id,
                    owner_s,
                    claimed["reconcile_fencing_token"],
                    proof,
                    now=now_i,
                )
                if resolved is not None:
                    summary["resolved"].append(
                        {
                            "action_id": action_id,
                            "state": resolved.get("state"),
                            "request_id": resolved.get("request_id"),
                            "post_id": resolved.get("post_id"),
                        }
                    )
                    continue
            delay = self._backoff(claimed)
            reason = str((proof or {}).get("reason") or "unknown")
            deferred = self.ledger.defer_reconcile(
                action_id,
                owner_s,
                claimed["reconcile_fencing_token"],
                delay,
                reason=reason,
                now=now_i,
            )
            if deferred is not None:
                summary["deferred"].append(
                    {
                        "action_id": action_id,
                        "reason": reason,
                        "next_reconcile_at": deferred.get("next_reconcile_at"),
                    }
                )
        try:
            summary["remaining"] = len(
                self.ledger.list_actions(state="unknown", limit=2000)
            )
        except Exception:  # noqa: BLE001
            summary["remaining"] = 0
        return summary


def reconcile_once(ledger=None, **kwargs) -> dict:
    """Convenience entry point for bounded read-only reconciliation."""
    if ledger is None:
        ledger = OutboundLedger(
            profile_home=kwargs.get("profile_home"),
            state_dir=kwargs.get("state_dir"),
            settings=kwargs.get("settings"),
            now=kwargs.get("now"),
        )
    reconciler = OutboundReconciler(
        ledger,
        profile_home=kwargs.get("profile_home"),
        settings=kwargs.get("settings"),
        now=kwargs.get("now"),
        reader=kwargs.get("reader") or kwargs.get("fetcher"),
        max_actions=kwargs.get("max_actions", 5),
        max_pages=kwargs.get("max_pages", 5),
        base_backoff=kwargs.get("base_backoff", 60),
        max_backoff=kwargs.get("max_backoff", 3600),
    )
    return reconciler.run_once(now=kwargs.get("run_now"), owner=kwargs.get("owner"))


def main(argv=None) -> int:  # pragma: no cover - thin CLI over the ledger
    import argparse

    parser = argparse.ArgumentParser(prog="xbot_outbound.py")
    parser.add_argument("--state-dir", default=None)
    parser.add_argument("--profile-home", default=None)
    parser.add_argument("--json", action="store_true", dest="as_json")
    sub = parser.add_subparsers(dest="command", required=True)
    p_list = sub.add_parser("list")
    p_list.add_argument("--state", default=None)
    p_list.add_argument("--limit", type=int, default=100)
    p_show = sub.add_parser("show")
    p_show.add_argument("action_id")
    args = parser.parse_args(argv)
    ledger = OutboundLedger(
        profile_home=args.profile_home, state_dir=args.state_dir
    )
    if args.command == "list":
        rows = ledger.list_actions(state=args.state, limit=args.limit)
        if args.as_json:
            print(json.dumps(rows, indent=2, sort_keys=True, default=str))
        else:
            for row in rows:
                print(
                    f"{row['action_id']} {row['action_kind']} {row['state']} "
                    f"request={row.get('request_id') or '-'} tweet={row.get('target_tweet_id')} "
                    f"post={row.get('post_id') or '-'} error={row.get('error_class') or '-'}"
                )
    else:
        row = ledger.get_action(args.action_id)
        if row is None:
            print(json.dumps({"ok": False, "error": "not found"}, sort_keys=True))
            return 1
        row["events"] = ledger.events(args.action_id)
        print(json.dumps(row, indent=2, sort_keys=True, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
