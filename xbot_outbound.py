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
MAX_EVENTS = 5000
REPLY_PROOF_EARLY_SKEW = 30
REPLY_PROOF_WINDOW = 900
REPLY_PROOF_CLOCK_SKEW = 300


class OutboundError(Exception):
    """Invalid outbound action request or state."""


class OutboundConflict(OutboundError):
    """Duplicate request_id or conflicting claim key."""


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
            "error": _safe_text(str(result), 600),
            "error_type": _error_kind_from_exception(result),
            "error_kind": str(getattr(result, "kind", "") or "").lower(),
            "after_send": getattr(result, "after_send", None),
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

    def out(state, error_class="", post_id="", detail=""):
        return {
            "state": state,
            "error_class": str(error_class or ""),
            "error_detail": _safe_text(detail or error_detail, 500),
            "retry_after": retry_after,
            "x_request_id": x_request_id,
            "http_status": http_status,
            "post_id": str(post_id or ""),
        }

    # Explicit transport/exception classification before status handling.
    if error_type in ("timeout", "transport", "network", "connection"):
        return out("unknown", error_type or "transport")
    if error_type in ("writer_lease_busy", "store_unavailable") and not raw.get("after_send"):
        return out("failed", error_type)
    if error_type == "writer_lease_lost" and not raw.get("after_send"):
        return out("failed", error_type)
    if error_type == "write_error" and status_i is None:
        if isinstance(raw.get("error"), str):
            text = str(raw.get("error")).lower()
            if "time" in text and ("out" in text or "timed out" in text) or "timeout" in text:
                return out("unknown", "timeout")
            if any(t in text for t in ("connection", "reset", "network", "eof")):
                return out("unknown", "transport")
        return out("failed", "x_api_error")
    if status_i is None:
        if isinstance(raw.get("error"), str):
            text = str(raw.get("error")).lower()
            if "time" in text and ("out" in text or "timed out" in text) or "timeout" in text:
                return out("unknown", "timeout")
            if any(t in text for t in ("connection", "reset", "network", "eof")):
                return out("unknown", "transport")
        if error_text:
            return out("unknown", "transport")
        return out("unknown", "malformed_response")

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
        return out("unknown", "timeout")
    if status_i == 429:
        return out("failed", "rate_limited")
    if status_i == 402:
        return out("failed", "usage_capped")
    if 400 <= status_i < 500:
        return out("failed", f"http_{status_i}")
    if status_i >= 500:
        return out("unknown", "server_error")
    return out("unknown", "malformed_response")


def evaluate_reply_proof(
    action,
    tweets,
    complete=False,
    errors=None,
    withheld=None,
    now=None,
) -> dict:
    """Evaluate official read evidence for a bound reply action.

    Requires exact account author, replied_to target, conversation, bound text,
    and a timestamp window; complete pagination with no errors/withheld data.
    One exact match -> posted; incomplete/errors/withheld/multiple -> unknown;
    complete, error-free zero match -> failed.
    """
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
    account_id = str(action.get("account_id") or "")
    target_id = str(action.get("target_tweet_id") or "")
    conversation = str(action.get("conversation_id") or "")
    args = action.get("args") if isinstance(action.get("args"), dict) else {}
    text = str(args.get("text") or "")
    write_started = _int_or_none(action.get("write_started_at"))
    now_i = _int_or_none(now)
    if write_started is None:
        return {"outcome": "unknown", "reason": "missing_write_start", "post_id": None}
    matches = {}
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
        if account_id and str(tweet.get("author_id") or "") != account_id:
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
        if str(tweet.get("text") or "") != text:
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
    return {
        "outcome": "failed",
        "reason": "complete_absence",
        "post_id": None,
        "matched_count": 0,
    }


def _scope_has_like_read(scope) -> bool:
    if not isinstance(scope, str) or not scope.strip():
        return False
    tokens = set(scope.replace(",", " ").split())
    return "like.read" in tokens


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
    if not scope or not _scope_has_like_read(scope):
        return {"outcome": "unknown", "reason": "missing_like_read_scope", "post_id": None}
    if errors:
        return {"outcome": "unknown", "reason": "read_errors", "post_id": None}
    if not complete:
        return {"outcome": "unknown", "reason": "partial_pagination", "post_id": None}
    if not target_readable:
        return {"outcome": "unknown", "reason": "target_unreadable", "post_id": None}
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
    if not scope or not _scope_has_like_read(scope):
        return {"outcome": "unknown", "reason": "missing_like_read_scope", "post_id": None}
    if errors:
        return {"outcome": "unknown", "reason": "read_errors", "post_id": None}
    if not complete:
        return {"outcome": "unknown", "reason": "partial_pagination", "post_id": None}
    if not target_readable:
        return {"outcome": "unknown", "reason": "target_unreadable", "post_id": None}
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


def _approval_audit_tx(conn, profile_id, action, target_status, error, now):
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
    conn.execute(
        "DELETE FROM approval_audit WHERE profile_id=? AND id NOT IN ("
        "SELECT id FROM approval_audit WHERE profile_id=?"
        " ORDER BY id DESC LIMIT 1000)",
        (profile_id, profile_id),
    )


def _update_approval_tx(conn, profile_id, action, target_status, error="", now=0):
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
    _approval_audit_tx(conn, profile_id, action, target_status, safe, now)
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

    def _lease_ttl(self) -> int:
        try:
            timeout = float(os.environ.get("XBOT_HTTP_TIMEOUT", "20") or 20)
        except (TypeError, ValueError):
            timeout = 20.0
        return max(int(timeout * 3), DEFAULT_DISPATCH_LEASE_TTL)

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
        except Exception:  # noqa: BLE001 - missing table on older schema
            return 0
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
            stamp = self.now()
            for row in rows:
                rid = str(row["request_id"] or "")
                if not rid:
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
                account_id = str(
                    meta.get("account_id") or summary.get("account_id") or os.environ.get("XBOT_USER_ID", "") or ""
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
                claim_key = f"{action_kind}:{rid}:{tweet_id}"[:200]
                on_approve = int(row["decided_at"] or row["created_at"] or stamp)
                try:
                    conn.execute(
                        "INSERT INTO outbound_actions(profile_id, action_id, request_id,"
                        " action_source, action_kind, account_id, claim_key, target_tweet_id,"
                        " author_id, author_username, conversation_id, override_scope_json,"
                        " scope_json, scope_sha256, args_json, args_sha256, state, version,"
                        " created_at, updated_at)"
                        " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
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
        if scope.get("author_username") is not None:
            if str(scope.get("author_username")).lower().lstrip("@") != str(action_fields.get("author_username") or "").lower().lstrip("@"):
                return "scope author username mismatch"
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
        now = self.now(now)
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
        now = self.now(now)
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
        try:
            with self.store.transaction() as conn:
                row = self._get_row(conn, action_id)
                if row is None or str(row["state"] or "") != "approved":
                    return None
                if int(row["version"] or 0) != int(action.get("version") or 0):
                    return None
                rid = row["request_id"]
                req = None
                if rid not in (None, ""):
                    req = conn.execute(
                        "SELECT status, dispatch_owner FROM approval_requests"
                        " WHERE profile_id=? AND request_id=?",
                        (self.store.profile_id, str(rid)),
                    ).fetchone()
                    if req is None:
                        return None
                    req_status = str(req["status"] or "")
                    if req_status == "dispatching":
                        if str(req["dispatch_owner"] or "") != owner_s:
                            return None
                    elif req_status != "approved":
                        return None
                cur = conn.execute(
                    "UPDATE outbound_actions SET state='dispatching',"
                    " dispatch_claimed_at=?, lease_owner=?, lease_fencing_token=?,"
                    " lease_expires_at=?, version=version+1, updated_at=?"
                    " WHERE profile_id=? AND action_id=? AND state='approved'"
                    " AND version=?",
                    (
                        now,
                        owner_s,
                        token,
                        int(lease.expires_at),
                        now,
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
                                now,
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
                                now,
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
                    now=now,
                )
                return updated
        finally:
            latest = self.get_action(action_id)
            if latest is None or latest.get("state") == "approved":
                with contextlib.suppress(Exception):
                    self.store.release_lease(lease_name, owner_s, token, now=now)

    def _reject_gate_tx(
        self, conn, row, reason, owner, token, now, *, require_lease=True
    ):
        row_dict = self._decode(row)
        cur = conn.execute(
            "UPDATE outbound_actions SET state='gate_rejected', terminal_at=?,"
            " updated_at=?, version=version+1, error_class='gate_rejected',"
            " error_detail=?, resolution_source='gate', resolution_detail=?"
            " WHERE profile_id=? AND action_id=? AND state='dispatching'"
            " AND version=? AND lease_owner=? AND lease_fencing_token=?",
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
        _update_approval_tx(
            conn,
            self.store.profile_id,
            updated,
            "gate_rejected",
            reason,
            now,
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
        now = self.now(now)
        reason_s = _safe_text(reason or "gate rejected", 300)
        with self.store.transaction() as conn:
            row = self._get_row(conn, action_id)
            if row is None:
                return None
            state = str(row["state"] or "")
            if state == "gate_rejected":
                return self._decode(row)
            if state == "dispatching":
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
                _update_approval_tx(
                    conn,
                    self.store.profile_id,
                    updated,
                    "gate_rejected",
                    reason_s,
                    now,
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
        now = self.now(now)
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
        if not isinstance(scope_data, dict) or canonical_sha256(scope_data) != str(action.get("scope_sha256") or ""):
            return self._reject_bound(action_id, owner_s, token_i, version_i, "scope hash mismatch", now)
        if not isinstance(args_data, dict) or canonical_sha256(args_data) != str(action.get("args_sha256") or ""):
            return self._reject_bound(action_id, owner_s, token_i, version_i, "args hash mismatch", now)
        if account_id is not None and str(account_id) != str(action.get("account_id") or ""):
            return self._reject_bound(action_id, owner_s, token_i, version_i, "account binding mismatch", now)
        scope_reason = self._validate_scope_binding(scope_data, action)
        if scope_reason:
            return self._reject_bound(action_id, owner_s, token_i, version_i, scope_reason, now)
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
        ok, reason = self._gate_result(gate_result)
        if not ok:
            return self._reject_bound(
                action_id, owner_s, token_i, version_i, reason or "gate rejected", now
            )
        with self.store.transaction() as conn:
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
            if not self._dispatch_lease_valid_tx(conn, row, owner_s, token_i, now):
                return None
            writer_token = self.store._next_seq(conn, "outbound_writer_fence")
            prev = int(row["writer_fencing_token"] or 0)
            if writer_token <= prev:
                writer_token = prev + 1
                self.store._set_seq_at_least(conn, "outbound_writer_fence", writer_token)
            cur = conn.execute(
                "UPDATE outbound_actions SET write_started_at=?,"
                " writer_fencing_token=?, args_json=?, args_sha256=?,"
                " scope_json=?, scope_sha256=?, updated_at=?"
                " WHERE profile_id=? AND action_id=? AND state='dispatching'"
                " AND version=? AND lease_owner=? AND lease_fencing_token=?"
                " AND write_started_at IS NULL",
                (
                    now,
                    writer_token,
                    _bounded_json(args_data),
                    canonical_sha256(args_data),
                    _bounded_json(scope_data),
                    canonical_sha256(scope_data),
                    now,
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
                now=now,
            )
            return updated

    def _reject_bound(self, action_id, owner, token, version, reason, now):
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
        now = self.now(now)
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
        if pre_write:
            state = "failed"
            classified["error_class"] = classified.get("error_class") or "write_not_started"
        approval_status = _approval_status_for(state, pre_write=pre_write)
        with self.store.transaction() as conn:
            row = self._get_row(conn, action_id)
            if row is None:
                return None
            if (
                str(row["state"] or "") != "dispatching"
                or int(row["version"] or 0) != version_i
                or str(row["lease_owner"] or "") != owner_s
                or row["writer_fencing_token"] is None
                or (
                    int(row["writer_fencing_token"]) != token_i
                    and int(row["lease_fencing_token"] or 0) != token_i
                )
            ):
                return None
            if not self._dispatch_lease_valid_tx(conn, row, owner_s, lease_token, now):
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
                    now,
                    None if state in ("dispatching", "approved") else now,
                    post_id[:64],
                    str(classified.get("x_request_id") or "")[:128],
                    classified.get("http_status"),
                    str(classified.get("error_class") or "")[:64],
                    _safe_text(classified.get("error_detail") or "", 500),
                    classified.get("retry_after"),
                    _safe_text(
                        f"state={state} error={classified.get('error_class') or ''} "
                        f"status={classified.get('http_status')} x_request_id={classified.get('x_request_id') or ''}",
                        300,
                    ),
                    self.store.profile_id,
                    str(action_id),
                    version_i,
                    owner_s,
                    lease_token,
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
                now,
            )
            self._apply_claim_effects_tx(conn, updated, now)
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
                now=now,
            )
            return updated

    def _apply_claim_effects_tx(self, conn, action, now):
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
            elif state == "failed":
                # Definite absence: release only an unsent/unreplied claim.
                if str(row["kind"] or "") == "operator_reply":
                    conn.execute(
                        "UPDATE reply_claims SET status='failed', counted=0,"
                        " failed_at=?, updated_at=?"
                        " WHERE profile_id=? AND tweet_id=?"
                        " AND status IN ('reserved','claimed')",
                        (now, now, self.store.profile_id, tweet_id),
                    )
                    if int(row["counted"] or 0):
                        claim_day = str(row["day"] or "") or xbot_store._utc_day(now)
                        self.store._increment_usage(conn, "reply", claim_day, "", -1)
                        claim_author = xbot_store._normalize_author(row["author"])
                        if claim_author:
                            self.store._increment_usage(
                                conn, "reply", claim_day, claim_author, -1
                            )
                        latest_row = conn.execute(
                            "SELECT MAX(claimed_at) AS last FROM reply_claims"
                            " WHERE profile_id=? AND kind IN"
                            " ('operator_reply','direct_reply') AND status!='failed'",
                            (self.store.profile_id,),
                        ).fetchone()
                        latest = int((latest_row["last"] if latest_row is not None else 0) or 0)
                        self.store._set_cooldown(conn, "operator_reply", "", latest)
                # Mention claims remain terminal tombstones; send_started prevents replay.
            return
        if kind in ("like", "unlike"):
            row = conn.execute(
                "SELECT * FROM reaction_claims WHERE profile_id=? AND tweet_id=?",
                (self.store.profile_id, tweet_id),
            ).fetchone()
            if row is None:
                return
            if kind == "like" and state == "posted":
                if str(row["status"] or "") == "claimed":
                    args = action.get("args") if isinstance(action.get("args"), dict) else {}
                    window = _int_or_none(args.get("undo_window_seconds"))
                    deadline = now + (window if window is not None else 86400)
                    conn.execute(
                        "UPDATE reaction_claims SET status='posted', posted_at=?,"
                        " undo_deadline=?, error='', updated_at=?"
                        " WHERE profile_id=? AND tweet_id=? AND status='claimed'",
                        (now, deadline, now, self.store.profile_id, tweet_id),
                    )
            elif kind == "like" and state == "failed":
                if str(row["status"] or "") == "claimed":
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
            elif kind == "unlike" and state == "posted":
                if str(row["status"] or "") == "posted":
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
                    seq = self.store._next_seq(conn, "reaction_optout")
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
                    self.store._prune_reaction_optouts(conn, 5000)
                    # bounded reaction audit
                    audit_id = self.store._next_seq(conn, "reaction_audit")
                    conn.execute(
                        "INSERT INTO reaction_audit(profile_id, id, ts, tweet_id,"
                        " action, status, actor, detail) VALUES(?,?,?,?,?,?,?,?)",
                        (
                            self.store.profile_id,
                            audit_id,
                            now,
                            tweet_id[:64],
                            "undone",
                            "undone",
                            "",
                            "outbound_undo",
                        ),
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
        now = self.now(now)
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
        now = self.now(now)
        recovered = []
        with self.store.transaction() as conn:
            rows = conn.execute(
                "SELECT * FROM outbound_actions WHERE profile_id=? AND state='dispatching'"
                " AND (lease_expires_at IS NULL OR lease_expires_at <= ?)"
                " ORDER BY created_at ASC, action_id ASC LIMIT 200",
                (self.store.profile_id, now),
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
                    and int(lease["expires_at"] or 0) > now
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
                        now,
                        now,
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
                    now,
                )
                _append_event_tx(
                    conn,
                    self.store.profile_id,
                    updated,
                    "recovered",
                    new_state,
                    detail=f"error_class={error_class} approval={approval_status}",
                    now=now,
                )
                recovered.append(updated)
        return recovered

    # ── read-only reconciliation fencing ────────────────────────────────────
    def claim_reconcile(
        self, action_id, owner, ttl=None, now=None
    ) -> dict | None:
        now = self.now(now)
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
        try:
            with self.store.transaction() as conn:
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
                        now,
                        now,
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
                    now=now,
                )
                return updated
        finally:
            latest = self.get_action(action_id) or {}
            if latest.get("state") == "unknown" and latest.get("reconcile_fencing_token") != token:
                with contextlib.suppress(Exception):
                    self.store.release_lease(lease_name, owner_s, token, now=now)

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
        now = self.now(now)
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
            row = self._get_row(conn, action_id)
            if row is None or str(row["state"] or "") != "unknown":
                return None
            if not self._reconcile_lease_valid_tx(conn, row, owner_s, token_i, now):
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
                    now,
                    now,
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
                now,
            )
            self._apply_claim_effects_tx(conn, updated, now)
            _append_event_tx(
                conn,
                self.store.profile_id,
                updated,
                "reconciled",
                outcome,
                detail=f"outcome={outcome} reason={_safe_text(reason, 120)} post_id={post_id}",
                now=now,
            )
        with contextlib.suppress(Exception):
            self.store.release_lease(
                RECONCILE_LEASE_PREFIX + str(action_id), owner_s or "", token_i, now=now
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
        """Return (action, created) for a bound approval request, idempotently."""
        now = self.now(now)
        if not isinstance(request, dict):
            raise OutboundError("request is required")
        rid = str(request.get("request_id") or "").strip()
        if not rid:
            raise OutboundError("request_id is required")
        existing = None
        with self.store.read() as conn:
            row = conn.execute(
                "SELECT * FROM outbound_actions WHERE profile_id=? AND request_id=?",
                (self.store.profile_id, rid),
            ).fetchone()
            existing = self._decode(row)
        if existing is not None:
            return existing, False
        tweet_id = str(request.get("tweet_id") or "").strip()
        author_id = str(request.get("author_id") or "")
        author_username = str(request.get("author_username") or "").strip().lower().lstrip("@")
        conversation_id = str(request.get("conversation_id") or tweet_id)
        summary = request.get("summary") if isinstance(request.get("summary"), dict) else {}
        meta = request.get("meta") if isinstance(request.get("meta"), dict) else {}
        if not isinstance(scope, dict):
            scope = {
                "kind": "outbound",
                "account_id": str(account_id or ""),
                "target_tweet_id": tweet_id,
                "author_id": author_id,
                "author_username": author_username,
                "conversation_id": conversation_id,
            }
        if override_scope is None:
            if isinstance(meta.get("override_scope"), dict):
                override_scope = meta.get("override_scope")
            elif isinstance(summary.get("override_scope"), dict):
                override_scope = summary.get("override_scope")
        if args is None:
            if action_kind in ("mention_reply", "operator_reply"):
                text = ""
                if isinstance(meta, dict):
                    text = str(meta.get("reply_text") or "")
                if not text and isinstance(summary, dict):
                    text = str(summary.get("reply_text") or "")
                args = {"text": text, "tweet_id": tweet_id}
            else:
                args = {"tweet_id": tweet_id}
        if str(request.get("kind") or "") == "like":
            claim_key = f"like:{account_id}:{tweet_id}"
        else:
            claim_key = f"{action_kind}:{request.get('request_id')}:{tweet_id}"
        try:
            action = self.create_action(
                action_kind=action_kind,
                action_source="approval",
                request_id=rid,
                account_id=str(account_id or ""),
                claim_key=claim_key,
                target_tweet_id=tweet_id,
                author_id=author_id,
                author_username=author_username,
                conversation_id=conversation_id,
                override_scope=override_scope or {},
                scope=scope,
                args=args,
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
                return existing, False
            raise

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
        """Record a trusted in-process terminal result without an HTTP write."""
        now = self.now(now)
        status_s = str(status or "").strip().lower()
        if status_s == "gate_rejected":
            return self.reject_gate(
                action_id,
                owner,
                fencing_token,
                version,
                reason=error or "gate rejected",
                now=now,
            )
        mapping = {
            "dispatched": "posted",
            "dispatched_record_error": "posted",
            "post_failed": "failed",
            "dispatch_failed": "failed",
            "failed": "failed",
            "posted": "posted",
            "unknown": "unknown",
        }
        state = mapping.get(status_s)
        if state is None:
            state = "failed"
            error = error or f"invalid external result status: {status_s}"
        try:
            token_i = int(fencing_token)
            version_i = int(version)
        except (TypeError, ValueError):
            return None
        owner_s = str(owner or "").strip()[:256]
        with self.store.transaction() as conn:
            row = self._get_row(conn, action_id)
            if row is None or str(row["state"] or "") != "dispatching":
                return None
            if (
                int(row["version"] or 0) != version_i
                or str(row["lease_owner"] or "") != owner_s
                or int(row["lease_fencing_token"] or 0) != token_i
            ):
                return None
            if not self._dispatch_lease_valid_tx(conn, row, owner_s, token_i, now):
                return None
            pre_write = row["write_started_at"] is None
            if status_s in ("post_failed", "failed", "posted", "dispatched", "unknown"):
                approval_status = _approval_status_for(state, pre_write=False)
            else:
                approval_status = _approval_status_for(state, pre_write=pre_write)
            safe_error = _safe_text(error, 300)
            cur = conn.execute(
                "UPDATE outbound_actions SET state=?, version=version+1,"
                " updated_at=?, terminal_at=?, post_id=?,"
                " error_class=?, error_detail=?, resolution_source='external_result',"
                " resolution_detail=?"
                " WHERE profile_id=? AND action_id=? AND state='dispatching'"
                " AND version=? AND lease_owner=? AND lease_fencing_token=?",
                (
                    state,
                    now,
                    None if state == "dispatching" else now,
                    str(post_id or "")[:64],
                    "gate_rejected" if status_s == "gate_rejected" else (
                        "" if state == "posted" else ("dispatch_failed" if status_s == "dispatch_failed" else "post_failed")
                    ),
                    safe_error,
                    _safe_text(f"status={status_s}", 200),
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
                now,
            )
            self._apply_claim_effects_tx(conn, updated, now)
            _append_event_tx(
                conn,
                self.store.profile_id,
                updated,
                "external_result",
                state,
                detail=f"status={status_s} state={state} error={safe_error}",
                now=now,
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
        now = self.now(now)
        owner_s = str(owner or "").strip()[:256]
        try:
            token_i = int(fencing_token)
            delay_i = max(1, int(delay_seconds))
        except (TypeError, ValueError):
            return None
        released = False
        with self.store.transaction() as conn:
            row = self._get_row(conn, action_id)
            if row is None or str(row["state"] or "") != "unknown":
                return None
            if not self._reconcile_lease_valid_tx(conn, row, owner_s, token_i, now):
                return None
            cur = conn.execute(
                "UPDATE outbound_actions SET next_reconcile_at=?,"
                " reconcile_expires_at=NULL, updated_at=?, version=version+1"
                " WHERE profile_id=? AND action_id=? AND state='unknown'"
                " AND version=? AND reconcile_owner=? AND reconcile_fencing_token=?",
                (
                    now + delay_i,
                    now,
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
                now=now,
            )
            released = True
        if released:
            with contextlib.suppress(Exception):
                self.store.release_lease(
                    RECONCILE_LEASE_PREFIX + str(action_id),
                    owner_s,
                    token_i,
                    now=now,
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
            if not budget.allowed:
                return False, budget.kind or "rate_limited"
        except Exception:  # noqa: BLE001
            return True, ""
        return True, ""

    def fetch_reply_evidence(self, action, now, max_pages=5):
        import xbot_xapi

        account = self.account_id(action)
        if not account:
            return {"tweets": [], "errors": [{"title": "missing account id"}], "withheld": [], "complete": False}
        write_started = _int_or_none(action.get("write_started_at")) or now
        start_ts = write_started - REPLY_PROOF_EARLY_SKEW
        end_ts = write_started + REPLY_PROOF_WINDOW
        tweets = []
        errors = []
        withheld = []
        pagination_token = None
        complete = False
        for page in range(max(1, int(max_pages))):
            if not self._read_allowed("user_tweets_read", account, now)[0]:
                errors.append({"title": "read_budget_unavailable"})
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
            if not isinstance(payload, dict):
                errors.append({"title": "malformed_read_payload"})
                break
            tweets.extend(
                [item for item in (payload.get("data") or []) if isinstance(item, dict)]
            )
            errors.extend(_payload_errors(payload))
            withheld.extend(_payload_withheld(payload))
            meta = payload.get("meta") if isinstance(payload.get("meta"), dict) else {}
            pagination_token = meta.get("next_token")
            if not pagination_token:
                complete = True
                break
        return {
            "tweets": tweets,
            "errors": errors,
            "withheld": withheld,
            "complete": complete,
        }

    def fetch_like_evidence(self, action, now, max_pages=5, kind="like"):
        import xbot_xapi

        scope = self.token_scope()
        account = self.account_id(action)
        if not _scope_has_like_read(scope):
            return {
                "liked": [],
                "scope": scope,
                "errors": [{"title": "missing like.read scope"}],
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
        for page in range(max(1, int(max_pages))):
            allowed, kind_block = self._read_allowed("liked_tweets_read", account, now)
            if not allowed:
                errors.append({"title": f"read_budget_unavailable:{kind_block}"})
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
                status = getattr(exc, "status", None)
                errors.append(
                    {
                        "title": xbot_approval.safe_error(exc, 200),
                        "status": status,
                        "kind": getattr(exc, "kind", ""),
                    }
                )
                break
            if not isinstance(payload, dict):
                errors.append({"title": "malformed_read_payload"})
                break
            liked.extend(
                [item for item in (payload.get("data") or []) if isinstance(item, dict)]
            )
            errors.extend(_payload_errors(payload))
            withheld.extend(_payload_withheld(payload))
            meta = payload.get("meta") if isinstance(payload.get("meta"), dict) else {}
            pagination_token = meta.get("next_token")
            if not pagination_token:
                complete = True
                break
        target_id = str(action.get("target_tweet_id") or "")
        target_readable = False
        if target_id:
            allowed, kind_block = self._read_allowed("tweet_read", account, now)
            if not allowed:
                errors.append({"title": f"read_budget_unavailable:{kind_block}"})
            else:
                try:
                    payload = xbot_xapi.get_tweets_by_ids(
                        [target_id],
                        profile_home=self.profile_home,
                        now=now,
                    )
                    if isinstance(payload, dict):
                        errors.extend(_payload_errors(payload))
                        withheld.extend(_payload_withheld(payload))
                        for item in payload.get("data") or []:
                            if isinstance(item, dict) and str(item.get("id") or "") == target_id:
                                target_readable = True
                                break
                except Exception as exc:  # noqa: BLE001
                    errors.append(
                        {
                            "title": xbot_approval.safe_error(exc, 200),
                            "status": getattr(exc, "status", None),
                            "kind": getattr(exc, "kind", ""),
                        }
                    )
        return {
            "liked": liked,
            "scope": scope,
            "errors": errors,
            "withheld": withheld,
            "complete": complete and not withheld,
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
    parser.add_argument("--json", action="store_true", dest="as_json")
    sub = parser.add_subparsers(dest="command", required=True)
    p_list = sub.add_parser("list")
    p_list.add_argument("--state", default=None)
    p_list.add_argument("--limit", type=int, default=100)
    p_show = sub.add_parser("show")
    p_show.add_argument("action_id")
    args = parser.parse_args(argv)
    ledger = OutboundLedger(state_dir=args.state_dir)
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
