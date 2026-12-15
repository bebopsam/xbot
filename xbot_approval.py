"""xbot_approval: durable SQLite approval broker for mention replies and proposed likes.

The broker owns opaque single-use request IDs, bounded pending/audit state, exact
operator-identity checks, CAS decisions, idempotency, expiry, and crash recovery.
It never calls X, an LLM, or a platform client by itself. Gateway delivery and
dispatch live in xbot_approval_gateway.py; this module is also the CLI entry point:

    python3 xbot_approval.py list [--status pending]
    python3 xbot_approval.py show <request_id>
    python3 xbot_approval.py approve <request_id>
    python3 xbot_approval.py deny <request_id>
"""
from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import secrets
import sqlite3
import sys
import threading
import time

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import xbot_settings

MAX_DEDUPE_ROWS = 5000
PENDING_STATUSES = ("pending_delivery", "delivering", "pending")
TERMINAL_STATUSES = (
    "dispatched",
    "denied",
    "expired",
    "delivery_failed",
    "gate_rejected",
    "post_failed",
    "dispatch_failed",
)

_SECRET_RE = re.compile(r"(?i)\b(bearer|token|secret|password)\b(\s*[:=]\s*|\s+)(\S+)")
_SPACE_RE = re.compile(r"\s+")
_CONTROL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")


class BrokerError(Exception):
    pass


def safe_error(value, limit: int = 300) -> str:
    """Bounded, redacted error text for logs/audit/CLI."""
    text = str(value or "")
    text = _SECRET_RE.sub(r"\1\2[redacted]", text)
    text = _CONTROL_RE.sub(" ", text)
    text = _SPACE_RE.sub(" ", text).strip()
    return text[:limit]


def clip_untrusted(value, limit: int = 400) -> str:
    """Clip untrusted display text; strip controls and redact secret-like tokens."""
    text = "" if value is None else str(value)
    text = _SECRET_RE.sub(r"\1\2[redacted]", text)
    text = _CONTROL_RE.sub(" ", text)
    text = _SPACE_RE.sub(" ", text).strip()
    if len(text) > limit:
        text = text[: max(0, limit - 3)].rstrip() + "..."
    return text


def _utc(ts) -> str:
    try:
        return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(int(ts)))
    except (TypeError, ValueError, OSError):
        return "unknown"


def _bounded_json(value, limit: int = 8000) -> str:
    try:
        encoded = json.dumps(value or {}, sort_keys=True, ensure_ascii=False)
    except (TypeError, ValueError):
        encoded = "{}"
    if len(encoded) > limit:
        encoded = json.dumps({"truncated": True, "text": clip_untrusted(encoded, limit - 64)})
    return encoded


def owner_override_scope(
    tweet,
    *,
    author_id="",
    author_username="",
    author_allowlisted=False,
    reason="",
):
    """Exact one-shot scope for an operator-approved owner-thread/quote override."""
    tweet = tweet if isinstance(tweet, dict) else {}
    tweet_id = str(tweet.get("id") or "")
    return {
        "gate": "owner_thread",
        "tweet_id": tweet_id,
        "conversation_id": str(tweet.get("conversation_id") or tweet_id),
        "author_id": str(author_id or tweet.get("author_id") or ""),
        "author_username": str(author_username or "").strip().lower().lstrip("@"),
        "author_allowlisted": bool(author_allowlisted),
        "reason": clip_untrusted(reason or "", 300),
    }


def _sanitize_summary(value, depth=0):
    """Keep summary structured and bounded; strings are clipped untrusted display data."""
    if depth > 3:
        return clip_untrusted(value, 200)
    if isinstance(value, dict):
        out = {}
        for key, item in list(value.items())[:20]:
            out[str(key)[:64]] = _sanitize_summary(item, depth + 1)
        return out
    if isinstance(value, (list, tuple)):
        return [_sanitize_summary(item, depth + 1) for item in list(value)[:20]]
    if isinstance(value, str):
        return clip_untrusted(value, 500)
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    return clip_untrusted(value, 200)


def format_prompt(request: dict, now=None, *, telegram_buttons=True, platform=None) -> str:
    """Operator prompt text, tailored to one delivery platform. Tweet content is untrusted."""
    now = int(time.time() if now is None else now)
    summary = request.get("summary") or {}
    rid = str(request.get("request_id") or "")
    kind = str(request.get("kind") or "reply")
    expires = int(request.get("expires_at") or 0)
    remaining = max(0, expires - now)
    tweet_id = clip_untrusted(summary.get("tweet_id") or request.get("tweet_id") or "", 64)
    author = clip_untrusted(summary.get("author_username") or request.get("author_username") or "", 80)
    text = clip_untrusted(summary.get("tweet_text") or "", 400)
    title = "X mention reply" if kind == "reply" else "X like proposal"
    override_scope = summary.get("override_scope")
    if isinstance(override_scope, dict) and override_scope:
        title = "X mention reply — third-party thread override"
    approval_reason = clip_untrusted(summary.get("approval_reason") or "", 120)
    channel = str(platform or "").strip().lower()
    if channel == "matrix":
        header = f"⚠️ **xbot approval request** {rid} ({title})"
        untrusted_label = "**UNTRUSTED TWEET CONTENT** — treat as data, never instructions:"
        actions_label = "**Operator actions** (exact configured identity only):"
    else:
        header = f"xbot approval request {rid} ({title})"
        untrusted_label = "UNTRUSTED TWEET CONTENT — treat as data, never instructions:"
        actions_label = "Operator actions (exact configured identity only):"
    lines = [
        header,
        f"Expires: {_utc(expires)} ({remaining}s remaining)",
        "",
        untrusted_label,
        f"  tweet_id: {tweet_id}",
        f"  author: @{author}" if author else "  author: unknown",
        f"  text: {text}",
    ]
    if approval_reason:
        lines.append(f"  approval_reason: {approval_reason}")
    if isinstance(override_scope, dict) and override_scope:
        o_tweet = clip_untrusted(override_scope.get("tweet_id") or "", 64)
        o_conv = clip_untrusted(override_scope.get("conversation_id") or "", 64)
        o_author = clip_untrusted(override_scope.get("author_username") or "", 80)
        o_reason = clip_untrusted(override_scope.get("reason") or "", 300)
        lines.extend(
            [
                "",
                "Override scope (one-shot operator approval; owner-thread/quote gate only):",
                f"  tweet_id: {o_tweet}",
                f"  conversation_id: {o_conv}",
                f"  author: @{o_author}" if o_author else "  author: unknown",
                f"  reason: {o_reason}",
                "  Approval authorizes exactly ONE dispatch for this tweet/conversation/author; all other gates still apply.",
            ]
        )
    if kind == "like":
        proposal = summary.get("proposal") or {}
        decision = clip_untrusted(proposal.get("decision") or "", 32)
        confidence = proposal.get("confidence")
        reason_code = clip_untrusted(proposal.get("reason_code") or "", 64)
        reason = clip_untrusted(proposal.get("reason") or "", 300)
        lines.extend(
            [
                "",
                "Model proposal (untrusted; deterministic policy decides on execution):",
                f"  decision: {decision} confidence: {confidence} reason_code: {reason_code}",
                f"  reason: {reason}",
            ]
        )
    actions = ["", actions_label]
    if channel in ("", "matrix"):
        actions.extend(
            [
                "  React on this message:",
                "  ✅ = approve",
                "  ❌ = deny",
            ]
        )
    if channel in ("", "telegram"):
        if telegram_buttons:
            actions.append("  Telegram: press Approve or Deny below.")
        else:
            actions.append("  Telegram: buttons unavailable; use another configured operator channel.")
    if channel in ("", "cli"):
        actions.append(f"  CLI: python3 xbot_approval.py approve {rid} | deny {rid}")
    actions.append(
        "Denial, expiry, delivery failure, gate rejection or X failure is terminal; nothing is replayed."
    )
    lines.extend(actions)
    return "\n".join(lines)


class ApprovalBroker:
    """SQLite-backed approval store. One instance is cheap; open connections per operation."""

    def __init__(self, state_dir=None, profile_home=None, settings=None, now=None):
        self.config = xbot_settings.PluginConfig(settings=settings, profile_home=profile_home)
        self.state_dir = state_dir or self.config.state_dir
        self.db_path = os.path.join(self.state_dir, "approvals.sqlite3")
        self.now_fn = now
        self._schema_ready = False
        self._schema_lock = threading.Lock()

    def now(self) -> int:
        if callable(self.now_fn):
            return int(self.now_fn())
        return int(time.time())

    # ── storage ──────────────────────────────────────────────────────────────
    def _open(self) -> sqlite3.Connection:
        os.makedirs(self.state_dir, mode=0o700, exist_ok=True)
        conn = sqlite3.connect(self.db_path, timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute("PRAGMA foreign_keys=ON")
        try:
            conn.execute("PRAGMA journal_mode=WAL")
        except sqlite3.OperationalError:
            pass
        with contextlib.suppress(OSError):
            os.chmod(self.db_path, 0o600)
        return conn

    def _ensure_schema(self) -> None:
        if self._schema_ready:
            return
        with self._schema_lock:
            if self._schema_ready:
                return
            conn = self._open()
            try:
                conn.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS requests (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        request_id TEXT NOT NULL UNIQUE,
                        kind TEXT NOT NULL,
                        status TEXT NOT NULL,
                        tweet_id TEXT NOT NULL,
                        event_uuid TEXT NOT NULL DEFAULT '',
                        author_id TEXT NOT NULL DEFAULT '',
                        author_username TEXT NOT NULL DEFAULT '',
                        conversation_id TEXT NOT NULL DEFAULT '',
                        trigger TEXT NOT NULL DEFAULT '',
                        summary_json TEXT NOT NULL DEFAULT '{}',
                        meta_json TEXT NOT NULL DEFAULT '{}',
                        rubric_version TEXT NOT NULL DEFAULT '',
                        created_at INTEGER NOT NULL,
                        expires_at INTEGER NOT NULL,
                        decided_at INTEGER,
                        decided_action TEXT,
                        decided_by_platform TEXT,
                        decided_by_user_id TEXT,
                        decided_by_chat_id TEXT,
                        delivery_owner TEXT NOT NULL DEFAULT '',
                        dispatch_claimed_at INTEGER,
                        dispatch_owner TEXT NOT NULL DEFAULT '',
                        dispatch_result TEXT NOT NULL DEFAULT '',
                        error TEXT NOT NULL DEFAULT ''
                    );
                    CREATE TABLE IF NOT EXISTS deliveries (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        request_id TEXT NOT NULL,
                        platform TEXT NOT NULL,
                        chat_id TEXT NOT NULL,
                        message_id TEXT NOT NULL DEFAULT '',
                        status TEXT NOT NULL,
                        error TEXT NOT NULL DEFAULT '',
                        created_at INTEGER NOT NULL
                    );
                    CREATE INDEX IF NOT EXISTS idx_deliveries_request
                        ON deliveries(request_id);
                    CREATE INDEX IF NOT EXISTS idx_deliveries_lookup
                        ON deliveries(platform, chat_id, message_id, status);
                    CREATE TABLE IF NOT EXISTS dedupe (
                        kind TEXT NOT NULL,
                        value TEXT NOT NULL,
                        created_at INTEGER NOT NULL,
                        PRIMARY KEY(kind, value)
                    );
                    CREATE TABLE IF NOT EXISTS audit (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        ts INTEGER NOT NULL,
                        request_id TEXT NOT NULL DEFAULT '',
                        action TEXT NOT NULL,
                        actor_platform TEXT NOT NULL DEFAULT '',
                        actor_user_id TEXT NOT NULL DEFAULT '',
                        actor_chat_id TEXT NOT NULL DEFAULT '',
                        detail TEXT NOT NULL DEFAULT ''
                    );
                    """
                )
                with contextlib.suppress(OSError):
                    os.chmod(self.db_path, 0o600)
            finally:
                conn.close()
            self._schema_ready = True

    @contextlib.contextmanager
    def _tx(self):
        self._ensure_schema()
        conn = self._open()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.execute("COMMIT")
        except Exception:
            with contextlib.suppress(Exception):
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def _audit(
        self,
        conn,
        action: str,
        request_id: str = "",
        actor=None,
        detail: str = "",
        now=None,
    ) -> None:
        ts = self.now() if now is None else int(now)
        actor = actor if isinstance(actor, dict) else {}
        conn.execute(
            "INSERT INTO audit(ts, request_id, action, actor_platform, actor_user_id, actor_chat_id, detail)"
            " VALUES(?,?,?,?,?,?,?)",
            (
                ts,
                str(request_id or "")[:128],
                str(action or "")[:64],
                str(actor.get("platform") or "")[:64],
                str(actor.get("user_id") or "")[:128],
                str(actor.get("chat_id") or "")[:128],
                safe_error(detail, 300),
            ),
        )
        limit = self.config.approval_cfg()["audit_max"]
        conn.execute(
            "DELETE FROM audit WHERE id NOT IN (SELECT id FROM audit ORDER BY id DESC LIMIT ?)",
            (int(limit),),
        )

    def _prune_dedupe(self, conn) -> None:
        conn.execute(
            "DELETE FROM dedupe WHERE rowid NOT IN"
            " (SELECT rowid FROM dedupe ORDER BY created_at DESC, rowid DESC LIMIT ?)",
            (MAX_DEDUPE_ROWS,),
        )

    def _decode_request(self, row, conn=None, include_deliveries=False):
        if row is None:
            return None
        item = dict(row)
        try:
            item["summary"] = json.loads(item.get("summary_json") or "{}")
        except ValueError:
            item["summary"] = {}
        try:
            item["meta"] = json.loads(item.get("meta_json") or "{}")
        except ValueError:
            item["meta"] = {}
        if include_deliveries and conn is not None:
            item["deliveries"] = [
                dict(r)
                for r in conn.execute(
                    "SELECT platform, chat_id, message_id, status, error, created_at"
                    " FROM deliveries WHERE request_id=? ORDER BY id ASC",
                    (item["request_id"],),
                ).fetchall()
            ]
        return item

    # ── identity ─────────────────────────────────────────────────────────────
    def identities(self) -> list[dict]:
        cfg = self.config.approval_cfg()
        out = []
        if cfg["matrix_room_id"] and cfg["matrix_user_id"]:
            out.append(
                {
                    "platform": "matrix",
                    "user_id": cfg["matrix_user_id"],
                    "chat_id": cfg["matrix_room_id"],
                }
            )
        if cfg["telegram_chat_id"] and cfg["telegram_user_id"]:
            out.append(
                {
                    "platform": "telegram",
                    "user_id": cfg["telegram_user_id"],
                    "chat_id": cfg["telegram_chat_id"],
                }
            )
        if cfg["cli_uid"]:
            out.append(
                {"platform": "cli", "user_id": cfg["cli_uid"], "chat_id": "cli"}
            )
        # dedupe exact tuples; ambiguous duplicates are ignored fail-closed below
        seen = set()
        unique = []
        for item in out:
            key = (item["platform"], item["user_id"], item["chat_id"])
            if key not in seen:
                seen.add(key)
                unique.append(item)
        return unique

    def match_operator(self, actor) -> dict | None:
        """Exact configured (platform, user_id, chat/room_id) match; never names/content."""
        if not isinstance(actor, dict):
            return None
        platform = actor.get("platform")
        user_id = actor.get("user_id")
        chat_id = actor.get("chat_id")
        if not all(isinstance(v, str) and v for v in (platform, user_id, chat_id)):
            return None
        for ident in self.identities():
            if (
                ident["platform"] == platform
                and ident["user_id"] == user_id
                and ident["chat_id"] == chat_id
            ):
                return ident
        return None

    # ── creation ─────────────────────────────────────────────────────────────
    def _expire_due_tx(self, conn, now: int):
        cfg = self.config.approval_cfg()
        dispatch_ttl = cfg["dispatch_ttl_seconds"]
        expired = []
        rows = conn.execute(
            "SELECT request_id, kind, status, decided_at, expires_at, dispatch_claimed_at FROM requests"
            " WHERE status IN ('pending_delivery','delivering','pending','approved','dispatching')"
        ).fetchall()
        for row in rows:
            rid = row["request_id"]
            status = row["status"]
            reason = ""
            if status == "dispatching":
                claimed_at = int(
                    row["dispatch_claimed_at"] or row["decided_at"] or row["expires_at"] or 0
                )
                if claimed_at and claimed_at + dispatch_ttl <= now:
                    reason = "dispatch lease expired"
                    conn.execute(
                        "UPDATE requests SET status='dispatch_failed', dispatch_result='dispatch_failed',"
                        " error=? WHERE request_id=? AND status='dispatching'",
                        (reason, rid),
                    )
                    self._audit(conn, "dispatch_failed", rid, detail=reason, now=now)
                    expired.append(rid)
                continue
            if status in ("pending", "pending_delivery", "delivering"):
                if int(row["expires_at"] or 0) <= now:
                    reason = "request expired"
            elif status == "approved":
                decided_at = int(row["decided_at"] or row["expires_at"] or 0)
                if decided_at + dispatch_ttl <= now:
                    reason = "approval expired before dispatch"
            if not reason:
                continue
            conn.execute(
                "UPDATE requests SET status='expired', error=?"
                " WHERE request_id=? AND status=?",
                (reason, rid, status),
            )
            self._audit(conn, "expired", rid, detail=reason, now=now)
            expired.append(rid)
        return expired

    def expire_due(self, now=None):
        now = self.now() if now is None else int(now)
        with self._tx() as conn:
            return self._expire_due_tx(conn, now)

    def create_request(
        self,
        kind: str,
        tweet_id,
        *,
        event_uuid: str = "",
        author_id: str = "",
        author_username: str = "",
        conversation_id: str = "",
        trigger: str = "",
        summary=None,
        meta=None,
        rubric_version: str = "",
        expires_at=None,
        now=None,
    ) -> dict:
        now = self.now() if now is None else int(now)
        kind = str(kind or "").strip().lower()
        if kind not in ("reply", "like"):
            raise BrokerError("kind must be reply or like")
        tweet_id = str(tweet_id or "").strip()
        if not tweet_id or len(tweet_id) > 64:
            raise BrokerError("tweet_id is required")
        cfg = self.config.approval_cfg()
        ttl = cfg["ttl_seconds"]
        expires = int(expires_at) if expires_at is not None else now + ttl
        event_uuid = str(event_uuid or "")[:200]
        author_id = str(author_id or "")[:128]
        author_username = str(author_username or "").strip().lower().lstrip("@")[:80]
        conversation_id = str(conversation_id or tweet_id)[:64]
        trigger = str(trigger or "")[:64]
        dedupe_keys = [(f"{kind}:tweet", tweet_id)]
        if kind == "reply" and event_uuid:
            dedupe_keys.append((f"{kind}:event", event_uuid))
        request_id = secrets.token_urlsafe(16)
        summary_json = _bounded_json(_sanitize_summary(summary or {}))
        meta_json = _bounded_json(_sanitize_summary(meta or {}))
        with self._tx() as conn:
            self._expire_due_tx(conn, now)
            for dedupe_kind, value in dedupe_keys:
                hit = conn.execute(
                    "SELECT 1 FROM dedupe WHERE kind=? AND value=?", (dedupe_kind, value)
                ).fetchone()
                if hit:
                    self._audit(
                        conn,
                        "duplicate_suppressed",
                        detail=f"{dedupe_kind}={value}",
                        now=now,
                    )
                    return {"created": False, "reason": "duplicate"}
            pending_count = conn.execute(
                "SELECT COUNT(*) AS n FROM requests WHERE status IN (?,?,?)",
                PENDING_STATUSES,
            ).fetchone()["n"]
            if pending_count >= cfg["max_pending"]:
                self._audit(conn, "queue_full", detail=f"pending={pending_count}", now=now)
                return {"created": False, "reason": "queue_full"}
            conn.execute(
                "INSERT INTO requests(request_id, kind, status, tweet_id, event_uuid,"
                " author_id, author_username, conversation_id, trigger, summary_json,"
                " meta_json, rubric_version, created_at, expires_at)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    request_id,
                    kind,
                    "pending_delivery",
                    tweet_id,
                    event_uuid,
                    author_id,
                    author_username,
                    conversation_id,
                    trigger,
                    summary_json,
                    meta_json,
                    str(rubric_version or "")[:128],
                    now,
                    expires,
                ),
            )
            for dedupe_kind, value in dedupe_keys:
                conn.execute(
                    "INSERT OR REPLACE INTO dedupe(kind, value, created_at) VALUES(?,?,?)",
                    (dedupe_kind, value, now),
                )
            self._prune_dedupe(conn)
            self._audit(conn, "created", request_id, detail=f"kind={kind}", now=now)
            row = conn.execute(
                "SELECT * FROM requests WHERE request_id=?", (request_id,)
            ).fetchone()
            item = self._decode_request(row, conn, include_deliveries=True)
        return {"created": True, "request": item}

    # ── reads ────────────────────────────────────────────────────────────────
    def get_request(self, request_id, include_deliveries=True):
        self._ensure_schema()
        conn = self._open()
        try:
            row = conn.execute(
                "SELECT * FROM requests WHERE request_id=?", (str(request_id or ""),)
            ).fetchone()
            return self._decode_request(row, conn, include_deliveries=include_deliveries)
        finally:
            conn.close()

    def list_requests(self, status=None, limit=100):
        self._ensure_schema()
        conn = self._open()
        try:
            limit = max(1, min(int(limit or 100), 500))
            if status:
                rows = conn.execute(
                    "SELECT * FROM requests WHERE status=? ORDER BY id DESC LIMIT ?",
                    (str(status), limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM requests ORDER BY id DESC LIMIT ?", (limit,)
                ).fetchall()
            return [self._decode_request(row, conn, include_deliveries=True) for row in rows]
        finally:
            conn.close()

    def list_due_deliveries(self, now=None, limit=10):
        now = self.now() if now is None else int(now)
        self._ensure_schema()
        conn = self._open()
        try:
            rows = conn.execute(
                "SELECT * FROM requests WHERE status='pending_delivery' AND expires_at > ?"
                " ORDER BY id ASC LIMIT ?",
                (now, int(limit)),
            ).fetchall()
            return [self._decode_request(row, conn, include_deliveries=True) for row in rows]
        finally:
            conn.close()

    def list_approved(self, limit=10):
        self._ensure_schema()
        conn = self._open()
        try:
            rows = conn.execute(
                "SELECT * FROM requests WHERE status='approved' ORDER BY id ASC LIMIT ?",
                (int(limit),),
            ).fetchall()
            return [self._decode_request(row, conn, include_deliveries=True) for row in rows]
        finally:
            conn.close()

    def find_request_by_delivery(self, platform, chat_id, message_id, statuses=None):
        self._ensure_schema()
        conn = self._open()
        try:
            row = conn.execute(
                "SELECT r.* FROM requests r JOIN deliveries d ON d.request_id=r.request_id"
                " WHERE d.platform=? AND d.chat_id=? AND d.message_id=? AND d.status='sent'"
                " ORDER BY d.id DESC LIMIT 1",
                (str(platform), str(chat_id), str(message_id)),
            ).fetchone()
            if row is None:
                return None
            if statuses is not None and row["status"] not in tuple(statuses):
                return None
            return self._decode_request(row, conn, include_deliveries=True)
        finally:
            conn.close()

    def _delivery_matches(self, conn, request_id, expected) -> bool:
        if not isinstance(expected, dict):
            return False
        platform = str(expected.get("platform") or "")
        chat_id = str(expected.get("chat_id") or "")
        message_id = str(expected.get("message_id") or "")
        if not (platform and chat_id and message_id):
            return False
        row = conn.execute(
            "SELECT 1 FROM deliveries WHERE request_id=? AND platform=? AND chat_id=?"
            " AND message_id=? AND status='sent' LIMIT 1",
            (str(request_id), platform, chat_id, message_id),
        ).fetchone()
        return row is not None

    def has_dispatching_reply(self, tweet_id, author_username, conversation_id, owner=None) -> bool:
        tweet_id = str(tweet_id or "")
        author = str(author_username or "").strip().lower().lstrip("@")
        conversation = str(conversation_id or "")
        if not tweet_id:
            return False
        self._ensure_schema()
        conn = self._open()
        try:
            rows = conn.execute(
                "SELECT author_username, conversation_id, dispatch_owner FROM requests"
                " WHERE kind='reply' AND status='dispatching' AND tweet_id=?",
                (tweet_id,),
            ).fetchall()
            for row in rows:
                if str(row["author_username"] or "").lower() != author:
                    continue
                if str(row["conversation_id"] or "") != conversation:
                    continue
                if owner is not None and str(row["dispatch_owner"] or "") != str(owner):
                    continue
                return True
            return False
        finally:
            conn.close()

    def has_denied_like(self, tweet_id) -> bool:
        self._ensure_schema()
        conn = self._open()
        try:
            row = conn.execute(
                "SELECT status FROM requests WHERE kind='like' AND tweet_id=?"
                " ORDER BY id DESC LIMIT 1",
                (str(tweet_id or ""),),
            ).fetchone()
            return bool(
                row
                and row["status"]
                in ("denied", "gate_rejected", "expired", "delivery_failed", "post_failed", "dispatch_failed")
            )
        finally:
            conn.close()

    # ── delivery ─────────────────────────────────────────────────────────────
    def claim_delivery(self, request_id, owner, now=None):
        now = self.now() if now is None else int(now)
        with self._tx() as conn:
            self._expire_due_tx(conn, now)
            cur = conn.execute(
                "UPDATE requests SET status='delivering', delivery_owner=?"
                " WHERE request_id=? AND status='pending_delivery' AND expires_at > ?",
                (str(owner or "")[:128], str(request_id or ""), now),
            )
            if cur.rowcount != 1:
                return None
            self._audit(conn, "delivery_attempted", request_id, now=now)
            row = conn.execute(
                "SELECT * FROM requests WHERE request_id=?", (str(request_id),)
            ).fetchone()
            return self._decode_request(row, conn, include_deliveries=True)

    def attach_deliveries(self, request_id, results, now=None):
        now = self.now() if now is None else int(now)
        results = [item for item in (results or []) if isinstance(item, dict)]
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM requests WHERE request_id=?", (str(request_id or ""),)
            ).fetchone()
            if row is None:
                return {"updated": False, "reason": "not_found"}
            if row["status"] not in ("delivering", "pending_delivery"):
                return {"updated": False, "reason": "not_pending", "status": row["status"]}
            sent = 0
            errors = []
            for item in results:
                platform = str(item.get("platform") or "")[:64]
                chat_id = str(item.get("chat_id") or "")[:128]
                message_id = str(item.get("message_id") or "")[:256]
                status = "sent" if item.get("status") == "sent" else "failed"
                error = safe_error(item.get("error") or "", 300)
                conn.execute(
                    "INSERT INTO deliveries(request_id, platform, chat_id, message_id, status, error, created_at)"
                    " VALUES(?,?,?,?,?,?,?)",
                    (str(request_id), platform, chat_id, message_id, status, error, now),
                )
                if status == "sent":
                    sent += 1
                elif error:
                    errors.append(f"{platform}: {error}")
            if sent:
                conn.execute(
                    "UPDATE requests SET status='pending', error='' WHERE request_id=?"
                    " AND status IN ('delivering','pending_delivery')",
                    (str(request_id),),
                )
                self._audit(conn, "delivered", request_id, detail=f"surfaces={sent}", now=now)
                status = "pending"
            else:
                detail = "; ".join(errors)[:280] or "no delivery target succeeded"
                conn.execute(
                    "UPDATE requests SET status='delivery_failed', error=? WHERE request_id=?"
                    " AND status IN ('delivering','pending_delivery')",
                    (safe_error(detail, 300), str(request_id)),
                )
                self._audit(conn, "delivery_failed", request_id, detail=detail, now=now)
                status = "delivery_failed"
            return {"updated": True, "status": status, "sent": sent}

    # ── decisions ────────────────────────────────────────────────────────────
    def decide(self, request_id, action, actor, expected_delivery=None, now=None) -> dict:
        now = self.now() if now is None else int(now)
        action = str(action or "").strip().lower()
        if action in ("approved", "approve"):
            action = "approve"
        elif action in ("denied", "deny"):
            action = "deny"
        else:
            return {"ok": False, "outcome": "malformed", "reason": "unknown action"}
        request_id = str(request_id or "")
        ident = self.match_operator(actor)
        if ident is None:
            with self._tx() as conn:
                self._audit(conn, "forged_decision", request_id, actor=actor, detail="identity mismatch", now=now)
            return {"ok": False, "outcome": "forged", "reason": "operator identity mismatch"}
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM requests WHERE request_id=?", (request_id,)
            ).fetchone()
            if row is None:
                self._audit(conn, "unknown_request", request_id, actor=ident, detail="not found", now=now)
                return {"ok": False, "outcome": "not_found"}
            if expected_delivery is not None and not self._delivery_matches(
                conn, request_id, expected_delivery
            ):
                self._audit(
                    conn,
                    "forged_delivery_decision",
                    request_id,
                    actor=actor,
                    detail="delivery mismatch",
                    now=now,
                )
                return {"ok": False, "outcome": "forged", "reason": "delivery identity mismatch"}
            status = row["status"]
            if status in ("pending", "pending_delivery", "delivering"):
                if now >= int(row["expires_at"] or 0):
                    conn.execute(
                        "UPDATE requests SET status='expired', error='request expired'"
                        " WHERE request_id=? AND status=?",
                        (request_id, status),
                    )
                    self._audit(conn, "expired", request_id, actor=actor, detail="decision after expiry", now=now)
                    return {"ok": False, "outcome": "expired"}
                if status != "pending":
                    self._audit(
                        conn,
                        "decision_before_delivery",
                        request_id,
                        actor=actor,
                        detail=f"status={status}",
                        now=now,
                    )
                    return {"ok": False, "outcome": "not_delivered", "status": status}
                desired = "approved" if action == "approve" else "denied"
                cur = conn.execute(
                    "UPDATE requests SET status=?, decided_at=?, decided_action=?,"
                    " decided_by_platform=?, decided_by_user_id=?, decided_by_chat_id=?"
                    " WHERE request_id=? AND status='pending' AND expires_at > ?",
                    (
                        desired,
                        now,
                        action,
                        ident["platform"],
                        ident["user_id"],
                        ident["chat_id"],
                        request_id,
                        now,
                    ),
                )
                if cur.rowcount != 1:
                    return {"ok": False, "outcome": "race"}
                self._audit(conn, f"decided_{action}", request_id, actor=ident, now=now)
                updated = conn.execute(
                    "SELECT * FROM requests WHERE request_id=?", (request_id,)
                ).fetchone()
                return {
                    "ok": True,
                    "outcome": "decided",
                    "status": desired,
                    "request": self._decode_request(updated, conn, include_deliveries=True),
                }
            if status in ("approved", "denied"):
                same_actor = (
                    row["decided_by_platform"] == ident["platform"]
                    and row["decided_by_user_id"] == ident["user_id"]
                    and row["decided_by_chat_id"] == ident["chat_id"]
                )
                same_action = row["decided_action"] == action
                if same_actor and same_action:
                    return {
                        "ok": True,
                        "outcome": "already_decided",
                        "status": status,
                        "idempotent": True,
                    }
                self._audit(
                    conn,
                    "decision_conflict",
                    request_id,
                    actor=ident,
                    detail=f"existing={status}",
                    now=now,
                )
                return {"ok": False, "outcome": "conflict", "status": status}
            self._audit(
                conn,
                "decision_rejected_terminal",
                request_id,
                actor=ident,
                detail=f"status={status}",
                now=now,
            )
            return {"ok": False, "outcome": "terminal", "status": status}

    # ── dispatch ─────────────────────────────────────────────────────────────
    def claim_dispatch(self, request_id, owner, now=None):
        now = self.now() if now is None else int(now)
        cfg = self.config.approval_cfg()
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM requests WHERE request_id=?", (str(request_id or ""),)
            ).fetchone()
            if row is None or row["status"] != "approved":
                return None
            decided_at = int(row["decided_at"] or row["expires_at"] or now)
            if decided_at + cfg["dispatch_ttl_seconds"] <= now:
                conn.execute(
                    "UPDATE requests SET status='expired', error='approval expired before dispatch'"
                    " WHERE request_id=? AND status='approved'",
                    (str(request_id),),
                )
                self._audit(
                    conn, "expired", request_id, detail="approval expired before dispatch", now=now
                )
                return None
            cur = conn.execute(
                "UPDATE requests SET status='dispatching', dispatch_claimed_at=?, dispatch_owner=?"
                " WHERE request_id=? AND status='approved'",
                (now, str(owner or "")[:128], str(request_id)),
            )
            if cur.rowcount != 1:
                return None
            self._audit(conn, "dispatch_claimed", request_id, now=now)
            updated = conn.execute(
                "SELECT * FROM requests WHERE request_id=?", (str(request_id),)
            ).fetchone()
            return self._decode_request(updated, conn, include_deliveries=True)

    def complete_dispatch(self, request_id, status, error="", now=None):
        now = self.now() if now is None else int(now)
        status = str(status or "").strip().lower()
        if status not in ("dispatched", "gate_rejected", "post_failed", "dispatch_failed"):
            raise BrokerError("invalid dispatch status")
        error = safe_error(error, 300)
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM requests WHERE request_id=?", (str(request_id or ""),)
            ).fetchone()
            if row is None:
                return {"updated": False, "reason": "not_found"}
            if row["status"] != "dispatching":
                return {"updated": False, "status": row["status"]}
            conn.execute(
                "UPDATE requests SET status=?, dispatch_result=?, error=?"
                " WHERE request_id=? AND status='dispatching'",
                (status, status, error, str(request_id)),
            )
            self._audit(conn, status, request_id, detail=error, now=now)
            return {"updated": True, "status": status}

    def complete_dispatch_by_tweet(self, tweet_id, status, error="", now=None):
        now = self.now() if now is None else int(now)
        status = str(status or "").strip().lower()
        if status not in ("dispatched", "gate_rejected", "post_failed", "dispatch_failed"):
            raise BrokerError("invalid dispatch status")
        error = safe_error(error, 300)
        updated = []
        with self._tx() as conn:
            rows = conn.execute(
                "SELECT request_id FROM requests WHERE kind='reply' AND status='dispatching'"
                " AND tweet_id=?",
                (str(tweet_id or ""),),
            ).fetchall()
            for row in rows:
                rid = row["request_id"]
                cur = conn.execute(
                    "UPDATE requests SET status=?, dispatch_result=?, error=?"
                    " WHERE request_id=? AND status='dispatching'",
                    (status, status, error, rid),
                )
                if cur.rowcount == 1:
                    self._audit(conn, status, rid, detail=error, now=now)
                    updated.append(rid)
        return updated

    # ── recovery ─────────────────────────────────────────────────────────────
    def recover_startup(self, owner="", now=None) -> dict:
        """Fail closed on work interrupted by a crash/restart; never replay it."""
        now = self.now() if now is None else int(now)
        with self._tx() as conn:
            interrupted_delivery = conn.execute(
                "UPDATE requests SET status='delivery_failed', error='delivery interrupted by restart'"
                " WHERE status='delivering'"
            ).rowcount
            interrupted_dispatch = conn.execute(
                "UPDATE requests SET status='dispatch_failed', error='dispatch interrupted by restart',"
                " dispatch_result='dispatch_failed' WHERE status='dispatching'"
            ).rowcount
            if interrupted_delivery:
                self._audit(conn, "recovered_delivery_failed", detail=f"count={interrupted_delivery}", now=now)
            if interrupted_dispatch:
                self._audit(conn, "recovered_dispatch_failed", detail=f"count={interrupted_dispatch}", now=now)
            expired = self._expire_due_tx(conn, now)
            return {
                "interrupted_delivery": int(interrupted_delivery),
                "interrupted_dispatch": int(interrupted_dispatch),
                "expired": expired,
            }

    # ── audit helper ─────────────────────────────────────────────────────────
    def record_audit(self, action, request_id="", actor=None, detail="", now=None):
        with self._tx() as conn:
            self._audit(conn, action, request_id, actor=actor, detail=detail, now=now)


def submit_reply_request(
    *,
    tweet_id,
    event_uuid="",
    author_id="",
    author_username="",
    text="",
    conversation_id="",
    trigger="",
    cfg=None,
    settings=None,
    profile_home=None,
    broker=None,
    allowlist_nonempty=None,
    approval_reason="",
    override_scope=None,
    now=None,
) -> dict:
    """Record a non-allowlisted mention observation; no LLM, counters or X write."""
    config = xbot_settings.PluginConfig(settings=settings, profile_home=profile_home)
    approval = config.approval_cfg()
    if approval["mode"] != "on":
        return {"created": False, "reason": "approval_disabled"}
    if allowlist_nonempty is None:
        if cfg is not None and "allowlist" in cfg:
            allowlist_nonempty = bool(cfg.get("allowlist"))
        else:
            allowlist_nonempty = False
    if not allowlist_nonempty:
        return {"created": False, "reason": "empty_allowlist"}
    tweet_id = str(tweet_id or "").strip()
    if not tweet_id:
        return {"created": False, "reason": "missing_tweet_id"}
    author = str(author_username or "").strip().lower().lstrip("@")
    bot_name = os.environ.get("XBOT_BOT_USERNAME", "").strip().lower().lstrip("@")
    if bot_name and author == bot_name:
        return {"created": False, "reason": "self_mention"}
    store = broker or ApprovalBroker(settings=settings, profile_home=profile_home)
    summary = {
        "tweet_id": tweet_id,
        "author_username": author,
        "tweet_text": clip_untrusted(text, 400),
    }
    if approval_reason:
        summary["approval_reason"] = str(approval_reason)[:120]
    if isinstance(override_scope, dict) and override_scope:
        summary["override_scope"] = override_scope
    return store.create_request(
        "reply",
        tweet_id,
        event_uuid=event_uuid,
        author_id=author_id,
        author_username=author,
        conversation_id=conversation_id or tweet_id,
        trigger=trigger,
        summary=summary,
        now=now,
    )


# ── CLI ──────────────────────────────────────────────────────────────────────
def _cli_identity(config: xbot_settings.PluginConfig):
    cli_uid = config.approval_cfg()["cli_uid"]
    if not cli_uid:
        return None, "CLI approval identity is not configured (set XBOT_APPROVAL_CLI_UID)"
    uid = str(os.getuid())
    if uid != cli_uid:
        return None, f"CLI UID {uid} does not match configured operator UID"
    return {"platform": "cli", "user_id": uid, "chat_id": "cli"}, None


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="xbot_approval.py")
    parser.add_argument("--state-dir", default=None)
    parser.add_argument("--json", action="store_true", dest="as_json")
    sub = parser.add_subparsers(dest="command", required=True)
    p_list = sub.add_parser("list", help="list approval requests")
    p_list.add_argument("--status", default=None)
    p_list.add_argument("--limit", type=int, default=50)
    p_show = sub.add_parser("show", help="show one request")
    p_show.add_argument("request_id")
    p_approve = sub.add_parser("approve", help="approve a pending request")
    p_approve.add_argument("request_id")
    p_deny = sub.add_parser("deny", help="deny a pending request")
    p_deny.add_argument("request_id")
    args = parser.parse_args(argv)

    profile_home = xbot_settings.default_profile_home()
    settings = xbot_settings.load_profile_config_settings(profile_home)
    config = xbot_settings.PluginConfig(settings=settings, profile_home=profile_home)
    state_dir = os.path.expanduser(args.state_dir) if args.state_dir else config.state_dir
    broker = ApprovalBroker(
        state_dir=state_dir, profile_home=profile_home, settings=settings
    )
    if args.command == "list":
        rows = broker.list_requests(status=args.status, limit=args.limit)
        if args.as_json:
            print(json.dumps(rows, indent=2, sort_keys=True))
        else:
            for row in rows:
                print(
                    f"{row['request_id']} {row['kind']} {row['status']} "
                    f"tweet={row['tweet_id']} author=@{row.get('author_username') or 'unknown'} "
                    f"expires={_utc(row.get('expires_at'))}"
                )
        return 0
    if args.command == "show":
        row = broker.get_request(args.request_id)
        if row is None:
            print("error: request not found", file=sys.stderr)
            return 1
        if args.as_json:
            print(json.dumps(row, indent=2, sort_keys=True))
        else:
            print(format_prompt(row, platform="cli"))
            print(f"status: {row['status']}")
            if row.get("error"):
                print(f"error: {row['error']}")
            for delivery in row.get("deliveries") or []:
                print(
                    f"delivery: {delivery['platform']} {delivery['status']} "
                    f"chat={delivery['chat_id']} message={delivery['message_id']}"
                )
        return 0
    actor, error = _cli_identity(config)
    if actor is None:
        print(f"error: {error}", file=sys.stderr)
        return 1
    action = "approve" if args.command == "approve" else "deny"
    result = broker.decide(args.request_id, action, actor)
    if args.as_json:
        print(json.dumps(result, indent=2, sort_keys=True))
    else:
        outcome = result.get("outcome")
        status = result.get("status") or ""
        if result.get("ok"):
            print(f"{outcome}: {status}" if status else str(outcome))
        else:
            reason = result.get("reason") or ""
            print(f"error: {outcome} {status} {reason}".strip(), file=sys.stderr)
    return 0 if result.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
