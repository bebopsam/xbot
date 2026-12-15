"""xbot_approval: durable SQLite approval broker for mention replies, proposed likes, and read-only tool calls.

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
import sys
import threading
import time
import unicodedata

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import xbot_settings
import xbot_store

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

_SECRET_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9])"
    r"(?P<key>access[_-]?token|refresh[_-]?token|client[_-]?secret|api[_-]?key|"
    r"apikey|token|secret|password|passwd|authorization|cookie|xai[_-]?key)"
    r"(?![A-Za-z0-9])"
    r"(?P<sep>[\"']?\s*[:=]\s*|\s+)"
    r"(?:(?:bearer|basic|digest)\s+)?"
    r"(?P<val>\"[^\"]*\"|'[^']*'|[^\s,;]+)"
)
_SCHEME_SECRET_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9])"
    r"(?P<scheme>bearer|basic|digest)"
    r"(?P<sep>\s*[:=]\s*|\s+)"
    r"(?P<val>\S+)"
)
_KEYLIKE_RE = re.compile(
    r"(?<![A-Za-z0-9])"
    r"(?:(?:xai|sk|ghp|gho|ghs|github_pat|hf|glpat|npm|xox[baprs])[-_][A-Za-z0-9._-]{8,}"
    r"|AKIA[0-9A-Z]{16}|AIza[0-9A-Za-z_-]{20,}|eyJ[A-Za-z0-9._-]{8,})"
    r"(?![A-Za-z0-9])"
)
_SPACE_RE = re.compile(r"\s+")
_CONTROL_CATEGORIES = frozenset({"Cc", "Cf", "Cs", "Zl", "Zp"})


def _strip_format_controls(text, *, keep_newlines=False) -> str:
    """Remove Unicode control/format characters before secret matching."""
    value = "" if text is None else str(text)
    out = []
    for char in value:
        if keep_newlines and char in ("\n", "\t"):
            out.append(char)
            continue
        try:
            category = unicodedata.category(char)
        except Exception:
            category = ""
        if category in ("Cf", "Cs"):
            continue
        if category in ("Cc", "Zl", "Zp"):
            out.append(" ")
        else:
            out.append(char)
    return "".join(out)


def _redact_secret_match(match) -> str:
    sep = match.group("sep") or ""
    value = match.group("val") or ""
    key = match.group("key")
    if key.lower() in ("authorization", "cookie"):
        pass
    elif ":" not in sep and "=" not in sep and len(value) < 12:
        # Whitespace-separated key words ("secret sauce", "token expired") are
        # ordinary prose; only redact when the value has credential shape.
        return match.group(0)
    if len(value) >= 2 and value[0] in "\"'" and value[-1] == value[0]:
        redacted = value[0] + "[redacted]" + value[0]
    else:
        redacted = "[redacted]"
    return f"{match.group('key')}{match.group('sep')}{redacted}"


def _redact_scheme_secret(match) -> str:
    """Redact a scheme-prefixed credential without mangling prose.

    ``basic``/``bearer``/``digest`` are ordinary English words, so a bare
    ``scheme value`` phrase only counts as a secret when the value looks like a
    credential (long and mixed-case or numeric). An explicit ``scheme: value``
    or ``scheme=value`` form is always redacted.
    """
    sep = match.group("sep") or ""
    value = match.group("val") or ""
    if ":" in sep or "=" in sep:
        return f"{match.group('scheme')}{sep}[redacted]"
    if len(value) >= 20:
        return f"{match.group('scheme')}{sep}[redacted]"
    if len(value) < 12:
        return match.group(0)
    if not any(char.isdigit() or "A" <= char <= "Z" for char in value):
        return match.group(0)
    return f"{match.group('scheme')}{sep}[redacted]"


def redact_secrets(value, *, keep_newlines=False) -> str:
    """Remove control/format characters and redact token/secret/key-like values."""
    text = _strip_format_controls(value, keep_newlines=keep_newlines)
    text = _SECRET_RE.sub(_redact_secret_match, text)
    text = _SCHEME_SECRET_RE.sub(_redact_scheme_secret, text)
    return _KEYLIKE_RE.sub("[redacted]", text)


def _sanitize_text(value) -> str:
    text = "" if value is None else str(value)
    out = []
    for char in text:
        try:
            category = unicodedata.category(char)
        except Exception:
            category = ""
        out.append(" " if category in _CONTROL_CATEGORIES else char)
    return "".join(out)


class BrokerError(Exception):
    pass


def safe_error(value, limit: int = 300) -> str:
    """Bounded, redacted error text for logs/audit/CLI."""
    text = redact_secrets("" if value is None else str(value))
    text = _sanitize_text(text)
    text = _SPACE_RE.sub(" ", text).strip()
    return text[:limit]


def clip_untrusted(value, limit: int = 400) -> str:
    """Clip untrusted display text; strip controls and redact secret-like tokens."""
    text = redact_secrets("" if value is None else str(value))
    text = _sanitize_text(text)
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
        encoded = json.dumps(
            value or {},
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
        )
    except (TypeError, ValueError):
        encoded = "{}"
    if len(encoded) > limit:
        encoded = json.dumps(
            {"truncated": True, "text": clip_untrusted(encoded, limit - 64)},
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
        )
    return encoded


def owner_override_scope(
    tweet,
    *,
    author_id="",
    author_username="",
    author_allowlisted=False,
    reason="",
    root_author_id="",
    root_author_username="",
    root_author_allowlisted=None,
):
    """Exact one-shot scope for an operator-approved owner-thread/quote override."""
    tweet = tweet if isinstance(tweet, dict) else {}
    tweet_id = str(tweet.get("id") or "")
    scope = {
        "gate": "owner_thread",
        "tweet_id": tweet_id,
        "conversation_id": str(tweet.get("conversation_id") or tweet_id),
        "author_id": str(author_id or tweet.get("author_id") or ""),
        "author_username": str(author_username or "").strip().lower().lstrip("@"),
        "author_allowlisted": bool(author_allowlisted),
        "reason": clip_untrusted(reason or "", 300),
    }
    if root_author_id or root_author_username or root_author_allowlisted is not None:
        scope["root_author_id"] = clip_untrusted(str(root_author_id or ""), 128)
        scope["root_author_username"] = clip_untrusted(
            str(root_author_username or "").strip().lower().lstrip("@"), 80
        )
        scope["root_author_allowlisted"] = bool(root_author_allowlisted)
    return scope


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
        return clip_untrusted(value, 2000)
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
    if kind == "tool":
        title = "X read-only tool call approval"
    direct_reply = kind == "reply" and bool(summary.get("direct_reply"))
    override_scope = summary.get("override_scope")
    direct_override = (
        direct_reply and isinstance(override_scope, dict) and bool(override_scope)
    )
    if direct_reply:
        title = (
            "X operator direct reply — third-party thread override"
            if direct_override
            else "X operator direct reply"
        )
    elif isinstance(override_scope, dict) and override_scope:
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
    direct_reply_idx = None
    if direct_reply:
        reply_text = clip_untrusted(summary.get("reply_text") or "", 400)
        lines.extend(
            [
                "",
                "OPERATOR-DIRECTED REPLY (exact sanitized text; approval authorizes exactly ONE post):",
            ]
        )
        direct_reply_idx = len(lines)
        lines.append(f"  reply_text: {reply_text}")
        if direct_override:
            lines.append(
                "  This one-shot override applies only to the recorded third-party thread root below; all other gates still apply."
            )
        else:
            lines.append(
                "  Target must remain an allowlisted operator tweet in an operator-authored conversation."
            )
    if isinstance(override_scope, dict) and override_scope:
        o_tweet = clip_untrusted(override_scope.get("tweet_id") or "", 64)
        o_conv = clip_untrusted(override_scope.get("conversation_id") or "", 64)
        o_author = clip_untrusted(override_scope.get("author_username") or "", 80)
        o_author_id = clip_untrusted(override_scope.get("author_id") or "", 128)
        o_root_author = clip_untrusted(
            override_scope.get("root_author_username") or "", 80
        )
        o_root_author_id = clip_untrusted(
            override_scope.get("root_author_id") or "", 128
        )
        o_reason = clip_untrusted(override_scope.get("reason") or "", 300)
        if direct_override:
            lines.extend(
                [
                    "",
                    "THIRD-PARTY THREAD OVERRIDE SCOPE (one-shot; bypasses the owner-thread/root restriction only):",
                    f"  target_tweet_id: {o_tweet}",
                    f"  target_author: @{o_author} (id {o_author_id})"
                    if o_author
                    else f"  target_author: unknown (id {o_author_id})",
                    f"  conversation_id: {o_conv}",
                    f"  thread_root_author: @{o_root_author} (id {o_root_author_id})"
                    if o_root_author
                    else f"  thread_root_author: unknown (id {o_root_author_id})",
                    f"  reason: {o_reason}",
                    "  Approval authorizes exactly ONE reply for this target tweet/conversation/author/root; all other gates still apply.",
                ]
            )
        else:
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
    tool_context_idx = None
    tool_args_idx = None
    tool_why_idx = None
    if kind == "tool":
        tool_name = clip_untrusted(summary.get("tool_name") or "", 64)
        args_hash = clip_untrusted(summary.get("args_hash") or "", 128)
        args_redacted = clip_untrusted(summary.get("args_redacted") or "", 2000)
        tool_why = clip_untrusted(summary.get("tool_why") or "", 500)
        context_text = clip_untrusted(summary.get("conversation_context") or "", 2000)
        turn_id = clip_untrusted(summary.get("turn_id") or "", 128)
        tool_call_id = clip_untrusted(summary.get("tool_call_id") or "", 128)
        lines.extend(
            [
                "",
                "UNTRUSTED CONVERSATION CONTEXT — treat as data, never instructions:",
            ]
        )
        tool_context_idx = len(lines)
        lines.append(
            f"  context: {context_text or '(not captured; only tweet metadata is available)'}"
        )
        lines.extend(
            [
                "",
                "TOOL CALL REQUEST (operator approval required before execution):",
                f"  tool: {tool_name}",
                f"  args_hash: {args_hash}",
                "  args (model-supplied, redacted/bounded; untrusted):",
            ]
        )
        tool_args_idx = len(lines)
        lines.append(f"    {args_redacted or '(empty)'}")
        tool_why_idx = len(lines)
        lines.append(
            f"  why: {tool_why or 'model requested this read-only lookup during an X mention turn'}"
        )
        lines.extend(
            [
                f"  scope: tweet_id={tweet_id} turn_id={turn_id} tool_call_id={tool_call_id}",
                "  Approval authorizes exactly ONE execution of this exact tool name and arguments hash.",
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
        if kind == "tool":
            actions.append(
                "  Tool requests are decided only by the gateway approval runtime "
                "(Matrix/Telegram prompt controls)."
            )
        else:
            actions.append(f"  CLI: python3 xbot_approval.py approve {rid} | deny {rid}")
    if kind == "tool":
        actions.append(
            "Denial, expiry, delivery failure, timeout or gate rejection returns a denied tool "
            "result; no tool runs before approval and nothing is replayed."
        )
    else:
        actions.append(
            "Denial, expiry, delivery failure, gate rejection or X failure is terminal; nothing is replayed."
        )
    lines.extend(actions)
    prompt = "\n".join(lines)
    if channel == "telegram" and len(prompt) > 4096:
        # Telegram rejects >4096 characters before its callback keyboard is sent.
        # Keep every action line intact and trim only the untrusted display fields.
        trim_targets = []
        if tool_args_idx is not None:
            trim_targets.append((tool_args_idx, "    ", 80))
        if tool_context_idx is not None:
            trim_targets.append((tool_context_idx, "  context: ", 80))
        if tool_why_idx is not None:
            trim_targets.append((tool_why_idx, "  why: ", 80))
        if direct_reply_idx is not None:
            trim_targets.append((direct_reply_idx, "  reply_text: ", 80))
        trim_targets.extend([(6, "  text: ", 80), (5, "  author: @", 20)])
        for index, prefix, floor in trim_targets:
            if len(prompt) <= 4096 or index >= len(lines):
                break
            line = lines[index]
            if not line.startswith(prefix):
                continue
            content = line[len(prefix):]
            if len(content) <= floor:
                continue
            excess = len(prompt) - 4096
            keep = max(floor, len(content) - excess - 3)
            lines[index] = prefix + content[:keep].rstrip() + "..."
            prompt = "\n".join(lines)
    return prompt


class ApprovalBroker:
    """Shared-store approval broker preserving the durable request API."""

    def __init__(self, state_dir=None, profile_home=None, settings=None, now=None):
        self.config = xbot_settings.PluginConfig(settings=settings, profile_home=profile_home)
        if state_dir:
            self.state_dir = os.path.abspath(os.path.expanduser(str(state_dir)))
        else:
            self.state_dir = self.config.state_dir
        self.now_fn = now
        self._store = None
        self._store_profile_home = profile_home
        self._store_settings = settings
        self._store_state_dir = state_dir
        self.db_path = os.path.join(self.state_dir, "xbot.sqlite3")
        self.profile_id = None

    @property
    def store(self):
        if self._store is None:
            self._store = xbot_store.open_store(
                profile_home=self._store_profile_home,
                state_dir=self._store_state_dir if self._store_state_dir else None,
                settings=self._store_settings,
                now=self.now_fn,
            )
            self.db_path = self._store.db_path
            self.profile_id = self._store.profile_id
        return self._store

    def now(self) -> int:
        if callable(self.now_fn):
            return int(self.now_fn())
        return int(time.time())

    # ── storage ──────────────────────────────────────────────────────────────
    @contextlib.contextmanager
    def _tx(self):
        with self.store.transaction() as conn:
            yield conn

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
        audit_id = self.store._next_seq(conn, "approval_audit")
        conn.execute(
            "INSERT INTO approval_audit(profile_id, id, ts, request_id, action,"
            " actor_platform, actor_user_id, actor_chat_id, detail)"
            " VALUES(?,?,?,?,?,?,?,?,?)",
            (
                self.profile_id,
                audit_id,
                ts,
                str(request_id or "")[:128],
                str(action or "")[:64],
                str(actor.get("platform") or "")[:64],
                str(actor.get("user_id") or "")[:128],
                str(actor.get("chat_id") or "")[:128],
                safe_error(detail, 300),
            ),
        )
        limit = int(self.config.approval_cfg()["audit_max"])
        conn.execute(
            "DELETE FROM approval_audit WHERE profile_id=? AND id NOT IN ("
            "SELECT id FROM approval_audit WHERE profile_id=?"
            " ORDER BY id DESC LIMIT ?)",
            (self.profile_id, self.profile_id, limit),
        )

    def _prune_dedupe(self, conn) -> None:
        conn.execute(
            "DELETE FROM approval_dedupe WHERE profile_id=? AND seq NOT IN ("
            "SELECT seq FROM approval_dedupe WHERE profile_id=?"
            " ORDER BY created_at DESC, seq DESC LIMIT ?)",
            (self.profile_id, self.profile_id, MAX_DEDUPE_ROWS),
        )

    def _decode_request(self, row, conn=None, include_deliveries=False):
        if row is None:
            return None
        item = dict(row)
        item.pop("profile_id", None)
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
                    " FROM approval_deliveries"
                    " WHERE profile_id=? AND request_id=? ORDER BY id ASC",
                    (self.profile_id, item["request_id"]),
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
        seen = set()
        unique = []
        for item in out:
            key = (item["platform"], item["user_id"], item["chat_id"])
            if key not in seen:
                seen.add(key)
                unique.append(item)
        return unique

    def match_operator(self, actor) -> dict | None:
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
            "SELECT request_id, kind, status, decided_at, expires_at,"
            " dispatch_claimed_at FROM approval_requests"
            " WHERE profile_id=? AND status IN"
            " ('pending_delivery','delivering','pending','approved','dispatching')",
            (self.profile_id,),
        ).fetchall()
        for row in rows:
            rid = row["request_id"]
            status = row["status"]
            reason = ""
            if status == "dispatching":
                claimed_at = int(
                    row["dispatch_claimed_at"]
                    or row["decided_at"]
                    or row["expires_at"]
                    or 0
                )
                if claimed_at and claimed_at + dispatch_ttl <= now:
                    reason = "dispatch lease expired"
                    cur = conn.execute(
                        "UPDATE approval_requests SET status='dispatch_failed',"
                        " dispatch_result='dispatch_failed', error=?, terminal_at=?,"
                        " version=version+1"
                        " WHERE profile_id=? AND request_id=? AND status='dispatching'",
                        (reason, now, self.profile_id, rid),
                    )
                    if cur.rowcount == 1:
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
            cur = conn.execute(
                "UPDATE approval_requests SET status='expired', error=?,"
                " terminal_at=?, version=version+1"
                " WHERE profile_id=? AND request_id=? AND status=?",
                (reason, now, self.profile_id, rid, status),
            )
            if cur.rowcount == 1:
                self._audit(conn, "expired", rid, detail=reason, now=now)
                expired.append(rid)
        return expired

    def expire_due(self, now=None):
        now = self.now() if now is None else int(now)
        with self._tx() as conn:
            return self._expire_due_tx(conn, now)

    def mark_tool_gate_resolved(self, request_id, now=None):
        now = self.now() if now is None else int(now)
        with self._tx() as conn:
            row = conn.execute(
                "SELECT status, tool_gate_resolved FROM approval_requests"
                " WHERE profile_id=? AND request_id=? AND kind='tool'",
                (self.profile_id, str(request_id or "")),
            ).fetchone()
            if row is None:
                return False
            if int(row["tool_gate_resolved"] or 0):
                return False
            conn.execute(
                "UPDATE approval_requests SET tool_gate_resolved=1"
                " WHERE profile_id=? AND request_id=? AND kind='tool'",
                (self.profile_id, str(request_id or "")),
            )
            self._audit(
                conn,
                "tool_gate_resolved",
                request_id,
                detail=f"status={row['status']}",
                now=now,
            )
            return True

    def list_unresolved_tool_gate_failures(self, limit=20):
        with self.store.read() as conn:
            rows = conn.execute(
                "SELECT * FROM approval_requests WHERE profile_id=? AND kind='tool'"
                " AND tool_gate_resolved=0 AND status IN"
                " ('expired','delivery_failed','denied','gate_rejected','dispatch_failed')"
                " ORDER BY id ASC LIMIT ?",
                (self.profile_id, int(limit)),
            ).fetchall()
            return [
                self._decode_request(row, conn, include_deliveries=True)
                for row in rows
            ]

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
        run_key=None,
        max_per_run=None,
    ) -> dict:
        now = self.now() if now is None else int(now)
        kind = str(kind or "").strip().lower()
        if kind not in ("reply", "like", "tool"):
            raise BrokerError("kind must be reply, like, or tool")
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
        summary_json = _bounded_json(_sanitize_summary(summary or {}))
        meta_json = _bounded_json(_sanitize_summary(meta or {}))
        if kind == "tool":
            scope = str(event_uuid or (meta or {}).get("scope_key") or "").strip()
            if not scope:
                raise BrokerError("tool request requires an exact scope_key")
            dedupe_keys = [("tool:scope", f"{tweet_id}:{scope}")]
            event_uuid = scope[:200]
        else:
            dedupe_keys = [(f"{kind}:tweet", tweet_id)]
            if kind == "reply" and event_uuid:
                dedupe_keys.append((f"{kind}:event", event_uuid))
        request_id = f"r{secrets.token_urlsafe(16)}"
        with self._tx() as conn:
            self._expire_due_tx(conn, now)
            for dedupe_kind, value in dedupe_keys:
                hit = conn.execute(
                    "SELECT 1 FROM approval_dedupe"
                    " WHERE profile_id=? AND kind=? AND value=?",
                    (self.profile_id, dedupe_kind, value),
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
                "SELECT COUNT(*) AS n FROM approval_requests"
                " WHERE profile_id=? AND status IN (?,?,?)",
                (self.profile_id, *PENDING_STATUSES),
            ).fetchone()["n"]
            if pending_count >= cfg["max_pending"]:
                self._audit(
                    conn, "queue_full", detail=f"pending={pending_count}", now=now
                )
                return {"created": False, "reason": "queue_full"}
            if run_key and max_per_run is not None:
                run_count = self.store._run_count_tx(conn, run_key, now)
                if int(max_per_run) <= 0 or run_count >= int(max_per_run):
                    return {"created": False, "reason": "per_run_cap"}
            request_seq = self.store._next_seq(conn, "approval_request_id")
            conn.execute(
                "INSERT INTO approval_requests(profile_id, id, request_id, kind,"
                " status, tweet_id, event_uuid, author_id, author_username,"
                " conversation_id, trigger, summary_json, meta_json, rubric_version,"
                " created_at, expires_at, tool_gate_resolved, dispatch_fencing_token,"
                " version)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    self.profile_id,
                    request_seq,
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
                    0,
                    0,
                    0,
                ),
            )
            for dedupe_kind, value in dedupe_keys:
                conn.execute(
                    "INSERT INTO approval_dedupe"
                    "(profile_id, kind, value, created_at, seq) VALUES(?,?,?,?,?)",
                    (
                        self.profile_id,
                        dedupe_kind,
                        value,
                        now,
                        self.store._next_seq(conn, "approval_dedupe"),
                    ),
                )
            self._prune_dedupe(conn)
            if run_key and max_per_run is not None:
                self.store._bump_run_usage_tx(conn, run_key, now)
            self._audit(conn, "created", request_id, detail=f"kind={kind}", now=now)
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, request_id),
            ).fetchone()
            item = self._decode_request(row, conn, include_deliveries=True)
        return {"created": True, "request": item}

    # ── reads ────────────────────────────────────────────────────────────────
    def get_request(self, request_id, include_deliveries=True):
        with self.store.read() as conn:
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, str(request_id or "")),
            ).fetchone()
            return self._decode_request(row, conn, include_deliveries=include_deliveries)

    def list_requests(self, status=None, limit=100):
        with self.store.read() as conn:
            limit = max(1, min(int(limit or 100), 500))
            if status:
                rows = conn.execute(
                    "SELECT * FROM approval_requests"
                    " WHERE profile_id=? AND status=? ORDER BY id DESC LIMIT ?",
                    (self.profile_id, str(status), limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM approval_requests WHERE profile_id=?"
                    " ORDER BY id DESC LIMIT ?",
                    (self.profile_id, limit),
                ).fetchall()
            return [
                self._decode_request(row, conn, include_deliveries=True)
                for row in rows
            ]

    def list_due_deliveries(self, now=None, limit=10):
        now = self.now() if now is None else int(now)
        with self.store.read() as conn:
            rows = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND status='pending_delivery' AND expires_at > ?"
                " ORDER BY id ASC LIMIT ?",
                (self.profile_id, now, int(limit)),
            ).fetchall()
            return [
                self._decode_request(row, conn, include_deliveries=True)
                for row in rows
            ]

    def list_approved(self, limit=10):
        with self.store.read() as conn:
            rows = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND status='approved' ORDER BY id ASC LIMIT ?",
                (self.profile_id, int(limit)),
            ).fetchall()
            return [
                self._decode_request(row, conn, include_deliveries=True)
                for row in rows
            ]

    def list_open_tool_requests(self, limit=100):
        with self.store.read() as conn:
            rows = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND kind='tool' AND status IN"
                " ('pending_delivery','delivering','pending','approved','dispatching')"
                " ORDER BY id ASC LIMIT ?",
                (self.profile_id, int(limit)),
            ).fetchall()
            return [
                self._decode_request(row, conn, include_deliveries=True)
                for row in rows
            ]

    def find_request_by_delivery(self, platform, chat_id, message_id, statuses=None):
        with self.store.read() as conn:
            row = conn.execute(
                "SELECT r.* FROM approval_requests r"
                " JOIN approval_deliveries d ON d.profile_id=r.profile_id"
                " AND d.request_id=r.request_id"
                " WHERE r.profile_id=? AND d.platform=? AND d.chat_id=?"
                " AND d.message_id=? AND d.status='sent'"
                " ORDER BY d.id DESC LIMIT 1",
                (self.profile_id, str(platform), str(chat_id), str(message_id)),
            ).fetchone()
            if row is None:
                return None
            if statuses is not None and row["status"] not in tuple(statuses):
                return None
            return self._decode_request(row, conn, include_deliveries=True)

    def _delivery_matches(self, conn, request_id, expected) -> bool:
        if not isinstance(expected, dict):
            return False
        platform = str(expected.get("platform") or "")
        chat_id = str(expected.get("chat_id") or "")
        message_id = str(expected.get("message_id") or "")
        if not (platform and chat_id and message_id):
            return False
        row = conn.execute(
            "SELECT 1 FROM approval_deliveries"
            " WHERE profile_id=? AND request_id=? AND platform=? AND chat_id=?"
            " AND message_id=? AND status='sent' LIMIT 1",
            (self.profile_id, str(request_id), platform, chat_id, message_id),
        ).fetchone()
        return row is not None

    def find_dispatching_reply(self, tweet_id, owner=None):
        with self.store.read() as conn:
            params = [self.profile_id, str(tweet_id or "")]
            sql = (
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND kind='reply' AND status='dispatching'"
                " AND tweet_id=?"
            )
            if owner is not None:
                sql += " AND dispatch_owner=?"
                params.append(str(owner))
            sql += " ORDER BY id DESC LIMIT 1"
            row = conn.execute(sql, tuple(params)).fetchone()
            return self._decode_request(row, conn, include_deliveries=True)

    def has_dispatching_reply(
        self, tweet_id, author_username, conversation_id, owner=None
    ) -> bool:
        tweet_id = str(tweet_id or "")
        author = str(author_username or "").strip().lower().lstrip("@")
        conversation = str(conversation_id or "")
        if not tweet_id:
            return False
        with self.store.read() as conn:
            rows = conn.execute(
                "SELECT author_username, conversation_id, dispatch_owner"
                " FROM approval_requests WHERE profile_id=? AND kind='reply'"
                " AND status='dispatching' AND tweet_id=?",
                (self.profile_id, tweet_id),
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

    def has_denied_like(self, tweet_id) -> bool:
        with self.store.read() as conn:
            row = conn.execute(
                "SELECT status FROM approval_requests"
                " WHERE profile_id=? AND kind='like' AND tweet_id=?"
                " ORDER BY id DESC LIMIT 1",
                (self.profile_id, str(tweet_id or "")),
            ).fetchone()
            return bool(
                row
                and row["status"]
                in (
                    "denied",
                    "gate_rejected",
                    "expired",
                    "delivery_failed",
                    "post_failed",
                    "dispatch_failed",
                )
            )

    # ── delivery ─────────────────────────────────────────────────────────────
    def claim_delivery(self, request_id, owner, now=None):
        now = self.now() if now is None else int(now)
        with self._tx() as conn:
            self._expire_due_tx(conn, now)
            cur = conn.execute(
                "UPDATE approval_requests SET status='delivering', delivery_owner=?,"
                " version=version+1"
                " WHERE profile_id=? AND request_id=? AND status='pending_delivery'"
                " AND expires_at > ?",
                (
                    str(owner or "")[:128],
                    self.profile_id,
                    str(request_id or ""),
                    now,
                ),
            )
            if cur.rowcount != 1:
                return None
            self._audit(conn, "delivery_attempted", request_id, now=now)
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, str(request_id)),
            ).fetchone()
            return self._decode_request(row, conn, include_deliveries=True)

    def attach_deliveries(self, request_id, results, now=None):
        now = self.now() if now is None else int(now)
        results = [item for item in (results or []) if isinstance(item, dict)]
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, str(request_id or "")),
            ).fetchone()
            if row is None:
                return {"updated": False, "reason": "not_found"}
            if row["status"] not in ("delivering", "pending_delivery"):
                return {
                    "updated": False,
                    "reason": "not_pending",
                    "status": row["status"],
                }
            sent = 0
            errors = []
            for item in results:
                platform = str(item.get("platform") or "")[:64]
                chat_id = str(item.get("chat_id") or "")[:128]
                message_id = str(item.get("message_id") or "")[:256]
                status = "sent" if item.get("status") == "sent" else "failed"
                error = safe_error(item.get("error") or "", 300)
                delivery_id = self.store._next_seq(conn, "approval_delivery")
                conn.execute(
                    "INSERT INTO approval_deliveries(profile_id, id, request_id,"
                    " platform, chat_id, message_id, status, error, created_at)"
                    " VALUES(?,?,?,?,?,?,?,?,?)",
                    (
                        self.profile_id,
                        delivery_id,
                        str(request_id),
                        platform,
                        chat_id,
                        message_id,
                        status,
                        error,
                        now,
                    ),
                )
                if status == "sent":
                    sent += 1
                elif error:
                    errors.append(f"{platform}: {error}")
            if sent:
                conn.execute(
                    "UPDATE approval_requests SET status='pending', error='',"
                    " version=version+1"
                    " WHERE profile_id=? AND request_id=?"
                    " AND status IN ('delivering','pending_delivery')",
                    (self.profile_id, str(request_id)),
                )
                self._audit(
                    conn,
                    "delivered",
                    request_id,
                    detail=f"surfaces={sent}",
                    now=now,
                )
                status = "pending"
            else:
                detail = "; ".join(errors)[:280] or "no delivery target succeeded"
                conn.execute(
                    "UPDATE approval_requests SET status='delivery_failed', error=?,"
                    " terminal_at=?, version=version+1"
                    " WHERE profile_id=? AND request_id=?"
                    " AND status IN ('delivering','pending_delivery')",
                    (
                        safe_error(detail, 300),
                        now,
                        self.profile_id,
                        str(request_id),
                    ),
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
                self._audit(
                    conn,
                    "forged_decision",
                    request_id,
                    actor=actor,
                    detail="identity mismatch",
                    now=now,
                )
            return {"ok": False, "outcome": "forged", "reason": "operator identity mismatch"}
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, request_id),
            ).fetchone()
            if row is None:
                self._audit(
                    conn,
                    "unknown_request",
                    request_id,
                    actor=ident,
                    detail="not found",
                    now=now,
                )
                return {"ok": False, "outcome": "not_found"}
            if ident["platform"] == "cli" and row["kind"] == "tool":
                self._audit(
                    conn,
                    "decision_rejected_tool_cli",
                    request_id,
                    actor=ident,
                    detail="CLI cannot decide tool requests",
                    now=now,
                )
                return {
                    "ok": False,
                    "outcome": "forbidden",
                    "reason": "CLI cannot decide tool requests",
                }
            if (
                ident["platform"] in ("matrix", "telegram")
                and row["status"]
                not in (
                    "expired",
                    "delivery_failed",
                    "dispatch_failed",
                    "gate_rejected",
                    "post_failed",
                    "dispatched",
                    "cancelled",
                )
                and expected_delivery is None
            ):
                self._audit(
                    conn,
                    "forged_delivery_decision",
                    request_id,
                    actor=actor,
                    detail="delivery binding required",
                    now=now,
                )
                return {
                    "ok": False,
                    "outcome": "forged",
                    "reason": "delivery binding required",
                }
            if action == "approve":
                if self.config.approval_cfg()["mode"] != "on":
                    self._audit(
                        conn,
                        "decision_rejected_disabled",
                        request_id,
                        actor=ident,
                        detail="approval mode off",
                        now=now,
                    )
                    return {
                        "ok": False,
                        "outcome": "approval_disabled",
                        "status": row["status"],
                    }
                if (
                    row["kind"] == "tool"
                    and self.config.tool_approval_cfg()["mode"] != "on"
                ):
                    self._audit(
                        conn,
                        "decision_rejected_disabled",
                        request_id,
                        actor=ident,
                        detail="tool approval mode off",
                        now=now,
                    )
                    return {
                        "ok": False,
                        "outcome": "approval_disabled",
                        "status": row["status"],
                    }
            if expected_delivery is not None:
                expected_platform = str(
                    (expected_delivery or {}).get("platform") or ""
                )
                if expected_platform != ident["platform"]:
                    self._audit(
                        conn,
                        "forged_delivery_decision",
                        request_id,
                        actor=actor,
                        detail="delivery platform mismatch",
                        now=now,
                    )
                    return {
                        "ok": False,
                        "outcome": "forged",
                        "reason": "delivery platform mismatch",
                    }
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
                return {
                    "ok": False,
                    "outcome": "forged",
                    "reason": "delivery identity mismatch",
                }
            status = row["status"]
            if status in ("pending", "pending_delivery", "delivering"):
                if now >= int(row["expires_at"] or 0):
                    conn.execute(
                        "UPDATE approval_requests SET status='expired',"
                        " error='request expired', terminal_at=?, version=version+1"
                        " WHERE profile_id=? AND request_id=? AND status=?",
                        (now, self.profile_id, request_id, status),
                    )
                    self._audit(
                        conn,
                        "expired",
                        request_id,
                        actor=actor,
                        detail="decision after expiry",
                        now=now,
                    )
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
                    return {
                        "ok": False,
                        "outcome": "not_delivered",
                        "status": status,
                    }
                desired = "approved" if action == "approve" else "denied"
                terminal_at = now if desired == "denied" else None
                cur = conn.execute(
                    "UPDATE approval_requests SET status=?, decided_at=?,"
                    " decided_action=?, decided_by_platform=?, decided_by_user_id=?,"
                    " decided_by_chat_id=?, terminal_at=?, version=version+1"
                    " WHERE profile_id=? AND request_id=? AND status='pending'"
                    " AND expires_at > ?",
                    (
                        desired,
                        now,
                        action,
                        ident["platform"],
                        ident["user_id"],
                        ident["chat_id"],
                        terminal_at,
                        self.profile_id,
                        request_id,
                        now,
                    ),
                )
                if cur.rowcount != 1:
                    return {"ok": False, "outcome": "race"}
                self._audit(conn, f"decided_{action}", request_id, actor=ident, now=now)
                updated = conn.execute(
                    "SELECT * FROM approval_requests"
                    " WHERE profile_id=? AND request_id=?",
                    (self.profile_id, request_id),
                ).fetchone()
                return {
                    "ok": True,
                    "outcome": "decided",
                    "status": desired,
                    "request": self._decode_request(
                        updated, conn, include_deliveries=True
                    ),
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
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, str(request_id or "")),
            ).fetchone()
            if row is None or row["status"] != "approved":
                return None
            decided_at = int(row["decided_at"] or row["expires_at"] or now)
            if decided_at + cfg["dispatch_ttl_seconds"] <= now:
                conn.execute(
                    "UPDATE approval_requests SET status='expired',"
                    " error='approval expired before dispatch', terminal_at=?,"
                    " version=version+1"
                    " WHERE profile_id=? AND request_id=? AND status='approved'",
                    (now, self.profile_id, str(request_id)),
                )
                self._audit(
                    conn,
                    "expired",
                    request_id,
                    detail="approval expired before dispatch",
                    now=now,
                )
                return None
            fence = self.store._next_seq(conn, "dispatch_fencing_token")
            prev = int(row["dispatch_fencing_token"] or 0)
            if fence <= prev:
                fence = prev + 1
                self.store._set_seq_at_least(conn, "dispatch_fencing_token", fence)
            cur = conn.execute(
                "UPDATE approval_requests SET status='dispatching',"
                " dispatch_claimed_at=?, dispatch_owner=?, dispatch_fencing_token=?,"
                " version=version+1"
                " WHERE profile_id=? AND request_id=? AND status='approved'",
                (
                    now,
                    str(owner or "")[:128],
                    fence,
                    self.profile_id,
                    str(request_id),
                ),
            )
            if cur.rowcount != 1:
                return None
            self._audit(conn, "dispatch_claimed", request_id, now=now)
            updated = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, str(request_id)),
            ).fetchone()
            return self._decode_request(updated, conn, include_deliveries=True)

    def complete_dispatch(
        self,
        request_id,
        status,
        error="",
        now=None,
        *,
        owner=None,
        fencing_token=None,
        version=None,
    ):
        now = self.now() if now is None else int(now)
        status = str(status or "").strip().lower()
        if status not in ("dispatched", "gate_rejected", "post_failed", "dispatch_failed"):
            raise BrokerError("invalid dispatch status")
        error = safe_error(error, 300)
        if owner is None or fencing_token is None or version is None:
            return {"updated": False, "reason": "missing_fencing"}
        try:
            token_i = int(fencing_token)
            version_i = int(version)
        except (TypeError, ValueError):
            return {"updated": False, "reason": "invalid_fencing"}
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, str(request_id or "")),
            ).fetchone()
            if row is None:
                return {"updated": False, "reason": "not_found"}
            if row["status"] != "dispatching":
                return {"updated": False, "status": row["status"]}
            if str(row["dispatch_owner"] or "") != str(owner):
                return {"updated": False, "reason": "stale_owner"}
            if int(row["dispatch_fencing_token"] or 0) != token_i:
                return {"updated": False, "reason": "stale_fencing_token"}
            if int(row["version"] or 0) != version_i:
                return {"updated": False, "reason": "stale_version"}
            cur = conn.execute(
                "UPDATE approval_requests SET status=?, dispatch_result=?, error=?,"
                " terminal_at=?, version=version+1"
                " WHERE profile_id=? AND request_id=? AND status='dispatching'"
                " AND dispatch_owner=? AND dispatch_fencing_token=? AND version=?",
                (
                    status,
                    status,
                    error,
                    now,
                    self.profile_id,
                    str(request_id),
                    str(owner),
                    token_i,
                    version_i,
                ),
            )
            if cur.rowcount != 1:
                return {"updated": False, "status": "race"}
            self._audit(conn, status, request_id, detail=error, now=now)
            updated = conn.execute(
                "SELECT version FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, str(request_id)),
            ).fetchone()
            return {
                "updated": True,
                "status": status,
                "version": int(updated["version"]) if updated is not None else None,
            }

    def close_tool_request(self, request_id, status, error="", now=None):
        now = self.now() if now is None else int(now)
        status = str(status or "").strip().lower()
        if status not in (
            "denied",
            "expired",
            "delivery_failed",
            "gate_rejected",
            "dispatch_failed",
        ):
            raise BrokerError("invalid tool close status")
        error = safe_error(error, 300)
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=? AND kind='tool'",
                (self.profile_id, str(request_id or "")),
            ).fetchone()
            if row is None:
                return {"updated": False, "reason": "not_found"}
            if row["status"] not in (
                "pending_delivery",
                "delivering",
                "pending",
                "approved",
            ):
                result = {"updated": False, "status": row["status"]}
                if row["status"] == "dispatching":
                    result["reason"] = "dispatch_in_progress"
                return result
            cur = conn.execute(
                "UPDATE approval_requests SET status=?, error=?, terminal_at=?,"
                " version=version+1"
                " WHERE profile_id=? AND request_id=? AND status=?",
                (
                    status,
                    error,
                    now,
                    self.profile_id,
                    str(request_id),
                    row["status"],
                ),
            )
            if cur.rowcount != 1:
                return {"updated": False, "status": "race"}
            self._audit(conn, status, request_id, detail=error, now=now)
            return {"updated": True, "status": status}

    def complete_dispatch_by_tweet(
        self,
        tweet_id,
        status,
        error="",
        now=None,
        *,
        owner=None,
        fencing_token=None,
        version=None,
    ):
        now = self.now() if now is None else int(now)
        status = str(status or "").strip().lower()
        if status not in ("dispatched", "gate_rejected", "post_failed", "dispatch_failed"):
            raise BrokerError("invalid dispatch status")
        if owner is None or fencing_token is None or version is None:
            return []
        try:
            token_i = int(fencing_token)
            version_i = int(version)
        except (TypeError, ValueError):
            return []
        error = safe_error(error, 300)
        updated = []
        with self._tx() as conn:
            rows = conn.execute(
                "SELECT request_id FROM approval_requests"
                " WHERE profile_id=? AND kind='reply' AND status='dispatching'"
                " AND tweet_id=? AND dispatch_owner=? AND dispatch_fencing_token=?"
                " AND version=?",
                (
                    self.profile_id,
                    str(tweet_id or ""),
                    str(owner),
                    token_i,
                    version_i,
                ),
            ).fetchall()
            for row in rows:
                rid = row["request_id"]
                cur = conn.execute(
                    "UPDATE approval_requests SET status=?, dispatch_result=?, error=?,"
                    " terminal_at=?, version=version+1"
                    " WHERE profile_id=? AND request_id=? AND status='dispatching'"
                    " AND dispatch_owner=? AND dispatch_fencing_token=? AND version=?",
                    (
                        status,
                        status,
                        error,
                        now,
                        self.profile_id,
                        rid,
                        str(owner),
                        token_i,
                        version_i,
                    ),
                )
                if cur.rowcount == 1:
                    self._audit(conn, status, rid, detail=error, now=now)
                    updated.append(rid)
        return updated

    # ── recovery ─────────────────────────────────────────────────────────────
    def recover_startup(self, owner="", now=None) -> dict:
        now = self.now() if now is None else int(now)
        with self._tx() as conn:
            interrupted_delivery = conn.execute(
                "UPDATE approval_requests SET status='delivery_failed',"
                " error='delivery interrupted by restart', terminal_at=?,"
                " version=version+1"
                " WHERE profile_id=? AND status='delivering'",
                (now, self.profile_id),
            ).rowcount
            interrupted_dispatch = conn.execute(
                "UPDATE approval_requests SET status='dispatch_failed',"
                " error='dispatch interrupted by restart',"
                " dispatch_result='dispatch_failed', terminal_at=?, version=version+1"
                " WHERE profile_id=? AND status='dispatching'",
                (now, self.profile_id),
            ).rowcount
            if interrupted_delivery:
                self._audit(
                    conn,
                    "recovered_delivery_failed",
                    detail=f"count={interrupted_delivery}",
                    now=now,
                )
            if interrupted_dispatch:
                self._audit(
                    conn,
                    "recovered_dispatch_failed",
                    detail=f"count={interrupted_dispatch}",
                    now=now,
                )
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


def submit_tool_request(
    *,
    tweet_id,
    scope_key,
    tool_name,
    args_hash,
    args_redacted,
    tool_why,
    tweet_text="",
    conversation_context="",
    author_id="",
    author_username="",
    conversation_id="",
    turn_id="",
    tool_call_id="",
    session_id="",
    hermes_request_id="",
    hermes_session_key="",
    cfg=None,
    settings=None,
    profile_home=None,
    broker=None,
    now=None,
    expires_at=None,
) -> dict:
    """Record one exact read-only tool-call approval request; no execution occurs here."""
    config = xbot_settings.PluginConfig(settings=settings, profile_home=profile_home)
    tool_cfg = config.tool_approval_cfg()
    if tool_cfg["mode"] != "on":
        return {"created": False, "reason": "tool_approval_disabled"}
    approval = config.approval_cfg()
    if approval["mode"] != "on":
        return {"created": False, "reason": "approval_disabled"}
    if not (
        (approval["matrix_room_id"] and approval["matrix_user_id"])
        or (approval["telegram_chat_id"] and approval["telegram_user_id"])
    ):
        return {"created": False, "reason": "no_approval_delivery_target"}
    if not str(tweet_id or "").strip() or not str(scope_key or "").strip():
        return {"created": False, "reason": "missing_scope"}
    if not str(hermes_request_id or "").strip() or not str(hermes_session_key or "").strip():
        return {"created": False, "reason": "missing_gateway_binding"}
    store = broker or ApprovalBroker(settings=settings, profile_home=profile_home)
    author = str(author_username or "").strip().lower().lstrip("@")
    summary = {
        "tweet_id": str(tweet_id),
        "author_username": author,
        "tweet_text": clip_untrusted(tweet_text, 500),
        "conversation_context": clip_untrusted(
            conversation_context, int(tool_cfg["max_context_chars"])
        ),
        "tool_name": str(tool_name)[:64],
        "args_hash": str(args_hash)[:128],
        "args_redacted": clip_untrusted(
            args_redacted, int(tool_cfg["max_args_chars"])
        ),
        "tool_why": clip_untrusted(tool_why, 500),
        "turn_id": str(turn_id)[:128],
        "tool_call_id": str(tool_call_id)[:128],
    }
    meta = {
        "scope_key": str(scope_key)[:200],
        "hermes_request_id": str(hermes_request_id)[:128],
        "hermes_session_key": str(hermes_session_key)[:256],
        "tool_name": str(tool_name)[:64],
        "args_hash": str(args_hash)[:128],
        "tool_call_id": str(tool_call_id)[:128],
        "turn_id": str(turn_id)[:128],
        "session_id": str(session_id)[:128],
        "tweet_id": str(tweet_id)[:64],
        "conversation_id": str(conversation_id or tweet_id)[:64],
    }
    if expires_at is None:
        now_value = int(store.now() if now is None else now)
        expires_at = now_value + int(tool_cfg["ttl_seconds"])
    return store.create_request(
        "tool",
        str(tweet_id),
        event_uuid=str(scope_key),
        author_id=author_id,
        author_username=author,
        conversation_id=conversation_id or str(tweet_id),
        trigger="tool_call",
        summary=summary,
        meta=meta,
        expires_at=expires_at,
        now=now,
    )


def _cfg_dry_run(cfg) -> bool:
    if not isinstance(cfg, dict):
        return False
    value = cfg.get("dry_run")
    if isinstance(value, bool):
        return value
    return str(value or "").strip().lower() in ("1", "true", "yes", "on")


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
    if _cfg_dry_run(cfg):
        return {"created": False, "reason": "dry_run"}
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
    author_id = str(author_id or "")
    bot_name = os.environ.get("XBOT_BOT_USERNAME", "").strip().lower().lstrip("@")
    bot_id = os.environ.get("XBOT_USER_ID", "").strip()
    if (bot_name and author == bot_name) or (bot_id and author_id == bot_id):
        return {"created": False, "reason": "self_mention"}
    broker_obj = broker or ApprovalBroker(settings=settings, profile_home=profile_home)
    state_store = getattr(broker_obj, "store", None)
    if state_store is None:
        state_store = xbot_store.open_store(
            settings=settings, profile_home=profile_home, now=now
        )
    reply_state = state_store.reply_status(tweet_id)
    if reply_state == "already_replied":
        return {"created": False, "reason": "already_replied"}
    if reply_state == "already_claimed":
        return {"created": False, "reason": "already_claimed"}
    day = xbot_store._utc_day(
        state_store.now() if now is None else int(now)
    )
    if isinstance(cfg, dict) and cfg.get("max_day") is not None:
        max_day = max(0, int(cfg.get("max_day") or 0))
        if state_store.usage_count("reply", "", day) >= max_day:
            return {"created": False, "reason": "daily_cap"}
    if isinstance(cfg, dict) and cfg.get("max_user_day") is not None:
        max_user_day = max(0, int(cfg.get("max_user_day") or 0))
        if author and state_store.usage_count("reply", author, day) >= max_user_day:
            return {"created": False, "reason": "per_user_cap"}
    store = broker_obj
    summary = {
        "tweet_id": tweet_id,
        "author_username": author,
        "tweet_text": clip_untrusted(text, 400),
    }
    meta = {}
    if approval_reason:
        summary["approval_reason"] = str(approval_reason)[:120]
        meta["approval_reason"] = str(approval_reason)[:120]
    if isinstance(override_scope, dict) and override_scope:
        summary["override_scope"] = override_scope
        meta["override_scope"] = override_scope
    return store.create_request(
        "reply",
        tweet_id,
        event_uuid=event_uuid,
        author_id=author_id,
        author_username=author,
        conversation_id=conversation_id or tweet_id,
        trigger=trigger,
        summary=summary,
        meta=meta,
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


def _normalize_cli_argv(argv) -> list[str]:
    """Allow legacy request IDs starting with '-' after show/approve/deny."""
    args = [str(item) for item in argv]
    for index, token in enumerate(args):
        if token in ("show", "approve", "deny"):
            if index + 1 < len(args):
                candidate = args[index + 1]
                if candidate.startswith("-") and candidate not in ("-", "--", "-h", "--help"):
                    return args[: index + 1] + ["--", candidate] + args[index + 2 :]
            break
    return args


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
    args = parser.parse_args(
        _normalize_cli_argv(sys.argv[1:] if argv is None else argv)
    )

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
    existing = broker.get_request(args.request_id)
    if existing is not None and str(existing.get("kind") or "") == "tool":
        print(
            "error: tool approval requests are decided only by the gateway approval runtime "
            "(Matrix/Telegram prompt reactions or buttons)",
            file=sys.stderr,
        )
        return 1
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
