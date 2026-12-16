"""xbot_approval: durable SQLite approval broker for mention replies, proposed likes, and read-only tool calls.

The broker owns opaque single-use request IDs, bounded pending/audit state, exact
operator-identity checks, CAS decisions, idempotency, expiry, and crash recovery.
It never calls X, an LLM, or a platform client by itself. Gateway delivery and
dispatch live in xbot_approval_gateway.py; this module is also the CLI entry point:

    python3 xbot_approval.py list [--status pending]
    python3 xbot_approval.py show <request_id>
    python3 xbot_approval.py approve <request_id>
    python3 xbot_approval.py deny <request_id>
    python3 xbot_approval.py requeue <request_id>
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

import xbot_allowlist
import xbot_identity
import xbot_moderation
import xbot_reply_length
import xbot_settings
import xbot_store

MAX_DEDUPE_ROWS = 5000
PENDING_STATUSES = ("pending_delivery", "delivering", "pending")
ACTIVE_REPLY_STATUSES = PENDING_STATUSES + ("approved", "dispatching")
TERMINAL_STATUSES = (
    "dispatched",
    "denied",
    "expired",
    "delivery_failed",
    "gate_rejected",
    "post_failed",
    "dispatch_failed",
    "unknown",
)

_SECRET_RE = xbot_reply_length.SECRET_RE
_SCHEME_SECRET_RE = xbot_reply_length.SCHEME_SECRET_RE
_KEYLIKE_RE = xbot_reply_length.KEYLIKE_RE
_SECRET_ASSIGN_RE = xbot_reply_length.SECRET_ASSIGN_RE
_PEM_RE = xbot_reply_length.PEM_KEY_RE
_SPACE_RE = re.compile(r"\s+")
_CONTROL_CATEGORIES = frozenset({"Cc", "Cf", "Cs", "Zl", "Zp"})


def _strip_format_controls(text, *, keep_newlines=False) -> str:
    """Remove controls/invisible combining marks pre-NFKC for redaction."""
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
        if (
            xbot_reply_length.is_default_ignorable(char)
            or category in ("Cf", "Cs", "Mn", "Me")
        ):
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


def _apply_secret_redaction(text: str) -> str:
    text = _SECRET_RE.sub(_redact_secret_match, text)
    text = _SCHEME_SECRET_RE.sub(_redact_scheme_secret, text)
    text = _PEM_RE.sub("[redacted]", text)
    return _KEYLIKE_RE.sub("[redacted]", text)


def redact_secrets(value, *, keep_newlines=False) -> str:
    """Remove controls and redact token/secret/key-like values.

    Secret regexes run on the raw text, the pre-NFKC control-stripped copy
    (preserving original word boundaries), and the NFKC-normalized copy
    (catching fullwidth keyword forms); normalized redacted text is returned.
    """
    raw = "" if value is None else str(value)
    raw = _apply_secret_redaction(raw)
    text = _strip_format_controls(raw, keep_newlines=keep_newlines)
    text = _apply_secret_redaction(text)
    text = unicodedata.normalize("NFKC", text)
    return _apply_secret_redaction(text)


def contains_secret_like(value) -> bool:
    """Shared raw + control/format-stripped secret screen."""
    return xbot_reply_length.contains_secret_like(value)


def _has_prompt_control(text: str) -> bool:
    value = text or ""
    for index, char in enumerate(value):
        if char in ("\r", "\n"):
            return True
        if (
            char != "\u200d"
            and xbot_reply_length.is_default_ignorable(char)
        ):
            if not (
                char in ("\ufe0e", "\ufe0f")
                and xbot_reply_length.is_emoji_variation_selector(
                    value, index
                )
            ):
                return True
        try:
            category = unicodedata.category(char)
        except Exception:
            category = ""
        if category in ("Cc", "Cs", "Zl", "Zp"):
            return True
        if category == "Cf" and char != "\u200d":
            return True
    return False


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
    """Keep summary structured and bounded; strings are clipped untrusted display data.

    Direct operator-reply fields (exact text/signature/hash) are already safety-
    validated before storage and must survive byte-exact so the approved prompt,
    hash binding, and posted text agree (including ZWJ, NBSP, and repeated spaces).
    """
    if depth > 3:
        return clip_untrusted(value, 200)
    if isinstance(value, dict):
        out = {}
        preserve_exact = depth == 0 and value.get("direct_reply") is True
        for key, item in list(value.items())[:20]:
            key_s = str(key)[:64]
            if (
                preserve_exact
                and key_s
                in ("reply_text", "reply_signature", "reply_text_sha256")
                and isinstance(item, str)
            ):
                out[key_s] = item
            else:
                out[key_s] = _sanitize_summary(item, depth + 1)
        return out
    if isinstance(value, (list, tuple)):
        return [_sanitize_summary(item, depth + 1) for item in list(value)[:20]]
    if isinstance(value, str):
        return clip_untrusted(value, 2000)
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    return clip_untrusted(value, 200)


def _normalize_payload_dicts(request):
    """Copy request payload fields, normalizing legacy non-dict JSON to dicts.

    Returns (normalized, malformed_fields) where malformed_fields names only the
    top-level summary/meta values that were not dicts (dispatch rejects those).
    """
    request = request if isinstance(request, dict) else {}
    out = dict(request)
    malformed = []
    summary_raw = out.get("summary")
    if isinstance(summary_raw, dict):
        summary = dict(summary_raw)
    else:
        summary = {}
        if summary_raw is not None:
            malformed.append("summary")
    meta_raw = out.get("meta")
    if isinstance(meta_raw, dict):
        meta = dict(meta_raw)
    else:
        meta = {}
        if meta_raw is not None:
            malformed.append("meta")
    for container in (summary, meta):
        if "proposal" in container and not isinstance(container["proposal"], dict):
            container["proposal"] = {}
        if (
            "override_scope" in container
            and container["override_scope"] is not None
            and not isinstance(container["override_scope"], dict)
        ):
            container["override_scope"] = {}
    out["summary"] = summary
    out["meta"] = meta
    return out, malformed


def _parse_json_dict(raw):
    try:
        value = json.loads(raw or "{}")
    except (TypeError, ValueError):
        return {}, True
    if not isinstance(value, dict):
        return {}, True
    return value, False


def format_prompt(request: dict, now=None, *, telegram_buttons=True, platform=None) -> str:
    """Operator prompt text, tailored to one delivery platform. Tweet content is untrusted."""
    now = int(time.time() if now is None else now)
    request, _malformed = _normalize_payload_dicts(request)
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
        if direct_override:
            title = "X operator direct reply — third-party thread override"
        elif summary.get("bot_rooted_owner_thread"):
            title = "X operator direct reply — bot-rooted owner thread"
        else:
            title = "X operator direct reply"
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
        exact_reply_text = str(summary.get("reply_text") or "")
        if (
            not exact_reply_text
            or contains_secret_like(exact_reply_text)
            or _has_prompt_control(exact_reply_text)
        ):
            lines.extend(
                [
                    "",
                    "OPERATOR-DIRECTED REPLY (exact sanitized text; approval authorizes exactly ONE post):",
                    "  reply_text: [UNSAFE OR UNAVAILABLE DIRECT REPLY TEXT — DENY THIS REQUEST]",
                ]
            )
        else:
            lines.extend(
                [
                    "",
                    "OPERATOR-DIRECTED REPLY (exact sanitized text; approval authorizes exactly ONE post):",
                ]
            )
            direct_reply_idx = len(lines)
            lines.append(f"  reply_text: {exact_reply_text}")
        if direct_override:
            lines.append(
                "  This one-shot override applies only to the recorded third-party thread root below; all other gates still apply."
            )
        elif summary.get("bot_rooted_owner_thread"):
            root_author = clip_untrusted(
                summary.get("conversation_root_author") or "", 80
            )
            root_id = clip_untrusted(
                summary.get("conversation_root_author_id") or "", 128
            )
            lines.append(
                f"  thread_root_author: @{root_author} (id {root_id})"
                if root_author
                else f"  thread_root_author: unknown (id {root_id})"
            )
            lines.append(
                "  Target must remain an allowlisted operator tweet in the bot-rooted owner thread; the configured bot root identity is re-verified on dispatch."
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
            "Denial, expiry, terminal delivery failure/timeout after bounded retries or gate "
            "rejection returns a denied tool result; no tool runs before approval and nothing "
            "is replayed after approval."
        )
    else:
        actions.append(
            "Denial, expiry, terminal prompt-delivery failure after bounded retries, gate "
            "rejection or post-decision X failure is terminal; pre-decision prompt-delivery "
            "failures may retry/requeue while unexpired, and approved X dispatch is never replayed."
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
    if channel == "telegram" and len(prompt) > 4096 and direct_reply_idx is not None:
        # The exact approved direct-reply text must never be clipped; fail closed
        # rather than deliver an approval prompt whose text differs from the post.
        raise ValueError("operator direct reply approval prompt exceeds Telegram 4096 limit")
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
        audit_id = self.store.next_seq(conn, "approval_audit")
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

    @staticmethod
    def _dedupe_keys_for_request_row(row):
        kind = str(row["kind"] or "")
        tweet_id = str(row["tweet_id"] or "")
        event_uuid = str(row["event_uuid"] or "")
        if kind == "tool":
            return [("tool:scope", f"{tweet_id}:{event_uuid}")]
        keys = [(f"{kind}:tweet", tweet_id)]
        if kind == "reply" and event_uuid:
            keys.append((f"{kind}:event", event_uuid))
        return keys

    def _dedupe_request_for_key(self, conn, kind, value, request_id=""):
        request_id = str(request_id or "")
        if request_id:
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, request_id),
            ).fetchone()
            if row is not None:
                return row
        if kind in ("reply:tweet", "like:tweet"):
            request_kind = kind.split(":", 1)[0]
            return conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND kind=? AND tweet_id=?"
                " ORDER BY id DESC LIMIT 1",
                (self.profile_id, request_kind, str(value or "")),
            ).fetchone()
        if kind == "reply:event":
            return conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND kind='reply' AND event_uuid=?"
                " ORDER BY id DESC LIMIT 1",
                (self.profile_id, str(value or "")),
            ).fetchone()
        if kind == "tool:scope":
            return conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND kind='tool'"
                " AND (tweet_id || ':' || event_uuid)=? ORDER BY id DESC LIMIT 1",
                (self.profile_id, str(value or "")),
            ).fetchone()
        return None

    @staticmethod
    def _dedupe_recoverable_predecision(row) -> bool:
        if row is None:
            return False
        status = str(row["status"] or "")
        if row["decided_at"] is None:
            return status in ("delivery_failed", "expired")
        return (
            status == "expired"
            and str(row["decided_action"] or "") == "approve"
            and str(row["error"] or "") == "approval expired before dispatch"
            and str(row["dispatch_result"] or "") == ""
            and int(row["dispatch_claimed_at"] or 0) == 0
        )

    def _dedupe_conflict_tx(self, conn, row) -> bool:
        for dedupe_kind, value in self._dedupe_keys_for_request_row(row):
            hit = conn.execute(
                "SELECT request_id FROM approval_dedupe"
                " WHERE profile_id=? AND kind=? AND value=?",
                (self.profile_id, dedupe_kind, value),
            ).fetchone()
            if hit is None:
                continue
            hit_request_id = str(hit["request_id"] or "")
            other = self._dedupe_request_for_key(
                conn, dedupe_kind, value, hit_request_id
            )
            if other is not None and str(other["request_id"]) != str(
                row["request_id"]
            ):
                return True
            if not hit_request_id and other is None:
                return True
        return False

    def _decode_request(self, row, conn=None, include_deliveries=False):
        if row is None:
            return None
        item = dict(row)
        item.pop("profile_id", None)
        summary, summary_bad = _parse_json_dict(item.get("summary_json"))
        meta, meta_bad = _parse_json_dict(item.get("meta_json"))
        item["summary"] = summary
        item["meta"] = meta
        item, _malformed = _normalize_payload_dicts(item)
        malformed = []
        if summary_bad:
            malformed.append("summary")
        if meta_bad:
            malformed.append("meta")
        if malformed:
            item["malformed_fields"] = malformed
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
            " ('pending_delivery','delivering','pending','approved','dispatching','delivery_failed')",
            (self.profile_id,),
        ).fetchall()
        for row in rows:
            rid = row["request_id"]
            status = row["status"]
            reason = ""
            if status == "dispatching":
                outbound = conn.execute(
                    "SELECT state FROM outbound_actions"
                    " WHERE profile_id=? AND request_id=? LIMIT 1",
                    (self.profile_id, rid),
                ).fetchone()
                if outbound is not None and str(outbound["state"] or "") in (
                    "dispatching",
                    "unknown",
                ):
                    continue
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
            if status == "approved":
                decided_at = int(row["decided_at"] or row["expires_at"] or 0)
                if decided_at + dispatch_ttl <= now:
                    reason = "approval expired before dispatch"
            elif status in ("pending", "pending_delivery", "delivering", "delivery_failed"):
                if int(row["expires_at"] or 0) <= now:
                    reason = "request expired"
            if not reason:
                continue
            if status in ("pending_delivery", "delivering", "delivery_failed"):
                cur = conn.execute(
                    "UPDATE approval_requests SET status='expired', error=?,"
                    " delivery_owner='', delivery_next_attempt_at=0, terminal_at=?,"
                    " version=version+1"
                    " WHERE profile_id=? AND request_id=? AND status=?",
                    (reason, now, self.profile_id, rid, status),
                )
            else:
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
        allowlist_generation=0,
    ) -> dict:
        now = self.now() if now is None else int(now)
        kind = str(kind or "").strip().lower()
        if kind not in ("reply", "like", "unlike", "tool"):
            raise BrokerError("kind must be reply, like, unlike, or tool")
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
            dedupe_keys = [(f"{'like' if kind == 'unlike' else kind}:tweet", tweet_id)]
            if kind == "reply" and event_uuid:
                dedupe_keys.append((f"{kind}:event", event_uuid))
        request_id = f"r{secrets.token_urlsafe(16)}"
        with self._tx() as conn:
            self._expire_due_tx(conn, now)
            released_duplicates = []
            for dedupe_kind, value in dedupe_keys:
                hit = conn.execute(
                    "SELECT request_id FROM approval_dedupe"
                    " WHERE profile_id=? AND kind=? AND value=?",
                    (self.profile_id, dedupe_kind, value),
                ).fetchone()
                if not hit:
                    continue
                old_request = self._dedupe_request_for_key(
                    conn, dedupe_kind, value, hit["request_id"]
                )
                if self._dedupe_recoverable_predecision(old_request):
                    released_duplicates.append((dedupe_kind, value, old_request))
                    continue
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
                run_count = self.store.run_count_tx(conn, run_key, now)
                if int(max_per_run) <= 0 or run_count >= int(max_per_run):
                    return {"created": False, "reason": "per_run_cap"}
            request_seq = self.store.next_seq(conn, "approval_request_id")
            generation = max(0, int(allowlist_generation or 0))
            conn.execute(
                "INSERT INTO approval_requests(profile_id, id, request_id, kind,"
                " status, tweet_id, event_uuid, author_id, author_username,"
                " conversation_id, trigger, summary_json, meta_json, rubric_version,"
                " created_at, expires_at, tool_gate_resolved, dispatch_fencing_token,"
                " version, allowlist_generation)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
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
                    generation,
                ),
            )
            for dedupe_kind, value, old_request in released_duplicates:
                self._audit(
                    conn,
                    "duplicate_released",
                    detail=(
                        f"{dedupe_kind}={value} "
                        f"previous={old_request['request_id']} "
                        f"status={old_request['status']}"
                    ),
                    now=now,
                )
            for dedupe_kind, value in dedupe_keys:
                conn.execute(
                    "INSERT OR REPLACE INTO approval_dedupe"
                    "(profile_id, kind, value, created_at, seq, request_id)"
                    " VALUES(?,?,?,?,?,?)",
                    (
                        self.profile_id,
                        dedupe_kind,
                        value,
                        now,
                        self.store.next_seq(conn, "approval_dedupe"),
                        request_id,
                    ),
                )
            self._prune_dedupe(conn)
            if run_key and max_per_run is not None:
                self.store.bump_run_usage_tx(conn, run_key, now)
            self._audit(
                conn,
                "created",
                request_id,
                detail=(
                    f"kind={kind} author_id={author_id} "
                    f"author=@{author_username}"
                )[:300],
                now=now,
            )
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
        with self._tx() as conn:
            self._terminalize_resolved_tool_deliveries_tx(conn, now)
            rows = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND status='pending_delivery' AND expires_at > ?"
                " AND delivery_next_attempt_at <= ?"
                " AND NOT (kind='tool' AND tool_gate_resolved != 0)"
                " ORDER BY id ASC LIMIT ?",
                (self.profile_id, now, now, int(limit)),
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

    def active_reply_request_id(self, tweet_id):
        """Return the request_id of an active reply request for this tweet, or None."""
        tweet_id = str(tweet_id or "").strip()
        if not tweet_id:
            return None
        placeholders = ",".join("?" for _ in ACTIVE_REPLY_STATUSES)
        with self.store.read() as conn:
            row = conn.execute(
                "SELECT request_id FROM approval_requests"
                " WHERE profile_id=? AND kind='reply' AND tweet_id=?"
                f" AND status IN ({placeholders})"
                " ORDER BY id DESC LIMIT 1",
                (self.profile_id, tweet_id, *ACTIVE_REPLY_STATUSES),
            ).fetchone()
            return str(row["request_id"]) if row is not None else None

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
        if owner is None or not str(owner).strip():
            return None
        with self.store.read() as conn:
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND kind='reply' AND status='dispatching'"
                " AND tweet_id=? AND dispatch_owner=?"
                " ORDER BY id DESC LIMIT 1",
                (self.profile_id, str(tweet_id or ""), str(owner)),
            ).fetchone()
            return self._decode_request(row, conn, include_deliveries=True)

    def has_dispatching_reply(
        self,
        tweet_id,
        author_username="",
        conversation_id="",
        owner=None,
        *,
        author_id="",
    ) -> bool:
        tweet_id = str(tweet_id or "")
        uid = xbot_identity.normalize_user_id(author_id)
        conversation = str(conversation_id or "")
        if not tweet_id or not uid:
            return False
        with self.store.read() as conn:
            rows = conn.execute(
                "SELECT author_id, conversation_id, dispatch_owner"
                " FROM approval_requests WHERE profile_id=? AND kind='reply'"
                " AND status='dispatching' AND tweet_id=?",
                (self.profile_id, tweet_id),
            ).fetchall()
            for row in rows:
                if xbot_identity.normalize_user_id(row["author_id"] or "") != uid:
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
                "SELECT status, decided_at FROM approval_requests"
                " WHERE profile_id=? AND kind='like' AND tweet_id=?"
                " ORDER BY id DESC LIMIT 1",
                (self.profile_id, str(tweet_id or "")),
            ).fetchone()
            if not row:
                return False
            status = str(row["status"] or "")
            if status == "expired" and row["decided_at"] is None:
                return False
            if status == "delivery_failed" and row["decided_at"] is None:
                return False
            return status in (
                "denied",
                "gate_rejected",
                "expired",
                "delivery_failed",
                "post_failed",
                "dispatch_failed",
                "unknown",
            )

    # ── delivery ─────────────────────────────────────────────────────────────
    def _terminalize_resolved_tool_deliveries_tx(self, conn, now: int) -> list:
        rows = conn.execute(
            "SELECT request_id, status FROM approval_requests"
            " WHERE profile_id=? AND kind='tool' AND tool_gate_resolved != 0"
            " AND status IN ('pending_delivery','delivering')",
            (self.profile_id,),
        ).fetchall()
        closed = []
        for row in rows:
            rid = row["request_id"]
            status = row["status"]
            cur = conn.execute(
                "UPDATE approval_requests SET status='delivery_failed',"
                " error='tool approval gate already resolved', delivery_owner='',"
                " delivery_next_attempt_at=0, terminal_at=?, version=version+1"
                " WHERE profile_id=? AND request_id=? AND status=?",
                (now, self.profile_id, rid, status),
            )
            if cur.rowcount == 1:
                self._audit(
                    conn,
                    "delivery_failed",
                    rid,
                    detail="tool approval gate already resolved",
                    now=now,
                )
                closed.append(rid)
        return closed

    def claim_delivery(self, request_id, owner, now=None):
        now = self.now() if now is None else int(now)
        request_id = str(request_id or "")
        with self._tx() as conn:
            self._expire_due_tx(conn, now)
            self._terminalize_resolved_tool_deliveries_tx(conn, now)
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, request_id),
            ).fetchone()
            if row is None or row["status"] != "pending_delivery":
                return None
            if int(row["expires_at"] or 0) <= now:
                return None
            if int(row["delivery_next_attempt_at"] or 0) > now:
                return None
            current_attempts = int(row["delivery_attempts"] or 0)
            max_attempts = int(self.config.approval_cfg()["delivery_max_attempts"])
            if current_attempts >= max_attempts:
                conn.execute(
                    "UPDATE approval_requests SET status='delivery_failed',"
                    " error='delivery attempts exhausted', delivery_owner='',"
                    " delivery_next_attempt_at=0, terminal_at=?, version=version+1"
                    " WHERE profile_id=? AND request_id=?"
                    " AND status='pending_delivery'",
                    (now, self.profile_id, request_id),
                )
                self._audit(
                    conn,
                    "delivery_failed",
                    request_id,
                    detail=f"attempts={current_attempts} max={max_attempts}",
                    now=now,
                )
                return None
            attempt = current_attempts + 1
            cur = conn.execute(
                "UPDATE approval_requests SET status='delivering', delivery_owner=?,"
                " delivery_attempts=?, delivery_next_attempt_at=0,"
                " version=version+1"
                " WHERE profile_id=? AND request_id=? AND status='pending_delivery'"
                " AND expires_at > ? AND delivery_next_attempt_at <= ?",
                (
                    str(owner or "")[:128],
                    attempt,
                    self.profile_id,
                    request_id,
                    now,
                    now,
                ),
            )
            if cur.rowcount != 1:
                return None
            self._audit(
                conn,
                "delivery_attempted",
                request_id,
                detail=f"attempt={attempt}",
                now=now,
            )
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, request_id),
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
                delivery_id = self.store.next_seq(conn, "approval_delivery")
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
            attempts = int(row["delivery_attempts"] or 0)
            cfg = self.config.approval_cfg()
            max_attempts = int(cfg["delivery_max_attempts"])
            expires_at = int(row["expires_at"] or 0)
            expired = now >= expires_at
            tool_blocked = (
                str(row["kind"] or "") == "tool"
                and int(row["tool_gate_resolved"] or 0) != 0
            )
            if expired:
                conn.execute(
                    "UPDATE approval_requests SET status='expired', error=?,"
                    " delivery_owner='', delivery_next_attempt_at=0, terminal_at=?,"
                    " version=version+1 WHERE profile_id=? AND request_id=?"
                    " AND status IN ('delivering','pending_delivery')",
                    (
                        "request expired before delivery",
                        now,
                        self.profile_id,
                        str(request_id),
                    ),
                )
                self._audit(
                    conn,
                    "expired",
                    request_id,
                    detail="request expired before delivery",
                    now=now,
                )
                return {
                    "updated": True,
                    "status": "expired",
                    "sent": 0,
                    "retryable": False,
                    "delivery_attempts": attempts,
                }
            if tool_blocked:
                conn.execute(
                    "UPDATE approval_requests SET status='delivery_failed',"
                    " error='tool approval gate already resolved', delivery_owner='',"
                    " delivery_next_attempt_at=0, terminal_at=?, version=version+1"
                    " WHERE profile_id=? AND request_id=?"
                    " AND status IN ('delivering','pending_delivery')",
                    (now, self.profile_id, str(request_id)),
                )
                self._audit(
                    conn,
                    "delivery_failed",
                    request_id,
                    detail="tool approval gate already resolved",
                    now=now,
                )
                return {
                    "updated": True,
                    "status": "delivery_failed",
                    "sent": sent,
                    "retryable": False,
                    "delivery_attempts": attempts,
                }
            if sent:
                conn.execute(
                    "UPDATE approval_requests SET status='pending', error='',"
                    " delivery_owner='', delivery_next_attempt_at=0,"
                    " version=version+1 WHERE profile_id=? AND request_id=?"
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
                return {"updated": True, "status": "pending", "sent": sent}
            detail = "; ".join(errors)[:280] or "no delivery target succeeded"
            detail = safe_error(detail, 300)
            real_target = any(
                str(item.get("platform") or "") in ("matrix", "telegram")
                for item in results
            )
            if (
                real_target
                and not tool_blocked
                and attempts < max_attempts
                and row["decided_at"] is None
            ):
                base = int(cfg["delivery_retry_seconds"])
                delay = min(3600, base * (2 ** max(0, attempts - 1)))
                next_attempt_at = now + delay
                conn.execute(
                    "UPDATE approval_requests SET status='pending_delivery',"
                    " error=?, delivery_owner='', delivery_next_attempt_at=?,"
                    " version=version+1 WHERE profile_id=? AND request_id=?"
                    " AND status IN ('delivering','pending_delivery')",
                    (detail, next_attempt_at, self.profile_id, str(request_id)),
                )
                self._audit(
                    conn,
                    "delivery_failed",
                    request_id,
                    detail=(
                        f"attempt={attempts}/{max_attempts} "
                        f"retry_at={next_attempt_at}: {detail}"
                    ),
                    now=now,
                )
                return {
                    "updated": True,
                    "status": "delivery_failed",
                    "sent": 0,
                    "retryable": True,
                    "delivery_attempts": attempts,
                    "next_attempt_at": next_attempt_at,
                }
            conn.execute(
                "UPDATE approval_requests SET status='delivery_failed', error=?,"
                " delivery_owner='', delivery_next_attempt_at=0, terminal_at=?,"
                " version=version+1 WHERE profile_id=? AND request_id=?"
                " AND status IN ('delivering','pending_delivery')",
                (detail, now, self.profile_id, str(request_id)),
            )
            self._audit(conn, "delivery_failed", request_id, detail=detail, now=now)
            return {
                "updated": True,
                "status": "delivery_failed",
                "sent": 0,
                "retryable": False,
                "delivery_attempts": attempts,
            }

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
            fence = self.store.next_seq(conn, "dispatch_fencing_token")
            prev = int(row["dispatch_fencing_token"] or 0)
            if fence <= prev:
                fence = prev + 1
                self.store.set_seq_at_least(conn, "dispatch_fencing_token", fence)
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
        if status not in ("dispatched", "gate_rejected", "post_failed", "dispatch_failed", "unknown"):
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
        """Close a tool approval request from a gate outcome; never overwrite a decided/executed request."""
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
            ) or row["decided_at"] is not None:
                result = {"updated": False, "status": row["status"]}
                if row["status"] == "dispatching":
                    result["reason"] = "dispatch_in_progress"
                return result
            cur = conn.execute(
                "UPDATE approval_requests SET status=?, error=?, delivery_owner='',"
                " delivery_next_attempt_at=0, terminal_at=?, version=version+1"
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

    def close_tool_request_terminal(self, request_id, status, error="", now=None):
        """Close an undecided tool request or finish approved/dispatching via dispatch state."""
        now = self.now() if now is None else int(now)
        closed = self.close_tool_request(request_id, status, error, now=now)
        if closed.get("updated") or closed.get("reason") == "not_found":
            return closed
        if status not in (
            "dispatched",
            "gate_rejected",
            "post_failed",
            "dispatch_failed",
        ):
            return closed
        row = self.get_request(request_id) or {}
        current = str(row.get("status") or "")
        if current == "approved":
            claimed = self.claim_dispatch(
                request_id, f"tool-terminal:{request_id}", now=now
            )
            if claimed is None:
                latest = self.get_request(request_id) or {}
                return {
                    "updated": False,
                    "status": str(latest.get("status") or current),
                }
            return self.complete_dispatch(
                request_id,
                status,
                error,
                now=now,
                owner=claimed.get("dispatch_owner"),
                fencing_token=claimed.get("dispatch_fencing_token"),
                version=claimed.get("version"),
            )
        if current == "dispatching":
            row = self.get_request(request_id) or {}
            return self.complete_dispatch(
                request_id,
                status,
                error,
                now=now,
                owner=row.get("dispatch_owner"),
                fencing_token=row.get("dispatch_fencing_token"),
                version=row.get("version"),
            )
        return closed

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
        if status not in ("dispatched", "gate_rejected", "post_failed", "dispatch_failed", "unknown"):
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
        """Recover pre-decision prompt deliveries; never replay X dispatch/work."""
        now = self.now() if now is None else int(now)
        cfg = self.config.approval_cfg()
        max_attempts = int(cfg["delivery_max_attempts"])
        with self._tx() as conn:
            interrupted_delivery = 0
            requeued_delivery = 0
            delivering_rows = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND status='delivering'",
                (self.profile_id,),
            ).fetchall()
            for row in delivering_rows:
                rid = row["request_id"]
                interrupted_delivery += 1
                expired_request = int(row["expires_at"] or 0) <= now
                tool_blocked = (
                    str(row["kind"] or "") == "tool"
                    and int(row["tool_gate_resolved"] or 0) != 0
                )
                if expired_request:
                    conn.execute(
                        "UPDATE approval_requests SET status='expired',"
                        " error='request expired during delivery', delivery_owner='',"
                        " delivery_next_attempt_at=0, terminal_at=?, version=version+1"
                        " WHERE profile_id=? AND request_id=? AND status='delivering'",
                        (now, self.profile_id, rid),
                    )
                    self._audit(
                        conn,
                        "expired",
                        rid,
                        detail="delivery interrupted and expired on restart",
                        now=now,
                    )
                elif tool_blocked:
                    conn.execute(
                        "UPDATE approval_requests SET status='delivery_failed',"
                        " error='delivery interrupted by restart', delivery_owner='',"
                        " delivery_next_attempt_at=0, terminal_at=?, version=version+1"
                        " WHERE profile_id=? AND request_id=? AND status='delivering'",
                        (now, self.profile_id, rid),
                    )
                    self._audit(
                        conn,
                        "delivery_failed",
                        rid,
                        detail="delivery interrupted by restart after tool gate resolution",
                        now=now,
                    )
                elif int(row["delivery_attempts"] or 0) >= max_attempts:
                    conn.execute(
                        "UPDATE approval_requests SET status='delivery_failed',"
                        " error='delivery interrupted by restart after max attempts',"
                        " delivery_owner='', delivery_next_attempt_at=0,"
                        " terminal_at=?, version=version+1"
                        " WHERE profile_id=? AND request_id=? AND status='delivering'",
                        (now, self.profile_id, rid),
                    )
                    self._audit(
                        conn,
                        "delivery_failed",
                        rid,
                        detail="delivery interrupted by restart after max attempts",
                        now=now,
                    )
                elif self._dedupe_conflict_tx(conn, row):
                    conn.execute(
                        "UPDATE approval_requests SET status='delivery_failed',"
                        " error='delivery interrupted by restart after dedupe superseded',"
                        " delivery_owner='', delivery_next_attempt_at=0,"
                        " terminal_at=?, version=version+1"
                        " WHERE profile_id=? AND request_id=? AND status='delivering'",
                        (now, self.profile_id, rid),
                    )
                    self._audit(
                        conn,
                        "delivery_failed",
                        rid,
                        detail="delivery interrupted by restart after dedupe superseded",
                        now=now,
                    )
                else:
                    conn.execute(
                        "UPDATE approval_requests SET status='pending_delivery',"
                        " error='delivery interrupted by restart', delivery_owner='',"
                        " delivery_next_attempt_at=?, version=version+1"
                        " WHERE profile_id=? AND request_id=? AND status='delivering'",
                        (now, self.profile_id, rid),
                    )
                    self._audit(
                        conn,
                        "recovered_delivery_requeued",
                        rid,
                        detail="delivery interrupted by restart",
                        now=now,
                    )
                    requeued_delivery += 1
            self._terminalize_resolved_tool_deliveries_tx(conn, now)
            interrupted_dispatch = conn.execute(
                "UPDATE approval_requests SET status='dispatch_failed',"
                " error='dispatch interrupted by restart',"
                " dispatch_result='dispatch_failed', dispatch_owner='',"
                " terminal_at=?, version=version+1"
                " WHERE profile_id=? AND status='dispatching'"
                " AND NOT EXISTS (SELECT 1 FROM outbound_actions o"
                " WHERE o.profile_id=approval_requests.profile_id"
                " AND o.request_id=approval_requests.request_id"
                " AND o.state IN ('dispatching','unknown'))",
                (now, self.profile_id),
            ).rowcount
            if requeued_delivery:
                self._audit(
                    conn,
                    "recovered_delivery_requeued",
                    detail=(
                        f"requeued={requeued_delivery}"
                        f" interrupted={interrupted_delivery}"
                    ),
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
            undelivered_rows = conn.execute(
                "SELECT request_id, kind, status, delivery_attempts,"
                " delivery_next_attempt_at, expires_at FROM approval_requests"
                " WHERE profile_id=? AND decided_at IS NULL AND expires_at > ?"
                " AND status IN ('pending_delivery','delivery_failed')"
                " ORDER BY id ASC LIMIT 20",
                (self.profile_id, now),
            ).fetchall()
            undelivered = [dict(row) for row in undelivered_rows]
            return {
                "interrupted_delivery": int(interrupted_delivery),
                "interrupted_dispatch": int(interrupted_dispatch),
                "requeued_delivery": int(requeued_delivery),
                "expired": expired,
                "undelivered": undelivered,
            }

    def requeue_delivery(self, request_id, *, actor=None, now=None) -> dict:
        """Redrive one unexpired, undecided request whose prompt delivery failed."""
        now = self.now() if now is None else int(now)
        request_id = str(request_id or "")
        ident = self.match_operator(actor)
        if ident is None:
            with self._tx() as conn:
                self._audit(
                    conn,
                    "requeue_forged",
                    request_id,
                    actor=actor,
                    detail="identity mismatch",
                    now=now,
                )
            return {
                "ok": False,
                "outcome": "forged",
                "reason": "operator identity mismatch",
            }
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, request_id),
            ).fetchone()
            if row is None:
                return {"ok": False, "outcome": "not_found"}
            status = str(row["status"] or "")
            if str(row["kind"] or "") == "tool":
                return {
                    "ok": False,
                    "outcome": "not_eligible",
                    "status": status,
                    "reason": "CLI requeue is reply/like only; tool prompt delivery is managed by the gateway gate",
                }
            if status == "expired":
                return {
                    "ok": False,
                    "outcome": "expired",
                    "status": status,
                    "reason": "request expired; create a fresh request with a new TTL",
                }
            if row["decided_at"] is not None or status in (
                "approved",
                "denied",
                "dispatching",
                "dispatched",
                "gate_rejected",
                "post_failed",
                "dispatch_failed",
                "pending",
            ):
                return {
                    "ok": False,
                    "outcome": "terminal",
                    "status": status,
                    "reason": "request is already decided, delivered, or dispatched",
                }
            if status == "delivering":
                return {
                    "ok": False,
                    "outcome": "not_eligible",
                    "status": status,
                    "reason": "delivery is in progress",
                }
            if status not in ("delivery_failed", "pending_delivery"):
                return {
                    "ok": False,
                    "outcome": "not_eligible",
                    "status": status,
                    "reason": "request is not a failed pre-decision delivery",
                }
            if int(row["expires_at"] or 0) <= now:
                if status != "expired":
                    conn.execute(
                        "UPDATE approval_requests SET status='expired',"
                        " error='request expired', delivery_owner='',"
                        " delivery_next_attempt_at=0, terminal_at=?, version=version+1"
                        " WHERE profile_id=? AND request_id=? AND status=?",
                        (now, self.profile_id, request_id, status),
                    )
                    self._audit(
                        conn,
                        "expired",
                        request_id,
                        detail="requeue rejected after expiry",
                        now=now,
                    )
                return {
                    "ok": False,
                    "outcome": "expired",
                    "status": "expired",
                    "reason": "request expired; create a fresh request with a new TTL",
                }
            if self._dedupe_conflict_tx(conn, row):
                return {
                    "ok": False,
                    "outcome": "conflict",
                    "status": status,
                    "reason": "dedupe belongs to a newer request",
                }
            attempts = int(row["delivery_attempts"] or 0)
            conn.execute(
                "UPDATE approval_requests SET status='pending_delivery',"
                " delivery_owner='', delivery_attempts=0,"
                " delivery_next_attempt_at=0, error='', version=version+1"
                " WHERE profile_id=? AND request_id=? AND status=?",
                (self.profile_id, request_id, status),
            )
            self._audit(
                conn,
                "requeued",
                request_id,
                actor=ident,
                detail=f"previous_status={status} attempts={attempts}",
                now=now,
            )
            updated = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, request_id),
            ).fetchone()
            return {
                "ok": True,
                "outcome": "requeued",
                "status": "pending_delivery",
                "request": self._decode_request(updated, conn, include_deliveries=True),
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
    state=None,
    now=None,
    moderation_checked=False,
    allowlist_generation=None,
) -> dict:
    """Record a non-allowlisted mention observation; no LLM, counters or X write."""
    config = xbot_settings.PluginConfig(settings=settings, profile_home=profile_home)
    approval = config.approval_cfg()
    if approval["mode"] != "on":
        return {"created": False, "reason": "approval_disabled"}
    if _cfg_dry_run(cfg):
        return {"created": False, "reason": "dry_run"}
    if allowlist_nonempty is None:
        if isinstance(cfg, dict):
            allowlist_nonempty = bool(xbot_allowlist.allowlist_ids(cfg))
        else:
            allowlist_nonempty = False
    if not allowlist_nonempty:
        return {"created": False, "reason": "empty_allowlist"}
    tweet_id = str(tweet_id or "").strip()
    if not tweet_id:
        return {"created": False, "reason": "missing_tweet_id"}
    author = str(author_username or "").strip().lower().lstrip("@")
    author_id = str(author_id or "").strip()
    author_id = author_id if author_id.isascii() and author_id.isdigit() else ""
    bot_name = os.environ.get("XBOT_BOT_USERNAME", "").strip().lower().lstrip("@")
    bot_id = os.environ.get("XBOT_USER_ID", "").strip()
    if (bot_name and author == bot_name) or (bot_id and author_id == bot_id):
        return {"created": False, "reason": "self_mention"}
    if not moderation_checked:
        moderation = xbot_moderation.moderate_inbound_for_config(
            text, cfg, profile_home=profile_home
        )
        if moderation["blocked"]:
            return {"created": False, "reason": moderation["reason"]}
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
    day = xbot_store.utc_day(
        state_store.now() if now is None else int(now)
    )
    if isinstance(cfg, dict) and cfg.get("max_day") is not None:
        max_day = max(0, int(cfg.get("max_day") or 0))
        if state_store.usage_count("reply", "", day) >= max_day:
            return {"created": False, "reason": "daily_cap"}
    if isinstance(cfg, dict) and cfg.get("max_user_day") is not None:
        max_user_day = max(0, int(cfg.get("max_user_day") or 0))
        cap_subject = author_id or author
        if cap_subject and state_store.usage_count("reply", cap_subject, day) >= max_user_day:
            return {"created": False, "reason": "per_user_cap"}
    import xbot_optout

    optout = xbot_optout.evaluate_suppression(
        text=text or "",
        author_username=author,
        author_id=author_id,
        tweet_id=tweet_id,
        conversation_id=conversation_id or tweet_id,
        profile_home=profile_home,
        now=now,
        record=not bool((cfg or {}).get("dry_run")) if isinstance(cfg, dict) else True,
    )
    if optout.get("blocked"):
        return {
            "created": False,
            "reason": str(optout.get("reason") or "opt-out blocked"),
            "gate_rejected": True,
            "optout_code": str(optout.get("code") or ""),
        }
    store = broker_obj
    summary: dict[str, object] = {
        "tweet_id": tweet_id,
        "author_id": author_id,
        "author_username": author,
        "tweet_text": clip_untrusted(text, 400),
    }
    meta: dict[str, object] = {}
    if author_id:
        meta["author_id"] = author_id
    if allowlist_generation is not None:
        generation = max(0, int(allowlist_generation or 0))
        summary["allowlist_generation"] = generation
        meta["allowlist_generation"] = generation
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
        allowlist_generation=allowlist_generation or 0,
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
    """Allow legacy request IDs starting with '-' after show/approve/deny/requeue."""
    args = [str(item) for item in argv]
    for index, token in enumerate(args):
        if token in ("show", "approve", "deny", "requeue"):
            if index + 1 < len(args):
                candidate = args[index + 1]
                if candidate.startswith("-") and candidate not in ("-", "--", "-h", "--help"):
                    return args[: index + 1] + ["--", candidate] + args[index + 2 :]
            break
    return args


def _attach_outbound_display(broker, rows) -> None:
    """Best-effort read-only outbox display for CLI list/show."""
    try:
        import xbot_outbound

        ledger = xbot_outbound.OutboundLedger(
            store=broker.store,
            profile_home=getattr(getattr(broker, "config", None), "profile_home", None),
        )
    except Exception:  # noqa: BLE001 - display must never break CLI
        return
    for row in rows:
        if not isinstance(row, dict):
            continue
        rid = str(row.get("request_id") or "")
        try:
            row["outbound_actions"] = ledger.list_actions(request_id=rid, limit=5)
        except Exception:  # noqa: BLE001
            row["outbound_actions"] = []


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
    p_requeue = sub.add_parser(
        "requeue", help="requeue an unexpired failed approval prompt delivery"
    )
    p_requeue.add_argument("request_id")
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
        _attach_outbound_display(broker, rows)
        if args.as_json:
            print(json.dumps(rows, indent=2, sort_keys=True))
        else:
            for row in rows:
                actions = row.get("outbound_actions") or []
                action_text = (
                    " outbound="
                    + ",".join(
                        f"{a.get('action_id')}:{a.get('state')}" for a in actions
                    )
                    if actions
                    else ""
                )
                print(
                    f"{row['request_id']} {row['kind']} {row['status']} "
                    f"tweet={row['tweet_id']} author=@{row.get('author_username') or 'unknown'} "
                    f"expires={_utc(row.get('expires_at'))}{action_text}"
                )
        return 0
    if args.command == "show":
        row = broker.get_request(args.request_id)
        if row is None:
            print("error: request not found", file=sys.stderr)
            return 1
        _attach_outbound_display(broker, [row])
        if args.as_json:
            print(json.dumps(row, indent=2, sort_keys=True))
        else:
            print(format_prompt(row, platform="cli"))
            print(f"status: {row['status']}")
            if row.get("error"):
                print(f"error: {row['error']}")
            attempts = int(row.get("delivery_attempts") or 0)
            if attempts:
                next_attempt = row.get("delivery_next_attempt_at") or 0
                next_text = _utc(next_attempt) if next_attempt else "now"
                print(f"delivery_attempts: {attempts} next_attempt: {next_text}")
            for delivery in row.get("deliveries") or []:
                print(
                    f"delivery: {delivery['platform']} {delivery['status']} "
                    f"chat={delivery['chat_id']} message={delivery['message_id']}"
                )
            for action in row.get("outbound_actions") or []:
                print(
                    f"outbound: {action.get('action_id')} {action.get('action_kind')} "
                    f"state={action.get('state')} post={action.get('post_id') or '-'} "
                    f"error_class={action.get('error_class') or '-'}"
                )
            if str(row.get("status") or "") == "unknown":
                print(
                    "reconciliation: unknown outcome is terminal for dispatch; "
                    "only read-only official X evidence can resolve it (never auto-replayed)"
                )
        return 0
    actor, error = _cli_identity(config)
    if actor is None:
        print(f"error: {error}", file=sys.stderr)
        return 1
    if args.command == "requeue":
        result = broker.requeue_delivery(args.request_id, actor=actor)
        if args.as_json:
            print(json.dumps(result, indent=2, sort_keys=True))
        else:
            if result.get("ok"):
                print(f"requeued: {result.get('status')}")
            else:
                reason = result.get("reason") or ""
                print(
                    f"error: {result.get('outcome')} {result.get('status') or ''} {reason}".strip(),
                    file=sys.stderr,
                )
        return 0 if result.get("ok") else 1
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
