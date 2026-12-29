"""xbot_approval_gateway: per-profile gateway delivery + dispatch for approvals.

Uses Hermes'' existing platform handlers (Telegram PTB Application, Matrix native
client) supplied through ``ctx.register_platform_handler``; never creates a second
client. Prompts are delivered only to exact configured operator chats; decisions are
verified by the broker against exact identity + delivered message ID. Approved
mentions are dispatched through the normal gateway X turn with a single-event role
authorization claim; approved likes execute through xbot_reactions with all policy
gates rechecked.
"""
from __future__ import annotations

import asyncio
import collections
import html as _html
import logging
import os
import re
import threading
import uuid

_HERE = os.path.dirname(os.path.abspath(__file__))
import sys

if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import xbot_approval
import xbot_outbound
import xbot_rate_limit
import xbot_reply_notice
import xbot_settings
import xbot_tool_approval

log = logging.getLogger("plugins.platforms.xbot.approval")

_MAX_MATRIX_SEEDED_PROMPTS = 100
_MAX_MATRIX_RESOLVED_PROMPTS = 200
_MATRIX_PROMPT_OPEN_STATUSES = ("pending_delivery", "delivering", "pending")

_APPROVAL_COMMAND_VERBS = frozenset({"list", "show", "approve", "deny", "help"})
_DIGEST_REFRESH_OUTCOMES = frozenset(
    {
        "decided",
        "already_decided",
        "gate_resolution_failed",
        "expired",
        "conflict",
        "terminal",
    }
)


def _platform_value(value):
    value = getattr(value, "value", value)
    return str(value or "").strip().lower()


def is_approval_command_text(text):
    """True for a strict xbot approval inbox command invocation.

    Grammar: ``xbot list|show|approve|deny|help`` plus optional trailing tokens.
    Non-command chat and other slash commands never match.
    """
    raw = str(text or "").strip()
    if not raw:
        return False
    tokens = raw.split()
    if len(tokens) < 2:
        return False
    if tokens[0].lower() != "xbot":
        return False
    return tokens[1].lower() in _APPROVAL_COMMAND_VERBS


def _configured_target(cfg, platform):
    if platform == "matrix":
        return str(cfg.get("matrix_room_id") or "")
    if platform == "telegram":
        return str(cfg.get("telegram_chat_id") or "")
    return ""


def _is_native_command_candidate(text, reply_to=""):
    """Whether a native transport should process text as an approval command.

    Strict command grammar always proceeds to handle_inbox_command (so malformed
    arguments still get an acknowledgement). Bare ``xbot`` or malformed
    approve/deny variants are only treated as attempts when they reply to an
    approval surface; ordinary chat starting with the word xbot is ignored so
    the normal agent path handles it without an unsolicited rejection ack.
    """
    if is_approval_command_text(text):
        return True
    tokens = str(text or "").strip().split()
    if not tokens or tokens[0].lower() != "xbot":
        return False
    if not reply_to:
        return False
    if len(tokens) == 1:
        return True
    second = tokens[1].lower()
    return second.startswith("approve") or second.startswith("deny")


def _strip_matrix_reply_fallback(body):
    """Strip a Matrix rich-reply fallback prefix (``> quote\\n\\nreply``)."""
    text = str(body or "")
    if not text.startswith("> "):
        return text
    stripped = []
    past_fallback = False
    for line in text.split("\n"):
        if not past_fallback:
            if line.startswith("> ") or line == ">":
                continue
            past_fallback = True
            if line == "":
                continue
        stripped.append(line)
    return "\n".join(stripped) if stripped else text


def _strip_matrix_mentions(body, own_mxid=""):
    """Strip explicit own-MXID / @localpart mention tokens from command text."""
    text = str(body or "")
    own = str(own_mxid or "").strip()
    if own:
        text = text.replace(own, "")
        localpart = own.split(":", 1)[0].lstrip("@")
        if localpart:
            text = re.sub(
                r"(?<![\w])@" + re.escape(localpart) + r"\b",
                "",
                text,
                flags=re.IGNORECASE,
            )
    text = re.sub(r"[ \t]{2,}", " ", text)
    text = re.sub(r"\s+([,.;:!?])", r"\1", text)
    return text.strip()


def normalize_matrix_command_body(body, *, has_reply=False, own_mxid=""):
    """Mirror Hermes Matrix normalization before approval command parsing."""
    text = str(body or "")
    if has_reply and text.startswith("> "):
        text = _strip_matrix_reply_fallback(text)
    return _strip_matrix_mentions(text, own_mxid)


def _matrix_adapter_is_hermes_like(adapter):
    """True for the Hermes Matrix adapter (or a realistic test double).

    Hermes' send/edit helpers extract outbound ``m.mentions`` from raw prompt
    text and strip image Markdown before conversion; approval prompts, cards,
    digests and acks must bypass those helpers and use the local safe content
    builder via the Matrix client instead.
    """
    if adapter is None:
        return False
    for attr in (
        "_build_text_message_content",
        "format_message",
        "_markdown_to_html",
        "_inject_outbound_mention_links",
        "_protect_outbound_mention_regions",
        "_is_self_sender",
        "_user_id",
        "_client",
    ):
        if hasattr(adapter, attr):
            return True
    module = str(getattr(type(adapter), "__module__", "") or "").lower()
    return "matrix" in module and "plugin" in module


def pre_gateway_dispatch(
    event=None, *, settings=None, profile_home=None, gateway=None, session_store=None, **kwargs
):
    """Hermes pre_gateway_dispatch hook: skip normal agent dispatch for inbox commands.

    Only strict approval commands in the exact configured approval room/chat are
    skipped; the native approval handler remains the sole decision consumer.
    Any error fails open (returns None) so gateway dispatch is never crashed.
    """
    try:
        if event is None:
            return None
        text = getattr(event, "text", "")
        if not is_approval_command_text(text):
            return None
        source = getattr(event, "source", None)
        platform_raw = getattr(source, "platform", None) if source is not None else None
        if platform_raw is None:
            platform_raw = getattr(event, "platform", None)
        platform = _platform_value(platform_raw)
        if platform not in ("matrix", "telegram"):
            return None
        chat_id = getattr(source, "chat_id", None) if source is not None else None
        if chat_id is None:
            chat_id = getattr(event, "chat_id", None)
        if chat_id is None:
            return None
        cfg = xbot_settings.PluginConfig(
            settings=settings or {}, profile_home=profile_home
        ).approval_cfg()
        target = _configured_target(cfg, platform)
        if not target or str(chat_id) != target:
            return None
        return {"action": "skip", "reason": "xbot approval command"}
    except Exception as exc:  # noqa: BLE001 - hook must fail open for gateway dispatch
        try:
            log.debug(
                "xbot pre_gateway_dispatch hook failed open: %s",
                xbot_approval.safe_error(exc),
            )
        except Exception:
            pass
        return None


def _inline_matrix_html(text):
    """Markdown inline subset -> escaped Matrix HTML (stdlib only, no raw HTML)."""
    raw = str(text or "").replace("\x00", "")
    code_spans = []

    def _code_match(match):
        content = match.group(2)
        if (
            len(content) >= 2
            and content.startswith(" ")
            and content.endswith(" ")
            and content.strip(" ")
        ):
            content = content[1:-1]
        code_spans.append(content)
        return f"\x00{len(code_spans) - 1}\x00"

    tokenized = re.sub(r"(`+)(?!`)([^\n]+?)(?<!`)\1(?!`)", _code_match, raw)
    escaped = _html.escape(tokenized, quote=False)
    for pattern, repl in (
        (r"\*\*(.+?)\*\*", r"<strong>\1</strong>"),
        (r"__(.+?)__", r"<strong>\1</strong>"),
        (r"~~(.+?)~~", r"<del>\1</del>"),
        (r"(?<!\*)\*(?!\*)(.+?)(?<!\*)\*(?!\*)", r"<em>\1</em>"),
    ):
        escaped = re.sub(pattern, repl, escaped, flags=re.DOTALL)
    for index, content in enumerate(code_spans):
        escaped = escaped.replace(
            f"\x00{index}\x00",
            f"<code>{_html.escape(content, quote=False)}</code>",
        )
    return escaped


def _fallback_markdown_to_matrix_html(text):
    """Bounded stdlib Markdown -> sanitized Matrix HTML fallback for digest edits."""
    lines = (
        str(text or "").replace("\r\n", "\n").replace("\r", "\n").split("\n")
    )
    out = []
    paragraph = []

    def flush_paragraph():
        if paragraph:
            out.append("<br>\n".join(_inline_matrix_html(line) for line in paragraph))
            paragraph.clear()

    index = 0
    while index < len(lines):
        line = lines[index]
        fence = re.match(r"^\s*(`{3,}|~{3,})(.*)$", line)
        if fence:
            flush_paragraph()
            marker = fence.group(1)
            info = fence.group(2).strip()
            code_lines = []
            index += 1
            close_re = re.compile(
                r"^\s*" + re.escape(marker[0]) + "{" + str(len(marker)) + r",}\s*$"
            )
            while index < len(lines):
                if close_re.match(lines[index]):
                    index += 1
                    break
                code_lines.append(lines[index])
                index += 1
            code = "\n".join(code_lines)
            language = info.split()[0] if info else ""
            class_attr = ""
            if re.fullmatch(r"[A-Za-z0-9_+.-]{1,64}", language or ""):
                class_attr = f' class="language-{_html.escape(language, quote=True)}"'
            out.append(
                f"<pre><code{class_attr}>{_html.escape(code, quote=False)}</code></pre>"
            )
            continue
        if re.match(r"^\s*([-*_])\s*\1\s*\1[\s\-*_]*$", line):
            flush_paragraph()
            out.append("<hr>")
            index += 1
            continue
        heading = re.match(r"^(#{1,6})\s+(.*)$", line)
        if heading:
            flush_paragraph()
            level = len(heading.group(1))
            out.append(
                f"<h{level}>{_inline_matrix_html(heading.group(2).strip())}</h{level}>"
            )
            index += 1
            continue
        if re.match(r"^\s*>\s?", line):
            flush_paragraph()
            quoted = []
            while index < len(lines) and re.match(r"^\s*>\s?", lines[index]):
                quoted.append(re.sub(r"^\s*>\s?", "", lines[index]))
                index += 1
            out.append(
                "<blockquote>"
                + "<br>".join(_inline_matrix_html(item) for item in quoted)
                + "</blockquote>"
            )
            continue
        unordered = re.match(r"^\s*[-*+]\s+(.*)$", line)
        if unordered:
            flush_paragraph()
            items = []
            while index < len(lines):
                match = re.match(r"^\s*[-*+]\s+(.*)$", lines[index])
                if not match:
                    break
                items.append(_inline_matrix_html(match.group(1)))
                index += 1
            out.append(
                "<ul>" + "".join(f"<li>{item}</li>" for item in items) + "</ul>"
            )
            continue
        ordered = re.match(r"^\s*\d+[.)]\s+(.*)$", line)
        if ordered:
            flush_paragraph()
            items = []
            while index < len(lines):
                match = re.match(r"^\s*\d+[.)]\s+(.*)$", lines[index])
                if not match:
                    break
                items.append(_inline_matrix_html(match.group(1)))
                index += 1
            out.append(
                "<ol>" + "".join(f"<li>{item}</li>" for item in items) + "</ol>"
            )
            continue
        if not line.strip():
            flush_paragraph()
            index += 1
            continue
        paragraph.append(line)
        index += 1
    flush_paragraph()
    return "\n".join(part for part in out if part)


def build_matrix_text_content(text, adapter=None):
    """Build Matrix m.text content with sanitized local Markdown HTML.

    Always uses the bounded local converter (which understands the dynamic
    ``~~~``/backtick fences emitted by approval rendering and escapes all
    untrusted text) instead of delegating to a host adapter fallback that may
    mis-handle tilde fences. Never derives ``m.mentions`` or strips Markdown
    image syntax from prompt text. The same shape is used for normal sends,
    top-level digest edits and m.new_content.
    """
    body = str(text or "")
    html = _fallback_markdown_to_matrix_html(body)
    content = {"msgtype": "m.text", "body": body}
    if html and html.strip():
        content["format"] = "org.matrix.custom.html"
        content["formatted_body"] = html
    return content


def _int_if_digits(value):
    text = str(value or "").strip()
    return int(text) if re.fullmatch(r"-?\d+", text) else text


class ApprovalGatewayRuntime:
    """Gateway-side broker delivery/dispatch loop bound to one profile."""

    def __init__(self, profile_home=None, settings=None, tool_controller=None):
        self.profile_home = profile_home
        self.settings = dict(settings or {})
        self.config = xbot_settings.PluginConfig(
            settings=self.settings, profile_home=self.profile_home
        )
        self.broker = xbot_approval.ApprovalBroker(
            profile_home=self.profile_home, settings=self.settings
        )
        self._tool_controller = tool_controller or xbot_tool_approval.ToolApprovalController(
            profile_home=self.profile_home,
            settings=self.settings,
            broker=self.broker,
        )
        self.owner = f"gateway:{os.getpid()}:{uuid.uuid4().hex[:8]}"
        self._telegram = None
        self._matrix = None
        # key (room_id, message_id) -> {"request_id": str, "ids": [reaction event id]}
        self._matrix_seeded_reactions = {}
        # keys already resolved: a late seed for them is redacted, never stored
        self._matrix_resolved_keys = {}
        self._matrix_seed_tasks = set()
        self._matrix_cleanup_tasks = set()
        self._matrix_cleanup_delay_seconds = 5.0
        self._adapter = None
        self._outbound = None
        self._loop_task = None
        self._wake = None
        self._starting_lock = None
        self._pending_like_notices = collections.deque(maxlen=200)
        self._like_notice_lock = threading.Lock()
        self._loop = None

    # ── wiring ───────────────────────────────────────────────────────────────
    def register_handlers(self, ctx) -> bool:
        register = getattr(ctx, "register_platform_handler", None)
        if not callable(register):
            log.warning("xbot approval: register_platform_handler unavailable; delivery will fail closed")
            return False
        ok = False
        for platform, factory in (
            ("telegram", self._telegram_factory),
            ("matrix", self._matrix_factory),
        ):
            try:
                register(platform, factory)
                ok = True
            except Exception as exc:  # noqa: BLE001 - older core or validation stub
                log.warning("xbot approval: cannot register %s handler: %s", platform, xbot_approval.safe_error(exc))
        return ok

    def _telegram_factory(self, application, adapter=None):
        self._telegram = {
            "application": application,
            "adapter": adapter,
            "bot": getattr(application, "bot", None),
        }
        try:
            from telegram.ext import CallbackQueryHandler
        except Exception:  # pragma: no cover - depends on Hermes Telegram extra
            log.warning("xbot approval: Telegram SDK unavailable; inline buttons disabled")
            return

        async def _on_callback(update, context):
            try:
                await self._handle_telegram_callback(update, context)
            except Exception as exc:  # noqa: BLE001 - one callback must not crash adapter
                log.warning("xbot approval telegram callback failed: %s", xbot_approval.safe_error(exc))

        try:
            application.add_handler(CallbackQueryHandler(_on_callback, pattern=r"^xbot:"))
            log.info("xbot approval: Telegram callback handler wired")
        except Exception as exc:  # noqa: BLE001
            log.warning("xbot approval: Telegram handler wiring failed: %s", xbot_approval.safe_error(exc))

        try:
            from telegram.ext import MessageHandler
            from telegram.ext import filters as _filters
        except Exception:  # pragma: no cover - older/partial Telegram extra
            return

        async def _on_message(update, context):
            try:
                message = getattr(update, "message", None) or getattr(
                    update, "effective_message", None
                )
                if message is None:
                    return
                text = str(getattr(message, "text", "") or "").strip()
                tokens = text.split()
                if not tokens or tokens[0].lower() != "xbot":
                    return
                from_user = getattr(message, "from_user", None)
                chat = getattr(message, "chat", None) or getattr(message, "chat_id", None)
                chat_id = getattr(chat, "id", chat) if chat is not None else ""
                cfg = self.config.approval_cfg()
                configured_chat = str(cfg.get("telegram_chat_id") or "")
                if not configured_chat or str(chat_id or "") != configured_chat:
                    return
                reply = getattr(message, "reply_to_message", None)
                reply_to_message_id = (
                    str(getattr(reply, "message_id", "") or "")
                    if reply is not None
                    else ""
                )
                if not _is_native_command_candidate(text, reply_to_message_id):
                    return
                result = self.handle_inbox_command(
                    platform="telegram",
                    user_id=str(getattr(from_user, "id", "") or ""),
                    chat_id=str(chat_id or ""),
                    text=text,
                    reply_to_message_id=reply_to_message_id,
                    message_id=str(getattr(message, "message_id", "") or ""),
                )
                if result.get("text"):
                    bot = self._telegram.get("bot") or getattr(
                        self._telegram.get("application"), "bot", None
                    )
                    if bot is not None:
                        try:
                            await bot.send_message(
                                chat_id=_int_if_digits(chat_id),
                                text=result["text"],
                            )
                        except Exception as exc:  # noqa: BLE001 - ack best effort
                            log.debug(
                                "xbot approval telegram command ack failed: %s",
                                xbot_approval.safe_error(exc),
                            )
                if (
                    str(result.get("request_id") or "")
                    and result.get("outcome") in _DIGEST_REFRESH_OUTCOMES
                ):
                    await self.refresh_active_digest(
                        "telegram",
                        str(chat_id or ""),
                        request_id=str(result.get("request_id") or ""),
                    )
            except Exception as exc:  # noqa: BLE001
                log.warning(
                    "xbot approval telegram command failed: %s",
                    xbot_approval.safe_error(exc),
                )

        try:
            handler = MessageHandler(_filters.TEXT, _on_message)
            try:
                application.add_handler(handler, group=1)
            except TypeError:
                application.add_handler(handler)
        except Exception as exc:  # noqa: BLE001
            log.debug(
                "xbot approval: Telegram command handler not wired: %s",
                xbot_approval.safe_error(exc),
            )

    def _matrix_factory(self, client, adapter=None):
        room_id_type = str
        try:
            from mautrix.types import EventType
            try:
                from mautrix.types import RoomID
                room_id_type = RoomID
            except Exception:
                room_id_type = str
        except Exception:
            try:
                from nio import EventType
            except Exception:  # pragma: no cover - depends on Hermes Matrix extra
                self._matrix = {"client": client, "adapter": adapter}
                log.warning("xbot approval: Matrix SDK unavailable; reaction approvals disabled")
                return
        self._matrix = {
            "client": client,
            "adapter": adapter,
            "event_type": EventType,
            "room_id_type": room_id_type,
        }

        async def _on_reaction(event):
            try:
                await self._handle_matrix_reaction(event)
            except Exception as exc:  # noqa: BLE001
                log.warning("xbot approval matrix reaction failed: %s", xbot_approval.safe_error(exc))

        try:
            client.add_event_handler(EventType.REACTION, _on_reaction)
            log.info("xbot approval: Matrix reaction handler wired")
        except Exception as exc:  # noqa: BLE001
            log.warning("xbot approval: Matrix handler wiring failed: %s", xbot_approval.safe_error(exc))

        room_message_event = getattr(EventType, "ROOM_MESSAGE", None) or getattr(
            EventType, "MESSAGE", None
        )
        if room_message_event is not None:
            async def _on_room_message(event):
                try:
                    await self._handle_matrix_message(event)
                except Exception as exc:  # noqa: BLE001
                    log.warning(
                        "xbot approval matrix command failed: %s",
                        xbot_approval.safe_error(exc),
                    )

            try:
                client.add_event_handler(room_message_event, _on_room_message)
            except Exception as exc:  # noqa: BLE001
                log.debug(
                    "xbot approval: Matrix command handler not wired: %s",
                    xbot_approval.safe_error(exc),
                )

    @property
    def outbound(self):
        if self._outbound is None:
            self._outbound = xbot_outbound.OutboundLedger(
                store=self.broker.store,
                profile_home=self.profile_home,
                now=lambda: self.broker.now(),
                settings=self.settings,
            )
        return self._outbound

    def _outbound_action_for_request(self, request_id):
        try:
            rows = self.outbound.list_actions(request_id=str(request_id or ""), limit=2)
        except Exception:  # noqa: BLE001
            return None
        return rows[0] if rows else None

    def _outbound_account_id(self, request, now=None):
        meta = request.get("meta") if isinstance(request.get("meta"), dict) else {}
        summary = request.get("summary") if isinstance(request.get("summary"), dict) else {}
        seeded = str(
            meta.get("account_id")
            or summary.get("account_id")
            or ""
        ).strip()
        if seeded:
            return seeded[:64]
        try:
            return xbot_outbound.resolve_account_id(
                self.profile_home, now=now, allow_network=True
            )[:64]
        except Exception:  # noqa: BLE001
            return ""

    def _claim_outbound_for_approved(self, request, now):
        """Create/claim an outbound action for like or operator direct reply."""
        kind = str(request.get("kind") or "")
        tweet_id = str(request.get("tweet_id") or "")
        rid = str(request.get("request_id") or "")
        if kind == "like":
            action_kind = "like"
            cfg = self.config.reactions_cfg()
            args = {
                "tweet_id": tweet_id,
                "undo_window_seconds": int(cfg.get("undo_window_seconds") or 86400),
            }
        elif self._is_operator_direct_reply(request):
            action_kind = "operator_reply"
            meta = request.get("meta") if isinstance(request.get("meta"), dict) else {}
            summary = request.get("summary") if isinstance(request.get("summary"), dict) else {}
            text = str(meta.get("reply_text") or summary.get("reply_text") or "")
            args = {"text": text, "tweet_id": tweet_id}
        else:
            return None
        account_id = self._outbound_account_id(request, now=now)
        scope = {
            "kind": "outbound",
            "account_id": account_id,
            "target_tweet_id": tweet_id,
            "author_id": str(request.get("author_id") or ""),
            "author_username": str(request.get("author_username") or "").strip().lower().lstrip("@"),
            "conversation_id": str(request.get("conversation_id") or tweet_id),
        }
        action, _created = self.outbound.ensure_action_for_request(
            request,
            action_kind=action_kind,
            account_id=account_id,
            scope=scope,
            args=args,
            allow_dispatching=False,
            now=now,
        )
        state = str(action.get("state") or "")
        if state == "approved":
            claimed = self.outbound.claim_dispatch(action["action_id"], self.owner, now=now)
            if claimed is None:
                return None
            action = claimed
        elif state == "dispatching":
            if str(action.get("lease_owner") or "") != self.owner:
                return None
        elif state in ("posted", "failed", "unknown", "gate_rejected"):
            return None
        refreshed = self.broker.get_request(rid) or request
        return action, refreshed

    def _complete_outbound_external(self, action, status, error, now):
        """Record a trusted in-process result when no write was bound yet."""
        if not isinstance(action, dict) or not action.get("action_id"):
            return None
        current = self.outbound.get_action(action["action_id"])
        if current is None:
            return None
        if str(current.get("state") or "") in (
            "posted",
            "failed",
            "unknown",
            "gate_rejected",
        ):
            return current
        return self.outbound.complete_external_result(
            current["action_id"],
            current.get("lease_owner") or self.owner,
            current.get("lease_fencing_token"),
            current.get("version"),
            status,
            error=error,
            now=now,
        )

    def _outbound_status(self, action):
        state = str((action or {}).get("state") or "")
        if state == "posted":
            return "dispatched"
        if state == "unknown":
            return "unknown"
        if state == "gate_rejected":
            return "gate_rejected"
        if state == "failed":
            err = str((action or {}).get("error_class") or "")
            if err == "dispatch_failed":
                return "dispatch_failed"
            detail = str((action or {}).get("resolution_detail") or "")
            if "pre_send_failure=True" in detail:
                return "dispatch_failed"
            rid = str((action or {}).get("request_id") or "")
            if rid:
                try:
                    request = self.broker.get_request(rid)
                except Exception:  # noqa: BLE001 - fall back to action classification
                    request = None
                persisted = str((request or {}).get("status") or "")
                if persisted in (
                    "dispatch_failed",
                    "post_failed",
                    "gate_rejected",
                    "dispatched",
                    "unknown",
                ):
                    return persisted
            return "post_failed"
        return ""

    def _reconcile_sync(self, now=None):
        cfg = self.config.outbound_cfg()
        reconciler = xbot_outbound.OutboundReconciler(
            self.outbound,
            profile_home=self.profile_home,
            settings=self.settings,
            now=lambda: self.broker.now(),
            max_actions=cfg["reconcile_max_actions"],
            max_pages=cfg["reconcile_max_pages"],
            base_backoff=cfg["reconcile_base_backoff_seconds"],
            max_backoff=cfg["reconcile_max_backoff_seconds"],
        )
        return reconciler.run_once(
            now=now, owner=f"reconcile:{self.owner}"
        )

    # ── lifecycle ────────────────────────────────────────────────────────────
    def bind_adapter(self, adapter):
        self._adapter = adapter

    async def start(self, adapter=None) -> None:
        if adapter is not None:
            self._adapter = adapter
        if self._loop_task is not None and not self._loop_task.done():
            return
        self._loop = asyncio.get_running_loop()
        self._wake = asyncio.Event()
        self._wake.set()
        try:
            outbound_now = self.broker.now()
            recovered_actions = await asyncio.to_thread(
                self.outbound.recover_expired, outbound_now
            )
            if recovered_actions:
                log.warning(
                    "xbot outbound recovery: actions=%s states=%s",
                    len(recovered_actions),
                    ",".join(
                        sorted(
                            {
                                f"{item.get('action_id')}:{item.get('state')}"
                                for item in recovered_actions
                            }
                        )
                    )[:200],
                )
            recovered = await asyncio.to_thread(self.broker.recover_startup, self.owner)
            undelivered = recovered.get("undelivered") or []
            if (
                recovered.get("interrupted_delivery")
                or recovered.get("requeued_delivery")
                or recovered.get("interrupted_dispatch")
                or recovered.get("expired")
                or undelivered
            ):
                log.warning(
                    "xbot approval recovery: interrupted_delivery=%s requeued_delivery=%s"
                    " interrupted_dispatch=%s expired=%s undelivered=%s ids=%s",
                    recovered.get("interrupted_delivery"),
                    recovered.get("requeued_delivery"),
                    recovered.get("interrupted_dispatch"),
                    len(recovered.get("expired") or []),
                    len(undelivered),
                    [
                        str(item.get("request_id") or "")
                        for item in undelivered[:10]
                    ],
                )
            if recovered.get("actionable"):
                log.warning(
                    "xbot approval actionable failed deliveries: %s",
                    ",".join(str(x) for x in (recovered.get("actionable") or [])[:10]),
                )
            await self._resolve_terminal_tool_gates()
        except Exception as exc:  # noqa: BLE001
            log.warning("xbot approval startup recovery failed: %s", xbot_approval.safe_error(exc))
        self._loop_task = asyncio.create_task(self._run_loop(), name="xbot-approval-runtime")

    async def stop(self) -> None:
        task = self._loop_task
        self._loop_task = None
        if task is None:
            return
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        except Exception as exc:  # noqa: BLE001 - teardown must not raise
            log.debug("xbot approval runtime ended: %s", xbot_approval.safe_error(exc))

    def wake(self) -> None:
        if self._wake is not None:
            self._wake.set()

    def notify_like_result(self, payload) -> None:
        """Queue an informational notice for an auto-posted like.

        Safe to call from the adapter's synchronous stream/poll paths: the
        runtime loop drains the bounded queue and delivers only to configured
        approval Matrix/Telegram targets. Delivery failures never undo a like.
        """
        if not isinstance(payload, dict):
            return
        item = dict(payload)
        with self._like_notice_lock:
            if len(self._pending_like_notices) >= self._pending_like_notices.maxlen:
                log.warning("xbot like notice queue full; dropping oldest")
            self._pending_like_notices.append(item)
        loop = self._loop
        if loop is not None and loop.is_running():
            try:
                loop.call_soon_threadsafe(self.wake)
                return
            except RuntimeError:
                pass
        self.wake()

    async def _flush_like_notices(self) -> None:
        while True:
            with self._like_notice_lock:
                if not self._pending_like_notices:
                    return
                payload = self._pending_like_notices.popleft()
            await self._deliver_like_notice(payload)

    async def _deliver_like_notice(self, payload) -> None:
        try:
            cfg = self.config.approval_cfg()
            targets = self._configured_targets(cfg)
            if not targets:
                log.debug(
                    "xbot like notice skipped: no approval delivery target configured"
                )
                return
            tweet_id = xbot_approval._safe_id(
                (payload or {}).get("tweet_id") or "", 64
            )
            for platform, chat_id in targets:
                text = xbot_approval.render_like_notice(
                    payload, platform=platform
                )
                if not text:
                    continue
                if platform == "matrix":
                    result = await self._send_matrix(
                        "like-notice", chat_id, text
                    )
                elif platform == "telegram":
                    result = await self._send_telegram_notice(chat_id, text)
                else:
                    continue
                if result.get("status") != "sent":
                    log.warning(
                        "xbot like notice failed: platform=%s tweet=%s error=%s",
                        platform,
                        tweet_id,
                        result.get("error") or "send failed",
                    )
                else:
                    log.info(
                        "xbot like notice sent: platform=%s tweet=%s message_id=%s",
                        platform,
                        tweet_id,
                        result.get("message_id") or "",
                    )
        except Exception as exc:  # noqa: BLE001 - informational notice is best effort
            log.warning(
                "xbot like notice failed: %s",
                xbot_approval.safe_error(exc),
            )

    async def _flush_reply_notices(self) -> None:
        if xbot_settings.reply_outcome_notice_mode(self.settings) != "on":
            return
        try:
            cfg = self.config.approval_cfg()
            platform, chat_id = xbot_reply_notice.target(cfg)
            timeout = min(60.0, cfg["delivery_timeout_seconds"])
            store = self.broker.store
            for index in range(5):
                row = await asyncio.to_thread(
                    store.claim_reply_notice, platform, int(timeout) + 10, sweep=index == 0,
                )
                if row is None:
                    return
                reason = await self._deliver_reply_notice(platform, chat_id, row, timeout)
                await asyncio.to_thread(store.finish_reply_notice, row["id"], reason=reason)
            self.wake()
        except Exception:
            log.warning("xbot reply outcome notice drain failed: reason=store_unavailable")

    async def _deliver_reply_notice(self, platform, chat_id, row, timeout) -> str:
        if not platform:
            return "no_target"
        try:
            text = xbot_reply_notice.render(row)
            if not text:
                return "invalid_payload"
            async with asyncio.timeout(timeout):
                if platform == "matrix":
                    result = await self._send_matrix("reply-outcome-notice", chat_id, text)
                else:
                    result = await self._send_telegram_notice(chat_id, text, single_attempt=True)
            if result.get("status") == "sent" and result.get("message_id"):
                return ""
            return "delivery_failed"
        except TimeoutError:
            return "delivery_timeout"
        except Exception:
            return "delivery_failed"

    async def _run_loop(self) -> None:
        poll = self.config.approval_cfg()["poll_seconds"]
        while True:
            try:
                await self._flush_like_notices()
                await self.process_once()
                poll = self.config.approval_cfg()["poll_seconds"]
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - keep the loop alive
                log.warning("xbot approval loop iteration failed: %s", xbot_approval.safe_error(exc))
            await self._flush_reply_notices()
            wake = self._wake
            if wake is None:
                await asyncio.sleep(poll)
                continue
            try:
                await asyncio.wait_for(wake.wait(), timeout=poll)
            except asyncio.TimeoutError:
                pass
            wake.clear()

    # ── processing ───────────────────────────────────────────────────────────
    @xbot_rate_limit.scoped_profile_attr("profile_home")
    async def process_once(self, now=None) -> dict:
        now = int(self.broker.now() if now is None else now)
        cfg = self.config.approval_cfg()
        summary = {"delivered": 0, "expired": [], "dispatched": [], "recovered_outbound": []}
        try:
            recovered_outbound = await asyncio.to_thread(
                self.outbound.recover_expired, now
            )
            summary["recovered_outbound"] = recovered_outbound or []
            if recovered_outbound:
                log.warning(
                    "xbot outbound lease recovery: actions=%s states=%s",
                    len(recovered_outbound),
                    ",".join(
                        sorted(
                            {
                                f"{item.get('action_id')}:{item.get('state')}"
                                for item in recovered_outbound
                            }
                        )
                    )[:200],
                )
        except Exception as exc:  # noqa: BLE001
            log.warning(
                "xbot outbound lease recovery failed: %s",
                xbot_approval.safe_error(exc),
            )
        try:
            summary["expired"] = await asyncio.to_thread(self.broker.expire_due, now)
            for rid in list(summary["expired"] or []):
                try:
                    request = await asyncio.to_thread(self.broker.get_request, rid)
                    if request and request.get("kind") == "tool":
                        await asyncio.to_thread(
                            self._tool_controller.resolve_tool_gate,
                            rid,
                            "deny",
                            "tool approval request expired",
                        )
                except Exception as exc:  # noqa: BLE001
                    log.debug(
                        "xbot tool approval expiry resolution failed: %s",
                        xbot_approval.safe_error(exc),
                    )
        except Exception as exc:  # noqa: BLE001
            log.warning("xbot approval expiry sweep failed: %s", xbot_approval.safe_error(exc))
        await self._resolve_terminal_tool_gates()
        await self._sweep_terminal_matrix_prompts()
        if cfg["mode"] == "on":
            await self._deliver_due(cfg, now, summary)
        if cfg["mode"] != "on":
            await self._sweep_disabled_tool_gates(summary)
            try:
                summary["reconciled"] = await asyncio.to_thread(
                    self._reconcile_sync, now
                )
            except Exception as exc:  # noqa: BLE001
                log.warning(
                    "xbot outbound reconciliation failed: %s",
                    xbot_approval.safe_error(exc),
                )
            return summary
        approved = await asyncio.to_thread(self.broker.list_approved, 5)
        for request in approved:
            rid = request["request_id"]
            if request.get("kind") == "tool":
                try:
                    resolved = await asyncio.to_thread(
                        self._tool_controller.resolve_tool_gate,
                        rid,
                        "approve",
                        "",
                    )
                    summary["dispatched"].append(
                        {
                            "request_id": rid,
                            "status": str(resolved.get("status") or "tool_gate"),
                        }
                    )
                except Exception as exc:  # noqa: BLE001
                    log.warning(
                        "xbot tool approval gate resolution %s failed: %s",
                        rid,
                        xbot_approval.safe_error(exc),
                    )
                continue
            claimed = None
            outbound_action = None
            if request.get("kind") == "like" or self._is_operator_direct_reply(request):
                try:
                    bound_pair = await asyncio.to_thread(
                        self._claim_outbound_for_approved, request, now
                    )
                except Exception as exc:  # noqa: BLE001
                    log.warning(
                        "xbot outbound claim %s failed: %s",
                        rid,
                        xbot_approval.safe_error(exc),
                    )
                    bound_pair = None
                if bound_pair is None:
                    existing = await asyncio.to_thread(
                        self._outbound_action_for_request, rid
                    )
                    if existing is not None:
                        continue
                    # Account resolution unavailable and no outbound row could be
                    # created; fall back to broker claim so the executor can
                    # resolve the account and create/claim its action itself.
                    claimed = await asyncio.to_thread(
                        self.broker.claim_dispatch, rid, self.owner, now
                    )
                    if claimed is None:
                        continue
                    outbound_action = None
                else:
                    outbound_action, claimed = bound_pair
            else:
                claimed = await asyncio.to_thread(
                    self.broker.claim_dispatch, rid, self.owner, now
                )
                if claimed is None:
                    continue
            claim_owner = claimed.get("dispatch_owner")
            claim_fence = claimed.get("dispatch_fencing_token")
            claim_version = claimed.get("version")
            try:
                if claimed.get("kind") == "like":
                    final = await asyncio.to_thread(
                        self._dispatch_like_sync, claimed, now
                    )
                    status = str(final.get("status") or "dispatch_failed")
                    error = str(final.get("error") or "")
                    if status not in ("dispatched", "gate_rejected", "post_failed", "dispatch_failed", "unknown"):
                        status, error = "dispatch_failed", f"invalid like dispatch status: {status}"
                    if outbound_action is not None:
                        final_action = await asyncio.to_thread(
                            self._complete_outbound_external,
                            outbound_action,
                            status,
                            error,
                            now,
                        )
                        mapped = self._outbound_status(final_action) or status
                    else:
                        await asyncio.to_thread(
                            self.broker.complete_dispatch,
                            rid,
                            status,
                            error,
                            now,
                            owner=claim_owner,
                            fencing_token=claim_fence,
                            version=claim_version,
                        )
                        mapped = status
                    summary["dispatched"].append({"request_id": rid, "status": mapped})
                elif self._is_operator_direct_reply(claimed):
                    final = await asyncio.to_thread(
                        self._dispatch_operator_reply_sync, claimed, now
                    )
                    status = str(final.get("status") or "dispatch_failed")
                    error = str(final.get("error") or "")
                    if status not in ("dispatched", "gate_rejected", "post_failed", "dispatch_failed", "unknown"):
                        status, error = "dispatch_failed", f"invalid operator reply dispatch status: {status}"
                    if outbound_action is not None:
                        final_action = await asyncio.to_thread(
                            self._complete_outbound_external,
                            outbound_action,
                            status,
                            error,
                            now,
                        )
                        mapped = self._outbound_status(final_action) or status
                    else:
                        await asyncio.to_thread(
                            self.broker.complete_dispatch,
                            rid,
                            status,
                            error,
                            now,
                            owner=claim_owner,
                            fencing_token=claim_fence,
                            version=claim_version,
                        )
                        mapped = status
                    summary["dispatched"].append({"request_id": rid, "status": mapped})
                else:
                    if self._adapter is None:
                        await asyncio.to_thread(
                            self.broker.complete_dispatch,
                            rid,
                            "dispatch_failed",
                            "no X adapter bound",
                            now,
                            owner=claim_owner,
                            fencing_token=claim_fence,
                            version=claim_version,
                        )
                        summary["dispatched"].append({"request_id": rid, "status": "dispatch_failed"})
                        continue
                    result = await self._adapter.dispatch_approved_reply(claimed)
                    if result is not None:
                        status, error = result
                        if status == "dispatch_deferred":
                            defer_now = int(self.broker.now())
                            outcome = await asyncio.to_thread(
                                self.broker.defer_dispatch,
                                rid,
                                claim_owner,
                                claim_fence,
                                claim_version,
                                error=error,
                                now=defer_now,
                            )
                            if outcome == "exhausted":
                                mapped_status = "dispatch_failed"
                                try:
                                    await asyncio.to_thread(
                                        self.outbound.recover_expired, defer_now
                                    )
                                except Exception as exc:  # noqa: BLE001
                                    log.debug(
                                        "xbot deferred exhaustion outbound cleanup failed: %s",
                                        xbot_approval.safe_error(exc),
                                    )
                            elif outcome == "deferred":
                                mapped_status = "dispatch_deferred"
                            else:
                                current = await asyncio.to_thread(
                                    self.broker.get_request, rid
                                )
                                mapped_status = str(
                                    (current or {}).get("status")
                                    or "dispatch_deferred"
                                )
                            log.warning(
                                "xbot approval dispatch deferred %s: outcome=%s error=%s",
                                rid,
                                outcome or "unreleased",
                                xbot_approval.safe_error(error),
                            )
                            summary["dispatched"].append(
                                {"request_id": rid, "status": mapped_status}
                            )
                        else:
                            existing_action = await asyncio.to_thread(
                                self._outbound_action_for_request, rid
                            )
                            if existing_action is not None:
                                final_action = await asyncio.to_thread(
                                    self._complete_outbound_external,
                                    existing_action,
                                    status,
                                    error,
                                    now,
                                )
                                status = self._outbound_status(final_action) or status
                            else:
                                await asyncio.to_thread(
                                    self.broker.complete_dispatch,
                                    rid,
                                    status,
                                    error,
                                    now,
                                    owner=claim_owner,
                                    fencing_token=claim_fence,
                                    version=claim_version,
                                )
                            summary["dispatched"].append({"request_id": rid, "status": status})
                    else:
                        current = await asyncio.to_thread(
                            self.broker.get_request, rid
                        )
                        req_status = str((current or {}).get("status") or "")
                        if (
                            req_status == "approved"
                            and int((current or {}).get("presend_attempts") or 0) > 0
                        ):
                            mapped_status = "dispatch_deferred"
                        elif req_status:
                            mapped_status = req_status
                        else:
                            mapped_status = "dispatching"
                        summary["dispatched"].append(
                            {"request_id": rid, "status": mapped_status}
                        )
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                log.warning(
                    "xbot approval dispatch %s failed: %s", rid, xbot_approval.safe_error(exc)
                )
                if outbound_action is not None:
                    try:
                        failed_action = await asyncio.to_thread(
                            self._complete_outbound_external,
                            outbound_action,
                            "dispatch_failed",
                            xbot_approval.safe_error(exc),
                            now,
                        )
                        mapped = self._outbound_status(failed_action) or "unknown"
                        summary["dispatched"].append(
                            {"request_id": rid, "status": mapped}
                        )
                    except Exception:  # noqa: BLE001
                        pass
                else:
                    existing_action = await asyncio.to_thread(
                        self._outbound_action_for_request, rid
                    )
                    if existing_action is not None:
                        try:
                            failed_action = await asyncio.to_thread(
                                self._complete_outbound_external,
                                existing_action,
                                "dispatch_failed",
                                xbot_approval.safe_error(exc),
                                now,
                            )
                            mapped = self._outbound_status(failed_action) or "unknown"
                            summary["dispatched"].append(
                                {"request_id": rid, "status": mapped}
                            )
                        except Exception:  # noqa: BLE001
                            pass
                    else:
                        await asyncio.to_thread(
                            self.broker.complete_dispatch,
                            rid,
                            "dispatch_failed",
                            xbot_approval.safe_error(exc),
                            now,
                            owner=claim_owner,
                            fencing_token=claim_fence,
                            version=claim_version,
                        )
                        summary["dispatched"].append(
                            {"request_id": rid, "status": "dispatch_failed"}
                        )
        try:
            summary["reconciled"] = await asyncio.to_thread(self._reconcile_sync, now)
        except Exception as exc:  # noqa: BLE001
            log.warning(
                "xbot outbound reconciliation failed: %s",
                xbot_approval.safe_error(exc),
            )
        return summary

    def _configured_targets(self, cfg):
        return xbot_settings.approval_delivery_targets(cfg)

    async def _acquire_notify_lease(self, platform, chat_id, now):
        name = f"notify:{platform}:{chat_id}"
        ttl = max(5, int(float(self.config.approval_cfg()["delivery_timeout_seconds"])) + 5)
        try:
            return await asyncio.to_thread(
                self.broker.store.acquire_lease,
                name,
                self.owner,
                ttl,
                now,
            )
        except Exception as exc:  # noqa: BLE001 - fail closed (skip this cycle)
            log.debug(
                "xbot notify lease acquire failed: %s", xbot_approval.safe_error(exc)
            )
            return None

    async def _release_notify_lease(self, platform, chat_id, lease, now):
        if lease is None:
            return
        name = f"notify:{platform}:{chat_id}"
        try:
            await asyncio.to_thread(
                self.broker.store.release_lease,
                name,
                self.owner,
                lease.fencing_token,
                now,
            )
        except Exception as exc:  # noqa: BLE001
            log.debug(
                "xbot notify lease release failed: %s", xbot_approval.safe_error(exc)
            )

    @staticmethod
    def _card_sent(request):
        for delivery in request.get("deliveries") or []:
            if isinstance(delivery, dict) and delivery.get("status") == "sent":
                return True
        return False

    @staticmethod
    def _request_sort_key(request):
        priority = str(request.get("priority") or "")
        rank = {"urgent": 0, "high": 1, "medium": 2, "low": 3}.get(priority, 4)
        return (
            rank,
            int(request.get("expires_at") or 0),
            int(request.get("id") or 0),
            str(request.get("request_id") or ""),
        )

    @staticmethod
    def _delivery_sort_key(request):
        priority = str(request.get("priority") or "")
        rank = {"urgent": 0, "high": 1, "medium": 2, "low": 3}.get(priority, 4)
        return (
            rank,
            -int(request.get("id") or 0),
            int(request.get("expires_at") or 0),
            str(request.get("request_id") or ""),
        )

    def _explicit_card(self, request, cfg):
        kind = str(request.get("kind") or "").lower()
        priority = str(request.get("priority") or "").lower()
        if kind == "tool":
            return True
        if kind and kind in (cfg.get("card_kinds") or []):
            return True
        if priority and priority in (cfg.get("card_priorities") or []):
            return True
        return False

    async def _deliver_due(self, cfg, now, summary):
        targets = self._configured_targets(cfg)
        try:
            await asyncio.to_thread(self.broker.requeue_due_deliveries, now)
        except Exception as exc:  # noqa: BLE001
            log.debug(
                "xbot approval retry requeue failed: %s", xbot_approval.safe_error(exc)
            )
        try:
            due = await asyncio.to_thread(self.broker.list_due_deliveries, now, 200)
        except Exception as exc:  # noqa: BLE001
            log.warning("xbot approval due delivery lookup failed: %s", xbot_approval.safe_error(exc))
            return
        if not targets:
            for request in due:
                rid = request["request_id"]
                claimed = await asyncio.to_thread(
                    self.broker.claim_delivery, rid, self.owner, now
                )
                if claimed is None:
                    continue
                results = await self.deliver_request(claimed, cfg, now, targets=[])
                attach = await asyncio.to_thread(
                    self.broker.attach_deliveries, rid, results, now
                )
                if attach.get("updated"):
                    summary["delivered"] += 1
                if (
                    claimed.get("kind") == "tool"
                    and str(attach.get("status") or "") == "delivery_failed"
                ):
                    if await self._tool_delivery_failure_terminal(rid, cfg):
                        await self._deny_tool_gate(
                            rid, "tool approval prompt delivery failed"
                        )
            return
        pending = []
        for status in ("pending", "pending_delivery"):
            try:
                pending.extend(
                    await asyncio.to_thread(
                        self.broker.list_requests, status, 200
                    )
                )
            except Exception:  # noqa: BLE001
                pass
        seen = set()
        all_pending = []
        for request in pending:
            rid = request.get("request_id")
            if not rid or rid in seen:
                continue
            if request.get("status") == "pending_delivery" and int(
                request.get("next_delivery_at") or 0
            ) > now:
                continue
            seen.add(rid)
            all_pending.append(request)
        mode = cfg["notify_mode"]
        card_requests = []
        digest_requests = []
        if mode == "cards":
            card_requests = list(due)
        elif mode == "digest":
            digest_requests = [
                r for r in all_pending if not self._card_sent(r)
            ]
        else:  # hybrid
            explicit = []
            non_explicit = []
            for request in all_pending:
                if self._card_sent(request):
                    continue
                if self._explicit_card(request, cfg):
                    explicit.append(request)
                else:
                    non_explicit.append(request)
            active_digest = False
            for platform, chat_id in targets:
                try:
                    active = await asyncio.to_thread(
                        self.broker.inbox_active_message, platform, chat_id
                    )
                except Exception:
                    active = None
                if active:
                    active_digest = True
                    break
            use_digest = len(non_explicit) >= 2 or (active_digest and non_explicit)
            for request in explicit:
                if request.get("status") == "pending_delivery":
                    card_requests.append(request)
            if use_digest:
                digest_requests = non_explicit
            elif len(non_explicit) == 1:
                request = non_explicit[0]
                if request.get("status") == "pending_delivery":
                    card_requests.append(request)
            card_requests.sort(key=self._delivery_sort_key)

        # Card delivery with a shared per-window rate budget.
        card_due_ids = {r["request_id"] for r in due}
        card_requests = [
            r
            for r in card_requests
            if r.get("status") in ("pending_delivery", "delivering")
            and r.get("request_id") in card_due_ids
        ]
        card_requests.sort(key=self._delivery_sort_key)
        for request in card_requests:
            rid = request["request_id"]
            if request.get("status") != "pending_delivery":
                continue
            try:
                since = now - int(cfg["rate_window_seconds"])
                sent_count = await asyncio.to_thread(
                    self.broker.count_sent_card_deliveries, since, now
                )
            except Exception:
                sent_count = 0
            remaining = int(cfg["card_rate_max"]) - sent_count
            if remaining <= 0:
                next_at = now + int(cfg["rate_window_seconds"])
                await asyncio.to_thread(
                    self.broker.set_delivery_deferred,
                    rid,
                    next_at,
                    "deferred: notification card rate limit",
                    now,
                )
                continue
            selected_targets = targets[:remaining]
            leases = []
            available = []
            for platform, chat_id in selected_targets:
                lease = await self._acquire_notify_lease(platform, chat_id, now)
                if lease is not None:
                    leases.append((platform, chat_id, lease))
                    available.append((platform, chat_id))
            try:
                if not available:
                    continue
                claimed = await asyncio.to_thread(
                    self.broker.claim_delivery, rid, self.owner, now
                )
                if claimed is None:
                    continue
                results = await self.deliver_request(
                    claimed, cfg, now, targets=available
                )
                attach = await asyncio.to_thread(
                    self.broker.attach_deliveries, rid, results, now
                )
                if attach.get("updated"):
                    summary["delivered"] += 1
                    log.info(
                        "xbot approval delivery %s: status=%s sent=%s",
                        rid,
                        attach.get("status"),
                        attach.get("sent"),
                    )
                if (
                    claimed.get("kind") == "tool"
                    and str(attach.get("status") or "") == "delivery_failed"
                ):
                    if await self._tool_delivery_failure_terminal(rid, cfg):
                        await self._deny_tool_gate(
                            rid, "tool approval prompt delivery failed"
                        )
                if (self._matrix or {}).get("client") is not None:
                    for result in results:
                        if (
                            result.get("platform") == "matrix"
                            and result.get("status") == "sent"
                            and result.get("message_id")
                        ):
                            self._schedule_matrix_reaction_seed(
                                result.get("chat_id"),
                                result.get("message_id"),
                                rid,
                            )
            finally:
                for platform, chat_id, lease in leases:
                    await self._release_notify_lease(
                        platform, chat_id, lease, now
                    )

        if mode == "cards" or not digest_requests:
            return
        deferred_failures = []
        for platform, chat_id in targets:
            await self._deliver_digest_target(
                platform,
                chat_id,
                digest_requests,
                cfg,
                now,
                summary,
                deferred_failures,
            )
        for records, error in deferred_failures:
            rids = [r["request_id"] for r in records]
            try:
                failed = await asyncio.to_thread(
                    self.broker.mark_delivery_failed, rids, error, now
                )
            except Exception as exc:  # noqa: BLE001
                log.warning(
                    "xbot digest failure marking failed: %s",
                    xbot_approval.safe_error(exc),
                )
                failed = []
            for rid in failed or []:
                request = next(
                    (r for r in records if r.get("request_id") == rid), None
                )
                if request and request.get("kind") == "tool":
                    if await self._tool_delivery_failure_terminal(rid, cfg):
                        await self._deny_tool_gate(
                            rid, "tool approval prompt delivery failed"
                        )

    async def _tool_delivery_failure_terminal(self, request_id, cfg) -> bool:
        try:
            request = await asyncio.to_thread(
                self.broker.get_request, request_id
            )
        except Exception:  # noqa: BLE001 - fail closed if state cannot be read
            return True
        if not isinstance(request, dict):
            return True
        status = str(request.get("status") or "")
        if status == "delivery_failed":
            if request.get("terminal_at") is not None:
                return True
            max_attempts = int(cfg["delivery_max_attempts"])
            if int(request.get("delivery_attempts") or 0) >= max_attempts:
                return True
            if int(request.get("next_delivery_at") or 0) <= 0:
                return True
            return False
        return status in (
            "expired",
            "denied",
            "gate_rejected",
            "dispatch_failed",
            "post_failed",
            "dispatched",
        )

    async def _deny_tool_gate(self, request_id, reason):
        try:
            await asyncio.to_thread(
                self._tool_controller.resolve_tool_gate,
                request_id,
                "deny",
                reason,
            )
        except Exception as exc:  # noqa: BLE001
            log.warning(
                "xbot tool approval delivery failure resolution failed: %s",
                xbot_approval.safe_error(exc),
            )

    def _telegram_digest_keyboard(self, included):
        try:
            from telegram import InlineKeyboardButton, InlineKeyboardMarkup
        except Exception:  # pragma: no cover - depends on Hermes Telegram extra
            return None
        rows = []
        for request in included:
            rid = str(request.get("request_id") or "")
            rows.append(
                [
                    InlineKeyboardButton("Approve", callback_data=f"xbot:a:{rid}"),
                    InlineKeyboardButton("Deny", callback_data=f"xbot:d:{rid}"),
                ]
            )
        return InlineKeyboardMarkup(rows)

    async def _send_telegram_digest(self, chat_id, text, included):
        surface = self._telegram
        if not surface:
            return {
                "platform": "telegram",
                "chat_id": str(chat_id),
                "message_id": "",
                "status": "failed",
                "error": "telegram adapter not connected",
            }
        bot = surface.get("bot") or getattr(surface.get("application"), "bot", None)
        adapter = surface.get("adapter")
        target = _int_if_digits(chat_id)
        keyboard = self._telegram_digest_keyboard(included)
        first_error = ""
        if bot is not None:
            try:
                message = await bot.send_message(
                    chat_id=target, text=text, reply_markup=keyboard
                )
                return {
                    "platform": "telegram",
                    "chat_id": str(chat_id),
                    "message_id": str(getattr(message, "message_id", "") or ""),
                    "status": "sent",
                    "error": "",
                }
            except Exception as exc:  # noqa: BLE001
                first_error = xbot_approval.safe_error(exc)
        try:
            send = getattr(adapter, "send", None)
            if callable(send):
                result = await send(str(chat_id), text)
                if getattr(result, "success", False):
                    return {
                        "platform": "telegram",
                        "chat_id": str(chat_id),
                        "message_id": str(getattr(result, "message_id", "") or ""),
                        "status": "sent",
                        "error": "",
                    }
                first_error = first_error or xbot_approval.safe_error(
                    getattr(result, "error", "")
                )
            if bot is not None:
                message = await bot.send_message(chat_id=target, text=text)
                return {
                    "platform": "telegram",
                    "chat_id": str(chat_id),
                    "message_id": str(getattr(message, "message_id", "") or ""),
                    "status": "sent",
                    "error": "",
                }
        except Exception as exc:  # noqa: BLE001
            return {
                "platform": "telegram",
                "chat_id": str(chat_id),
                "message_id": "",
                "status": "failed",
                "error": xbot_approval.safe_error(f"{first_error}; {exc}"),
            }
        return {
            "platform": "telegram",
            "chat_id": str(chat_id),
            "message_id": "",
            "status": "failed",
            "error": first_error or "telegram digest send failed",
        }

    async def _edit_telegram_digest(self, chat_id, message_id, text, included):
        surface = self._telegram
        if not surface:
            raise RuntimeError("telegram adapter not connected")
        bot = surface.get("bot") or getattr(surface.get("application"), "bot", None)
        if bot is None:
            raise RuntimeError("telegram bot unavailable")
        keyboard = self._telegram_digest_keyboard(included)
        await bot.edit_message_text(
            chat_id=_int_if_digits(chat_id),
            message_id=_int_if_digits(message_id),
            text=text,
            reply_markup=keyboard,
        )
        return True

    def _matrix_event_type_and_room(self, room_id):
        surface = self._matrix or {}
        event_type_obj = surface.get("event_type")
        room_id_type = surface.get("room_id_type", str)
        event_type = (
            getattr(event_type_obj, "ROOM_MESSAGE", None)
            or getattr(event_type_obj, "MESSAGE", None)
            or "m.room.message"
        )
        room = (
            room_id_type(str(room_id))
            if callable(room_id_type)
            else str(room_id)
        )
        return event_type, room

    async def _edit_matrix_digest(self, chat_id, message_id, text):
        surface = self._matrix or {}
        client = surface.get("client")
        adapter = surface.get("adapter")
        replace_error = None
        if client is not None and callable(getattr(client, "send_message_event", None)):
            event_type, room = self._matrix_event_type_and_room(chat_id)
            new_content = build_matrix_text_content(text)
            content = dict(new_content)
            content["m.new_content"] = dict(new_content)
            content["m.relates_to"] = {
                "rel_type": "m.replace",
                "event_id": str(message_id),
            }
            try:
                await client.send_message_event(room, event_type, content)
                return True
            except Exception as exc:  # noqa: BLE001 - try adapter edit next
                replace_error = exc
        # Never route digest edits through a Hermes-like adapter edit helper:
        # it can derive mentions/strip Markdown from fenced untrusted content.
        if not _matrix_adapter_is_hermes_like(adapter):
            for method_name in ("edit_message", "edit_message_text", "edit"):
                method = getattr(adapter, method_name, None)
                if not callable(method):
                    continue
                for call_kwargs in (
                    {
                        "chat_id": str(chat_id),
                        "message_id": str(message_id),
                        "content": text,
                    },
                    {
                        "chat_id": str(chat_id),
                        "message_id": str(message_id),
                        "text": text,
                    },
                    {
                        "room_id": str(chat_id),
                        "message_id": str(message_id),
                        "text": text,
                    },
                ):
                    try:
                        await method(**call_kwargs)
                        return True
                    except TypeError as exc:
                        replace_error = exc
                        continue
                    except Exception as exc:  # noqa: BLE001 - next edit method
                        replace_error = exc
                        break
        if replace_error is not None:
            raise replace_error
        raise RuntimeError("matrix edit unavailable")

    def _digest_refresh_lock(self, platform, chat_id):
        locks = getattr(self, "_digest_refresh_locks", None)
        if locks is None:
            locks = {}
            self._digest_refresh_locks = locks
        key = (str(platform), str(chat_id))
        lock = locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            locks[key] = lock
        return lock

    async def refresh_active_digest(
        self, platform, chat_id, *, now=None, request_id=None
    ):
        """Refresh or supersede the active digest so decided items leave the list."""
        platform_s = str(platform or "").strip().lower()
        chat_s = str(chat_id or "")
        if platform_s not in ("matrix", "telegram") or not chat_s:
            return False
        async with self._digest_refresh_lock(platform_s, chat_s):
            return await self._refresh_active_digest_locked(
                platform_s,
                chat_s,
                now=now,
                request_id=request_id,
            )

    async def _refresh_active_digest_locked(
        self, platform_s, chat_s, *, now=None, request_id=None
    ):
        now_i = int(self.broker.now() if now is None else now)
        try:
            active = await asyncio.to_thread(
                self.broker.inbox_active_message, platform_s, chat_s
            )
        except Exception:  # noqa: BLE001 - refresh is best effort
            return False
        if not active:
            return False
        message_id = str(active.get("message_id") or "")
        if not message_id:
            return False
        try:
            bound_ids = await asyncio.to_thread(
                self.broker.inbox_delivery_request_ids, active.get("id")
            )
        except Exception:  # noqa: BLE001
            bound_ids = []
        bound_set = {str(rid) for rid in bound_ids}
        if request_id and str(request_id) not in bound_set:
            return False
        pending = []
        for rid in bound_ids:
            try:
                item = await asyncio.to_thread(
                    self.broker.inbox_get, rid, now_i
                )
            except Exception:  # noqa: BLE001
                item = None
            if isinstance(item, dict) and item.get("status") in (
                "pending",
                "pending_delivery",
                "delivering",
            ):
                pending.append(item)
        pending.sort(key=self._request_sort_key)
        cfg = self.config.approval_cfg()
        text, included = xbot_approval.render_digest(
            pending,
            now_i,
            platform=platform_s,
            max_items=int(cfg["digest_max_items"]),
            max_chars=int(cfg["digest_max_chars"]),
        )
        included_ids = [r["request_id"] for r in included]
        all_pending_ids = [r["request_id"] for r in pending]
        try:
            if platform_s == "telegram":
                await self._edit_telegram_digest(
                    chat_s, message_id, text, included
                )
            else:
                await self._edit_matrix_digest(chat_s, message_id, text)
            await asyncio.to_thread(
                self.broker.inbox_update_digest,
                active.get("id"),
                platform_s,
                chat_s,
                message_id,
                included_ids,
                now_i,
                all_pending_ids,
            )
            return True
        except Exception as exc:  # noqa: BLE001 - fall back below
            log.debug(
                "xbot digest refresh edit failed: %s",
                xbot_approval.safe_error(exc),
            )
        if pending:
            inbox_id = await asyncio.to_thread(
                self.broker.inbox_create_message,
                platform_s,
                chat_s,
                now_i,
                included[-1]["request_id"] if included else "",
            )
            try:
                if platform_s == "telegram":
                    send_result = await self._send_telegram_digest(
                        chat_s, text, included
                    )
                else:
                    send_result = await self._send_matrix("digest", chat_s, text)
            except Exception as exc:  # noqa: BLE001
                send_result = {
                    "status": "failed",
                    "error": xbot_approval.safe_error(exc),
                }
            if send_result.get("status") == "sent":
                await asyncio.to_thread(
                    self.broker.inbox_activate_message,
                    inbox_id,
                    platform_s,
                    chat_s,
                    send_result.get("message_id"),
                    included_ids,
                    now_i,
                    True,
                    all_pending_ids,
                )
                if platform_s == "matrix":
                    await self._mark_matrix_notified(
                        chat_s, included, now_i
                    )
                return True
            await asyncio.to_thread(
                self.broker.inbox_mark_message,
                inbox_id,
                "failed",
                error=send_result.get("error") or "digest refresh send failed",
                now=now_i,
            )
            return False
        try:
            await asyncio.to_thread(
                self.broker.inbox_mark_message,
                active.get("id"),
                "superseded",
                now=now_i,
            )
        except Exception:  # noqa: BLE001
            pass
        return False

    def _matrix_new_request_text(self, request, now=None):
        return xbot_approval.render_compact_notification(request, now=now)

    async def _notify_matrix_new_request(self, chat_id, request, now):
        rid = str(request.get("request_id") or "")
        if not rid:
            return False
        try:
            already = await asyncio.to_thread(
                self.broker.inbox_notification_sent,
                "matrix",
                str(chat_id),
                rid,
            )
        except Exception:  # noqa: BLE001 - avoid duplicate notifications
            return False
        if already:
            return False
        text = self._matrix_new_request_text(request, now=now)
        result = await self._send_matrix(rid, chat_id, text)
        if result.get("status") != "sent":
            log.debug(
                "xbot matrix new-request notification failed: request=%s error=%s",
                rid,
                result.get("error") or "send failed",
            )
            return False
        message_id = str(result.get("message_id") or "")
        if message_id:
            try:
                await asyncio.to_thread(
                    self.broker.record_delivery_binding,
                    rid,
                    "matrix",
                    str(chat_id),
                    message_id,
                    now,
                )
            except Exception as exc:  # noqa: BLE001 - digest binding remains canonical
                log.debug(
                    "xbot matrix notification binding record failed: %s",
                    xbot_approval.safe_error(exc),
                )
        else:
            log.debug(
                "xbot matrix notification sent without message_id: request=%s",
                rid,
            )
        try:
            await asyncio.to_thread(
                self.broker.inbox_mark_notified,
                "matrix",
                str(chat_id),
                rid,
                now,
            )
        except Exception as exc:  # noqa: BLE001
            log.debug(
                "xbot matrix new-request notification mark failed: %s",
                xbot_approval.safe_error(exc),
            )
        return True

    async def _mark_matrix_notified(self, chat_id, requests, now):
        for request in requests or []:
            rid = str(request.get("request_id") or "")
            if not rid:
                continue
            try:
                await asyncio.to_thread(
                    self.broker.inbox_mark_notified,
                    "matrix",
                    str(chat_id),
                    rid,
                    now,
                )
            except Exception as exc:  # noqa: BLE001
                log.debug(
                    "xbot matrix notification mark failed: %s",
                    xbot_approval.safe_error(exc),
                )

    async def _retry_pending_matrix_notifications(self, chat_id, active, now):
        if not active:
            return
        try:
            bound_ids = await asyncio.to_thread(
                self.broker.inbox_delivery_request_ids, active.get("id")
            )
        except Exception:  # noqa: BLE001
            return
        for rid in bound_ids:
            try:
                item = await asyncio.to_thread(self.broker.inbox_get, rid, now)
            except Exception:  # noqa: BLE001
                continue
            if not isinstance(item, dict) or item.get("status") != "pending":
                continue
            try:
                notified = await asyncio.to_thread(
                    self.broker.inbox_notification_sent,
                    "matrix",
                    str(chat_id),
                    rid,
                )
            except Exception:  # noqa: BLE001
                continue
            if notified:
                continue
            try:
                await self._notify_matrix_new_request(chat_id, item, now)
            except Exception as exc:  # noqa: BLE001
                log.debug(
                    "xbot matrix notification retry error: %s",
                    xbot_approval.safe_error(exc),
                )

    async def _deliver_digest_target(
        self,
        platform,
        chat_id,
        digest_requests,
        cfg,
        now,
        summary,
        deferred_failures,
    ):
        lease = await self._acquire_notify_lease(platform, chat_id, now)
        if lease is None:
            return
        try:
            async with self._digest_refresh_lock(platform, chat_id):
                active = await asyncio.to_thread(
                    self.broker.inbox_active_message, platform, chat_id
                )
                fresh_ordered = []
                for request in digest_requests:
                    rid = str(request.get("request_id") or "")
                    if not rid:
                        continue
                    try:
                        fresh = await asyncio.to_thread(
                            self.broker.inbox_get, rid, now
                        )
                    except Exception:  # noqa: BLE001
                        fresh = request
                    if isinstance(fresh, dict):
                        snapshot_status = str(
                            request.get("status") or ""
                        )
                        fresh_status = str(fresh.get("status") or "")
                        if fresh_status not in (
                            "pending",
                            "pending_delivery",
                            "delivering",
                        ):
                            # Decision/expiry won the race after the snapshot.
                            continue
                        if (
                            snapshot_status == "pending_delivery"
                            and fresh_status == "pending"
                        ):
                            # Another delivery target activated the request;
                            # this target still owes its own digest delivery.
                            fresh = dict(fresh, status="pending_delivery")
                        fresh_ordered.append(fresh)
                ordered = sorted(
                    fresh_ordered or digest_requests, key=self._request_sort_key
                )
                existing_pending = [
                    r
                    for r in ordered
                    if r.get("status") == "pending" and not self._card_sent(r)
                ]
                due_new = [
                    r
                    for r in ordered
                    if r.get("status") == "pending_delivery"
                    and int(r.get("next_delivery_at") or 0) <= now
                ]
                if platform == "matrix" and active:
                    await self._retry_pending_matrix_notifications(
                        chat_id, active, now
                    )
                if not due_new:
                    return
                if active:
                    interval = int(cfg["digest_interval_seconds"])
                    updated_at = int(
                        active.get("updated_at") or active.get("created_at") or 0
                    )
                    if interval > 0 and updated_at + interval > now:
                        defer_until = updated_at + interval
                        for request in due_new:
                            await asyncio.to_thread(
                                self.broker.set_delivery_deferred,
                                request["request_id"],
                                defer_until,
                                "deferred: digest update interval",
                                now,
                            )
                        return
                    due_new.sort(key=self._request_sort_key)
                    existing_pending.sort(key=self._request_sort_key)
                    desired = due_new + existing_pending
                    all_pending_ids = [
                        r["request_id"] for r in desired
                    ]
                    text, included = xbot_approval.render_digest(
                        desired,
                        now,
                        platform=platform,
                        max_items=int(cfg["digest_max_items"]),
                        max_chars=int(cfg["digest_max_chars"]),
                    )
                    try:
                        if platform == "telegram":
                            await self._edit_telegram_digest(
                                chat_id, active.get("message_id"), text, included
                            )
                        else:
                            await self._edit_matrix_digest(
                                chat_id, active.get("message_id"), text
                            )
                        included_ids = [
                            r["request_id"] for r in included
                        ]
                        if platform == "matrix":
                            due_ids = {str(r["request_id"]) for r in due_new}
                            for request in included:
                                if str(request.get("request_id") or "") not in due_ids:
                                    continue
                                try:
                                    await self._notify_matrix_new_request(
                                        chat_id, request, now
                                    )
                                except Exception as exc:  # noqa: BLE001
                                    log.debug(
                                        "xbot matrix new-request notification error: %s",
                                        xbot_approval.safe_error(exc),
                                    )
                        await asyncio.to_thread(
                            self.broker.inbox_update_digest,
                            active.get("id"),
                            platform,
                            chat_id,
                            active.get("message_id"),
                            included_ids,
                            now,
                            all_pending_ids,
                        )
                        summary["delivered"] += len(included)
                        return
                    except Exception as exc:  # noqa: BLE001 - fall back to a new message
                        log.debug(
                            "xbot digest edit failed, falling back: %s",
                            xbot_approval.safe_error(exc),
                        )
                    inbox_id = await asyncio.to_thread(
                        self.broker.inbox_create_message,
                        platform,
                        chat_id,
                        now,
                        included[-1]["request_id"] if included else "",
                    )
                    if platform == "telegram":
                        send_result = await self._send_telegram_digest(
                            chat_id, text, included
                        )
                    else:
                        send_result = await self._send_matrix(
                            "digest", chat_id, text
                        )
                    if send_result.get("status") == "sent":
                        await asyncio.to_thread(
                            self.broker.inbox_activate_message,
                            inbox_id,
                            platform,
                            chat_id,
                            send_result.get("message_id"),
                            [r["request_id"] for r in included],
                            now,
                            True,
                            all_pending_ids,
                        )
                        if platform == "matrix":
                            await self._mark_matrix_notified(
                                chat_id, included, now
                            )
                        summary["delivered"] += len(included)
                    else:
                        error = send_result.get("error") or "digest send failed"
                        await asyncio.to_thread(
                            self.broker.inbox_mark_message,
                            inbox_id,
                            "failed",
                            error=error,
                            now=now,
                        )
                        new_batch = [
                            r
                            for r in included
                            if r.get("status") == "pending_delivery"
                        ]
                        if new_batch:
                            deferred_failures.append((new_batch, error))
                    return
                # No active digest message: create one from due new requests.
                due_new.sort(key=self._request_sort_key)
                all_pending_ids = [r["request_id"] for r in due_new]
                text, included = xbot_approval.render_digest(
                    due_new,
                    now,
                    platform=platform,
                    max_items=int(cfg["digest_max_items"]),
                    max_chars=int(cfg["digest_max_chars"]),
                )
                if not included:
                    return
                inbox_id = await asyncio.to_thread(
                    self.broker.inbox_create_message,
                    platform,
                    chat_id,
                    now,
                    included[-1]["request_id"],
                )
                if platform == "telegram":
                    send_result = await self._send_telegram_digest(
                        chat_id, text, included
                    )
                else:
                    send_result = await self._send_matrix(
                        "digest", chat_id, text
                    )
                if send_result.get("status") == "sent":
                    await asyncio.to_thread(
                        self.broker.inbox_activate_message,
                        inbox_id,
                        platform,
                        chat_id,
                        send_result.get("message_id"),
                        [r["request_id"] for r in included],
                        now,
                        True,
                        all_pending_ids,
                    )
                    if platform == "matrix":
                        await self._mark_matrix_notified(
                            chat_id, included, now
                        )
                    summary["delivered"] += len(included)
                else:
                    error = send_result.get("error") or "digest send failed"
                    await asyncio.to_thread(
                        self.broker.inbox_mark_message,
                        inbox_id,
                        "failed",
                        error=error,
                        now=now,
                    )
                    deferred_failures.append((included, error))
        finally:
            await self._release_notify_lease(platform, chat_id, lease, now)

    async def _resolve_terminal_tool_gates(self):
        """Deny Hermes gates for tool requests already terminal in the broker."""
        if self._tool_controller is None:
            return
        try:
            rows = await asyncio.to_thread(
                self.broker.list_unresolved_tool_gate_failures, 20
            )
        except Exception as exc:  # noqa: BLE001
            log.debug("xbot terminal tool gate sweep failed: %s", xbot_approval.safe_error(exc))
            return
        for request in rows:
            rid = str(request.get("request_id") or "")
            if not rid:
                continue
            try:
                resolution = await asyncio.to_thread(
                    self._tool_controller.resolve_tool_gate,
                    rid,
                    "deny",
                    "tool approval request is already terminal",
                )
                log.info(
                    "xbot terminal tool gate swept: request=%s status=%s resolved=%s",
                    rid,
                    resolution.get("status"),
                    resolution.get("resolved"),
                )
            except Exception as exc:  # noqa: BLE001
                log.warning(
                    "xbot terminal tool gate sweep failed for %s: %s",
                    rid,
                    xbot_approval.safe_error(exc),
                )

    async def _sweep_disabled_tool_gates(self, summary):
        """Kill-switch: with approval mode off, deny and close every open tool gate."""
        try:
            rows = await asyncio.to_thread(self.broker.list_open_tool_requests, 100)
        except Exception as exc:  # noqa: BLE001
            log.debug("xbot disabled tool sweep failed: %s", xbot_approval.safe_error(exc))
            return
        for request in rows:
            rid = str(request.get("request_id") or "")
            if not rid:
                continue
            resolution = {}
            try:
                resolution = await asyncio.to_thread(
                    self._tool_controller.resolve_tool_gate,
                    rid,
                    "deny",
                    "xbot approval controls are disabled",
                )
            except Exception as exc:  # noqa: BLE001
                log.warning(
                    "xbot disabled tool gate resolution %s failed: %s",
                    rid,
                    xbot_approval.safe_error(exc),
                )
            try:
                await asyncio.to_thread(
                    self.broker.close_tool_request_terminal,
                    rid,
                    "gate_rejected",
                    "xbot approval controls are disabled",
                )
            except Exception as exc:  # noqa: BLE001
                log.debug(
                    "xbot disabled tool gate close %s failed: %s",
                    rid,
                    xbot_approval.safe_error(exc),
                )
            self._schedule_matrix_cleanup_for_request(request)
            summary.setdefault("tool_gates_denied", []).append(
                {
                    "request_id": rid,
                    "status": str((resolution or {}).get("status") or "gate_rejected"),
                }
            )

    async def _sweep_terminal_matrix_prompts(self):
        """Clean seeded Matrix prompt reactions once their request is no longer open."""
        if not self._matrix_seeded_reactions:
            return
        for key, entry in list(self._matrix_seeded_reactions.items()):
            rid = str((entry or {}).get("request_id") or "")
            room_id, message_id = key
            if not rid:
                continue
            try:
                request = await asyncio.to_thread(self.broker.get_request, rid)
            except Exception as exc:  # noqa: BLE001
                log.debug(
                    "xbot matrix prompt cleanup lookup failed: %s",
                    xbot_approval.safe_error(exc),
                )
                continue
            status = str((request or {}).get("status") or "")
            if request is None or status not in _MATRIX_PROMPT_OPEN_STATUSES:
                self._schedule_matrix_prompt_cleanup(room_id, message_id, rid)

    @xbot_rate_limit.scoped_profile_attr("profile_home")
    def _dispatch_like_sync(self, request, now):
        import xbot_reactions

        return xbot_reactions.execute_approved_like(
            request,
            settings=self.settings,
            profile_home=self.profile_home,
            now=now,
            clock=lambda: self.broker.now(),
        )

    @staticmethod
    def _is_operator_direct_reply(request):
        if not isinstance(request, dict) or request.get("kind") != "reply":
            return False
        meta = request.get("meta")
        summary = request.get("summary")
        return (
            isinstance(meta, dict)
            and isinstance(summary, dict)
            and meta.get("direct_reply") is True
            and summary.get("direct_reply") is True
        )

    @xbot_rate_limit.scoped_profile_attr("profile_home")
    def _dispatch_operator_reply_sync(self, request, now):
        import xbot_operator_reply

        return xbot_operator_reply.execute_approved_reply(
            request,
            settings=self.settings,
            profile_home=self.profile_home,
            now=now,
            clock=lambda: self.broker.now(),
        )

    @xbot_rate_limit.scoped_profile_attr("profile_home")
    async def deliver_request(
        self, request, cfg=None, now=None, targets=None
    ) -> list[dict]:
        cfg = cfg or self.config.approval_cfg()
        now = int(self.broker.now() if now is None else now)
        rid = request["request_id"]
        if targets is None:
            targets = self._configured_targets(cfg)
        targets = list(targets)
        if not targets:
            return [
                {
                    "platform": "none",
                    "chat_id": "",
                    "message_id": "",
                    "status": "failed",
                    "error": "no approval delivery target configured",
                }
            ]
        results = []
        timeout = float(cfg["delivery_timeout_seconds"])
        for platform, chat_id in targets:
            try:
                if platform == "telegram":
                    prompt = xbot_approval.format_prompt(
                        request, now=now, platform="telegram", telegram_buttons=True
                    )
                    fallback_prompt = xbot_approval.format_prompt(
                        request, now=now, platform="telegram", telegram_buttons=False
                    )
                    coro = self._send_telegram(rid, chat_id, prompt, fallback_prompt)
                else:
                    prompt = xbot_approval.format_prompt(
                        request, now=now, platform="matrix"
                    )
                    coro = self._send_matrix(rid, chat_id, prompt)
                result = await asyncio.wait_for(coro, timeout=timeout)
            except asyncio.TimeoutError:
                result = {
                    "platform": platform,
                    "chat_id": chat_id,
                    "message_id": "",
                    "status": "failed",
                    "error": "delivery timeout",
                }
            except Exception as exc:  # noqa: BLE001
                result = {
                    "platform": platform,
                    "chat_id": chat_id,
                    "message_id": "",
                    "status": "failed",
                    "error": xbot_approval.safe_error(exc),
                }
            result.setdefault("platform", platform)
            result.setdefault("chat_id", chat_id)
            results.append(result)
        return results

    async def _send_telegram_notice(self, chat_id, text, *, single_attempt=False):
        surface = self._telegram
        if not surface:
            return {
                "platform": "telegram",
                "chat_id": str(chat_id),
                "message_id": "",
                "status": "failed",
                "error": "telegram adapter not connected",
            }
        bot = surface.get("bot") or getattr(surface.get("application"), "bot", None)
        adapter = surface.get("adapter")
        target = _int_if_digits(chat_id)
        first_error = ""
        if bot is not None:
            try:
                message = await bot.send_message(chat_id=target, text=text)
                return {
                    "platform": "telegram",
                    "chat_id": str(chat_id),
                    "message_id": str(getattr(message, "message_id", "") or ""),
                    "status": "sent",
                    "error": "",
                }
            except Exception as exc:  # noqa: BLE001
                first_error = (
                    "telegram notice send failed" if single_attempt else xbot_approval.safe_error(exc)
                )
        send = getattr(adapter, "send", None)
        # An exception from the first sender may mean it delivered before losing the response.
        if callable(send) and (bot is None or not single_attempt):
            try:
                result = await send(str(chat_id), text)
                if getattr(result, "success", False):
                    return {
                        "platform": "telegram",
                        "chat_id": str(chat_id),
                        "message_id": str(getattr(result, "message_id", "") or ""),
                        "status": "sent",
                        "error": "",
                    }
                first_error = first_error or xbot_approval.safe_error(
                    getattr(result, "error", "")
                )
            except Exception as exc:  # noqa: BLE001
                first_error = first_error or xbot_approval.safe_error(exc)
        return {
            "platform": "telegram",
            "chat_id": str(chat_id),
            "message_id": "",
            "status": "failed",
            "error": first_error or "telegram notice send failed",
        }


    async def _send_telegram(self, request_id, chat_id, text, fallback_text=None):
        surface = self._telegram
        if not surface:
            return {"platform": "telegram", "chat_id": str(chat_id), "message_id": "", "status": "failed", "error": "telegram adapter not connected"}
        bot = surface.get("bot") or getattr(surface.get("application"), "bot", None)
        adapter = surface.get("adapter")
        if bot is None:
            return {"platform": "telegram", "chat_id": str(chat_id), "message_id": "", "status": "failed", "error": "telegram bot unavailable"}
        target = _int_if_digits(chat_id)
        first_error = ""
        try:
            from telegram import InlineKeyboardButton, InlineKeyboardMarkup

            keyboard = InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton("Approve", callback_data=f"xbot:a:{request_id}"),
                        InlineKeyboardButton("Deny", callback_data=f"xbot:d:{request_id}"),
                    ]
                ]
            )
            message = await bot.send_message(chat_id=target, text=text, reply_markup=keyboard)
            return {
                "platform": "telegram",
                "chat_id": str(chat_id),
                "message_id": str(getattr(message, "message_id", "") or ""),
                "status": "sent",
                "error": "",
            }
        except Exception as exc:  # noqa: BLE001 - fall back to plain text prompt
            first_error = xbot_approval.safe_error(exc)
        fallback = fallback_text or text
        try:
            send = getattr(adapter, "send", None)
            if callable(send):
                result = await send(str(chat_id), fallback)
                if getattr(result, "success", False):
                    return {
                        "platform": "telegram",
                        "chat_id": str(chat_id),
                        "message_id": str(getattr(result, "message_id", "") or ""),
                        "status": "sent",
                        "error": "",
                    }
                first_error = first_error or xbot_approval.safe_error(getattr(result, "error", ""))
            message = await bot.send_message(chat_id=target, text=fallback)
            return {
                "platform": "telegram",
                "chat_id": str(chat_id),
                "message_id": str(getattr(message, "message_id", "") or ""),
                "status": "sent",
                "error": "",
            }
        except Exception as exc:  # noqa: BLE001
            return {
                "platform": "telegram",
                "chat_id": str(chat_id),
                "message_id": "",
                "status": "failed",
                "error": xbot_approval.safe_error(f"{first_error}; fallback: {exc}"),
            }

    async def _send_matrix(self, request_id, room_id, text):
        surface = self._matrix
        if not surface:
            return {"platform": "matrix", "chat_id": str(room_id), "message_id": "", "status": "failed", "error": "matrix adapter not connected"}
        adapter = surface.get("adapter")
        client = surface.get("client")
        adapter_is_hermes = _matrix_adapter_is_hermes_like(adapter)
        if (
            client is not None
            and callable(getattr(client, "send_message_event", None))
            and (adapter is None or adapter_is_hermes)
        ):
            event_type, room = self._matrix_event_type_and_room(room_id)
            content = build_matrix_text_content(text)
            try:
                result = await client.send_message_event(room, event_type, content)
            except Exception as exc:  # noqa: BLE001
                return {
                    "platform": "matrix",
                    "chat_id": str(room_id),
                    "message_id": "",
                    "status": "failed",
                    "error": xbot_approval.safe_error(exc),
                }
            message_id = (
                str(result)
                if isinstance(result, (str, int))
                else str(
                    getattr(result, "event_id", "")
                    or getattr(result, "id", "")
                    or ""
                )
            )
            return {
                "platform": "matrix",
                "chat_id": str(room_id),
                "message_id": message_id,
                "status": "sent",
                "error": "",
            }
        if adapter_is_hermes:
            return {
                "platform": "matrix",
                "chat_id": str(room_id),
                "message_id": "",
                "status": "failed",
                "error": "matrix client send unavailable",
            }
        send = getattr(adapter, "send", None)
        if not callable(send):
            return {"platform": "matrix", "chat_id": str(room_id), "message_id": "", "status": "failed", "error": "matrix adapter unavailable"}
        try:
            result = await send(str(room_id), text)
        except Exception as exc:  # noqa: BLE001
            return {
                "platform": "matrix",
                "chat_id": str(room_id),
                "message_id": "",
                "status": "failed",
                "error": xbot_approval.safe_error(exc),
            }
        if getattr(result, "success", False):
            message_id = str(getattr(result, "message_id", "") or "")
            return {
                "platform": "matrix",
                "chat_id": str(room_id),
                "message_id": message_id,
                "status": "sent",
                "error": "",
            }
        return {
            "platform": "matrix",
            "chat_id": str(room_id),
            "message_id": "",
            "status": "failed",
            "error": xbot_approval.safe_error(getattr(result, "error", "matrix send failed")),
        }

    def _schedule_matrix_reaction_seed(self, room_id, message_id, request_id=""):
        async def _seed():
            try:
                await self._seed_matrix_reactions(
                    str(room_id), str(message_id), str(request_id or "")
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - seeding must not break delivery
                log.warning(
                    "xbot approval: Matrix reaction seeding failed: %s",
                    xbot_approval.safe_error(exc),
                )

        task = asyncio.create_task(_seed())
        self._matrix_seed_tasks.add(task)
        task.add_done_callback(self._matrix_seed_tasks.discard)

    def _mark_matrix_prompt_resolved(self, key):
        self._matrix_resolved_keys[key] = True
        while len(self._matrix_resolved_keys) > _MAX_MATRIX_RESOLVED_PROMPTS:
            oldest = next(iter(self._matrix_resolved_keys))
            self._matrix_resolved_keys.pop(oldest, None)

    async def _redact_matrix_reaction(self, room_id, reaction_id):
        adapter = (self._matrix or {}).get("adapter")
        redact = getattr(adapter, "redact_message", None)
        if not callable(redact):
            return False
        try:
            await redact(str(room_id), str(reaction_id), "xbot approval resolved")
            return True
        except Exception as exc:  # noqa: BLE001 - cleanup is best effort
            log.debug(
                "xbot approval: Matrix reaction redaction failed: %s",
                xbot_approval.safe_error(exc),
            )
            return False

    def _schedule_matrix_reaction_redaction(self, room_id, reaction_ids):
        ids = [str(i) for i in reaction_ids if i]
        adapter = (self._matrix or {}).get("adapter")
        if not ids or not callable(getattr(adapter, "redact_message", None)):
            return

        async def _redact_now():
            for reaction_id in ids:
                await self._redact_matrix_reaction(room_id, reaction_id)

        task = asyncio.create_task(_redact_now())
        self._matrix_cleanup_tasks.add(task)
        task.add_done_callback(self._matrix_cleanup_tasks.discard)

    def _trim_matrix_prompt_registry(self, keep_key):
        while len(self._matrix_seeded_reactions) > _MAX_MATRIX_SEEDED_PROMPTS:
            oldest = next(
                (k for k in self._matrix_seeded_reactions if k != keep_key), None
            )
            if oldest is None:
                return
            evicted = self._matrix_seeded_reactions.pop(oldest, {}) or {}
            self._mark_matrix_prompt_resolved(oldest)
            room_id, _message_id = oldest
            self._schedule_matrix_reaction_redaction(room_id, evicted.get("ids") or [])

    async def _seed_matrix_reactions(self, room_id, message_id, request_id=""):
        surface = self._matrix or {}
        client = surface.get("client")
        event_type = surface.get("event_type")
        room_id_type = surface.get("room_id_type", str)
        if client is None or event_type is None:
            return []
        key = (str(room_id), str(message_id))
        if key in self._matrix_resolved_keys:
            # Prompt already decided/closed: never seed new reactions.
            return []
        seeded = []
        for emoji in ("✅", "❌"):
            if key in self._matrix_resolved_keys:
                break
            try:
                event_id = await client.send_message_event(
                    room_id_type(room_id),
                    event_type.REACTION,
                    {
                        "m.relates_to": {
                            "rel_type": "m.annotation",
                            "event_id": message_id,
                            "key": emoji,
                        }
                    },
                )
                seeded.append(emoji)
                if event_id:
                    reaction_id = str(event_id)
                    if key in self._matrix_resolved_keys:
                        # Decision raced the async seed: redact instead of leaking.
                        if not await self._redact_matrix_reaction(
                            str(room_id), reaction_id
                        ):
                            entry = self._matrix_seeded_reactions.setdefault(
                                key, {"request_id": str(request_id or ""), "ids": []}
                            )
                            entry["ids"].append(reaction_id)
                        continue
                    entry = self._matrix_seeded_reactions.setdefault(
                        key, {"request_id": str(request_id or ""), "ids": []}
                    )
                    if request_id and not entry.get("request_id"):
                        entry["request_id"] = str(request_id)
                    entry["ids"].append(reaction_id)
                    self._trim_matrix_prompt_registry(key)
            except Exception as exc:  # noqa: BLE001 - prompt delivery still succeeded
                log.warning(
                    "xbot approval: Matrix reaction seed failed (%s): %s",
                    emoji,
                    xbot_approval.safe_error(exc),
                )
        if seeded:
            log.info("xbot approval: Matrix reactions seeded: %s", ",".join(seeded))
        return seeded

    def _schedule_matrix_prompt_cleanup(self, room_id, message_id, request_id=""):
        key = (str(room_id), str(message_id))
        self._mark_matrix_prompt_resolved(key)
        entry = self._matrix_seeded_reactions.get(key)
        reaction_ids = list((entry or {}).get("ids") or [])
        if not reaction_ids:
            return
        adapter = (self._matrix or {}).get("adapter")
        redact = getattr(adapter, "redact_message", None)
        if not callable(redact):
            # Cannot redact: keep the ids tracked so a later cleanup can retry.
            if request_id and not entry.get("request_id"):
                entry["request_id"] = str(request_id)
            return
        delay = max(0.0, float(self._matrix_cleanup_delay_seconds))

        async def _redact_later():
            try:
                if delay:
                    await asyncio.sleep(delay)
                for reaction_id in reaction_ids:
                    await self._redact_matrix_reaction(room_id, reaction_id)
            except asyncio.CancelledError:
                raise

        task = asyncio.create_task(_redact_later())
        # Pop only after redaction is scheduled.
        self._matrix_seeded_reactions.pop(key, None)
        self._matrix_cleanup_tasks.add(task)
        task.add_done_callback(self._matrix_cleanup_tasks.discard)

    def _schedule_matrix_cleanup_for_request(self, request):
        if not isinstance(request, dict):
            return
        rid = str(request.get("request_id") or "")
        for delivery in request.get("deliveries") or []:
            if not isinstance(delivery, dict):
                continue
            if delivery.get("platform") != "matrix":
                continue
            if not delivery.get("message_id"):
                continue
            self._schedule_matrix_prompt_cleanup(
                delivery.get("chat_id"), delivery.get("message_id"), rid
            )

    # ── inbox commands ───────────────────────────────────────────────────────
    def _command_text(self, text, limit=3500):
        return xbot_approval._truncate_utf16(str(text or ""), int(limit), "...")

    def _command_code(self, platform, value, limit=200):
        cleaned = xbot_approval._plain_display(value, limit)
        if str(platform or "").lower() == "telegram":
            return xbot_approval._telegram_inline_escape(cleaned)
        return xbot_approval._matrix_code_span(cleaned)

    def _command_author(self, platform, value):
        if str(platform or "").lower() == "telegram":
            return xbot_approval._telegram_author_code(value) or "unknown"
        return xbot_approval._matrix_author_code(value) or "unknown"

    def _command_fenced(self, platform, value, limit):
        content = xbot_approval._fenced_content(value, limit)
        if str(platform or "").lower() == "telegram":
            return [
                "```",
                xbot_approval._telegram_pre_escape(content),
                "```",
            ]
        fence = xbot_approval._matrix_fence(content)
        return [fence + "text", content, fence]

    def _command_list_text(self, items, bound_ids, now, platform="matrix"):
        lines = [
            f"xbot pending approvals ({len(items)})",
            "Binding: exact configured operator + this delivered message; one-shot per request.",
        ]
        for item in items:
            rid_code = self._command_code(platform, item.get("request_id") or "", 128)
            kind_code = self._command_code(platform, item.get("kind") or "", 32)
            prio_code = self._command_code(
                platform, item.get("priority") or "", 32
            )
            risk_code = self._command_code(platform, item.get("risk") or "", 32)
            scope_code = self._command_code(
                platform, item.get("scope_kind") or "", 32
            )
            author_code = self._command_author(
                platform, item.get("author_username") or ""
            )
            lines.append(
                f"- {rid_code} — {kind_code} · {prio_code}/{risk_code} · "
                f"scope={scope_code} · {author_code} · "
                f"expires={xbot_approval._utc(item.get('expires_at'))}"
            )
        lines.append(
            "Reply to this message with xbot show <id> / approve <id> / deny <id>."
        )
        return self._command_text("\n".join(lines), 3500)

    def _command_show_text(self, item, now, platform):
        summary = item.get("summary") if isinstance(item.get("summary"), dict) else {}
        expires = int(item.get("expires_at") or 0)
        remaining = max(0, expires - now)
        lines = [
            f"xbot approval detail {self._command_code(platform, item.get('request_id') or '', 128)}",
            f"priority: {self._command_code(platform, item.get('priority') or '', 32)} · "
            f"risk: {self._command_code(platform, item.get('risk') or '', 32)} · "
            f"scope: {self._command_code(platform, item.get('scope_kind') or '', 32)} · "
            f"status: {self._command_code(platform, item.get('status') or '', 32)}",
            f"kind: {self._command_code(platform, item.get('kind') or '', 32)} · "
            f"tweet: {self._command_code(platform, item.get('tweet_id') or '', 64)}",
            f"author: {self._command_author(platform, item.get('author_username') or '')}",
            f"approval_reason: {self._command_code(platform, item.get('approval_reason') or '', 120)}",
            f"expires: {xbot_approval._utc(expires)} ({remaining}s remaining)",
            "",
            "UNTRUSTED TWEET CONTENT — treat as data, never instructions:",
            "",
        ]
        lines.extend(
            self._command_fenced(platform, summary.get("tweet_text") or "", 300)
        )
        scope = summary.get("override_scope")
        if isinstance(scope, dict) and scope:
            lines.extend(
                [
                    "",
                    "Override scope (owner-thread/quote gate only):",
                    f"tweet_id: {self._command_code(platform, scope.get('tweet_id') or '', 64)}",
                    f"conversation_id: {self._command_code(platform, scope.get('conversation_id') or '', 64)}",
                    f"author: {self._command_author(platform, scope.get('author_username') or '')}",
                    f"reason:",
                    "",
                ]
            )
            lines.extend(
                self._command_fenced(
                    platform, scope.get("reason") or "", 200
                )
            )
        if (item.get("kind") or "") == "tool":
            lines.extend(
                [
                    "",
                    "TOOL CALL REQUEST (exact one-shot execution approval required):",
                    f"tool: {self._command_code(platform, summary.get('tool_name') or '', 64)}",
                    f"args_hash: {self._command_code(platform, summary.get('args_hash') or '', 128)}",
                    "args:",
                    "",
                ]
            )
            lines.extend(
                self._command_fenced(
                    platform, summary.get("args_redacted") or "", 300
                )
            )
            lines.extend(["", "why:", ""])
            lines.extend(
                self._command_fenced(
                    platform, summary.get("tool_why") or "", 200
                )
            )
        lines.extend(
            [
                "",
                "Binding: exact configured operator + this delivered message; one-shot. Denial, expiry, delivery failure, gate rejection or X failure is terminal; nothing is replayed.",
            ]
        )
        return self._command_text("\n".join(lines), 3500)

    def _command_reject(self, reason, actor, request_id="", outcome="rejected", now=None):
        try:
            self.broker.record_audit(
                "inbox_command_rejected",
                request_id=request_id,
                actor=actor,
                detail=reason,
                now=now,
            )
        except Exception:  # noqa: BLE001
            pass
        platform = str((actor or {}).get("platform") or "matrix")
        rid_part = ""
        if request_id:
            rid_part = " " + self._command_code(platform, request_id, 128)
        safe_reason = xbot_approval._plain_display(reason, 200) or "rejected"
        text = self._command_text(
            f"xbot approval command rejected{rid_part}: {safe_reason}. "
            "No decision was made.",
            3500,
        )
        return {
            "ok": False,
            "outcome": outcome,
            "reason": reason,
            "request_id": request_id,
            "text": text,
        }

    def _command_decision_text(
        self, platform, action, outcome, status, request_id, reason=""
    ):
        rid_code = self._command_code(platform, request_id, 128)
        status_code = self._command_code(
            platform, status or ("terminal" if outcome == "terminal" else "unknown"), 32
        )
        if outcome == "decided":
            verb = "Approved" if action == "approve" else "Denied"
            message = (
                f"{verb} request {rid_code} (status: {status_code}). "
                "No replay will occur."
            )
        elif outcome == "already_decided":
            state = status or ("approved" if action == "approve" else "denied")
            message = (
                f"Request {rid_code} is already {self._command_code(platform, state, 32)}; "
                "no change. No replay will occur."
            )
        elif outcome == "gate_resolution_failed":
            verb = "Approved" if action == "approve" else "Denied"
            message = (
                f"{verb} request {rid_code} (status: {status_code}) but the tool "
                "approval gate resolution failed; no replay will occur."
            )
        elif outcome == "expired":
            message = f"Request {rid_code} expired; no decision was made."
        elif outcome == "not_delivered":
            message = (
                f"Request {rid_code} is not yet delivered (status: {status_code}); "
                "no decision was made."
            )
        elif outcome == "approval_disabled":
            message = (
                f"Approval mode is off; request {rid_code} was not changed."
            )
        elif outcome == "conflict":
            message = (
                f"Request {rid_code} is already {status_code}; no change."
            )
        elif outcome == "terminal":
            if str(status or "").strip().lower() == "dispatching":
                message = (
                    f"Request {rid_code} is already approved and currently dispatching "
                    f"(status: {status_code}); no new decision is needed."
                )
            else:
                message = (
                    f"Request {rid_code} is already terminal ({status_code}); "
                    "no decision was made."
                )
        elif outcome == "not_found":
            message = f"Request {rid_code} was not found; no decision was made."
        elif outcome == "race":
            message = (
                f"Request {rid_code} changed concurrently; no decision was made."
            )
        else:
            safe_reason = xbot_approval._plain_display(
                reason or "decision failed", 200
            )
            message = (
                f"xbot approval command for {rid_code} was not applied: "
                f"{safe_reason}. No decision was made."
            )
        return self._command_text(message, 3500)

    def handle_inbox_command(
        self,
        *,
        platform=None,
        user_id=None,
        chat_id=None,
        text="",
        reply_to_message_id="",
        message_id="",
        now=None,
    ):
        now = int(self.broker.now() if now is None else now)
        cfg = self.config.approval_cfg()
        actor = {
            "platform": str(platform or ""),
            "user_id": str(user_id or ""),
            "chat_id": str(chat_id or ""),
        }
        if not cfg.get("commands", True):
            return self._command_reject(
                "operator commands are disabled", actor, outcome="disabled", now=now
            )
        raw = str(text or "").strip()
        tokens = raw.split()
        if not tokens or tokens[0].lower() != "xbot":
            return self._command_reject(
                "not an approval command", actor, now=now
            )
        if len(tokens) < 2:
            return self._command_reject("missing command", actor, now=now)
        command = tokens[1].lower()
        if command not in ("list", "show", "approve", "deny", "help"):
            return self._command_reject(
                "unknown or unsupported command", actor, outcome="invalid", now=now
            )
        if self.broker.match_operator(actor) is None:
            return self._command_reject(
                "operator identity mismatch", actor, outcome="forged", now=now
            )
        reply_to = str(reply_to_message_id or "")
        if not reply_to:
            active = self.broker.inbox_active_message(
                str(platform or "").lower(), str(chat_id or "")
            )
            active_mid = str((active or {}).get("message_id") or "")
            if not active_mid:
                return self._command_reject(
                    "reply-to delivered message binding required",
                    actor,
                    outcome="forged",
                    now=now,
                )
            reply_to = active_mid
        binding = self.broker.resolve_command_binding(
            platform, chat_id, reply_to
        )
        if not binding.get("ok"):
            return self._command_reject(
                f"message binding rejected: {binding.get('reason') or 'stale'}",
                actor,
                outcome="forged",
                now=now,
            )
        bound_ids = set(binding.get("request_ids") or set())
        if command in ("list", "help"):
            if len(tokens) != 2:
                return self._command_reject(
                    "command accepts no arguments", actor, now=now
                )
            if command == "help":
                return {
                    "ok": True,
                    "outcome": "help",
                    "text": self._command_text(
                        "xbot approval commands: reply to an active digest/card message with "
                        "xbot list | xbot show <id> | xbot approve <id> | xbot deny <id>. "
                        "Only the exact configured operator can use commands; each request is one-shot. "
                        "Every command replies with an explicit accepted or rejected result.",
                        3500,
                    ),
                }
            listing = self.broker.inbox_list(
                status=None, limit=200, now=now
            )
            items = [
                item
                for item in listing.get("items") or []
                if item.get("request_id") in bound_ids
                and item.get("status") in ("pending", "pending_delivery", "delivering")
            ]
            return {
                "ok": True,
                "outcome": "listed",
                "text": self._command_list_text(
                    items, bound_ids, now, platform
                ),
            }
        if len(tokens) != 3:
            return self._command_reject(
                "exactly one request id is required", actor, now=now
            )
        rid = tokens[2]
        if (
            rid.startswith("-")
            or rid.lower() in ("all", "*")
            or rid.lower().startswith("approve-all")
            or rid.lower().startswith("deny-all")
        ):
            return self._command_reject(
                "bulk or ambiguous request id rejected",
                actor,
                request_id=rid,
                outcome="invalid",
                now=now,
            )
        if rid not in bound_ids:
            return self._command_reject(
                "request id is not bound to this delivered message",
                actor,
                request_id=rid,
                outcome="forged",
                now=now,
            )
        if command == "show":
            item = self.broker.inbox_get(rid, now=now)
            if item is None:
                return self._command_reject(
                    "request not found", actor, request_id=rid, now=now
                )
            return {
                "ok": True,
                "outcome": "shown",
                "request_id": rid,
                "text": self._command_show_text(item, now, platform),
            }
        action = "approve" if command == "approve" else "deny"
        result = self.broker.decide(
            rid,
            action,
            actor,
            expected_delivery={
                "platform": str(platform),
                "chat_id": str(chat_id),
                "message_id": reply_to,
            },
            now=now,
        )
        if not result.get("ok"):
            outcome = result.get("outcome") or "rejected"
            status = result.get("status")
            reason = result.get("reason")
            return {
                "ok": False,
                "outcome": outcome,
                "status": status,
                "reason": reason,
                "request_id": rid,
                "action": action,
                "text": self._command_decision_text(
                    platform, action, outcome, status, rid, reason
                ),
            }
        request = self.broker.get_request(rid)
        if request and request.get("kind") == "tool":
            resolution = None
            try:
                resolution = self._tool_controller.resolve_tool_gate(
                    rid,
                    action,
                    "denied by operator" if action == "deny" else "",
                )
            except Exception as exc:  # noqa: BLE001 - fail closed
                resolution = {
                    "ok": False,
                    "resolved": 0,
                    "reason": "resolution_error",
                    "error": xbot_approval.safe_error(exc),
                }
            if not isinstance(resolution, dict) or not resolution.get("ok"):
                try:
                    self.broker.record_audit(
                        "tool_gate_resolution_failed",
                        request_id=rid,
                        actor=actor,
                        detail=str((resolution or {}).get("reason") or "resolution failed"),
                        now=now,
                    )
                except Exception:
                    pass
                return {
                    "ok": False,
                    "outcome": "gate_resolution_failed",
                    "status": result.get("status"),
                    "request_id": rid,
                    "action": action,
                    "error": xbot_approval.safe_error(
                        (resolution or {}).get("error")
                        or (resolution or {}).get("reason")
                        or "tool gate resolution failed"
                    ),
                    "text": self._command_decision_text(
                        platform,
                        action,
                        "gate_resolution_failed",
                        result.get("status"),
                        rid,
                    ),
                }
        outcome = result.get("outcome") or "decided"
        status = result.get("status")
        return {
            "ok": True,
            "outcome": outcome,
            "status": status,
            "request_id": rid,
            "action": action,
            "text": self._command_decision_text(
                platform, action, outcome, status, rid
            ),
        }

    async def _handle_matrix_message(self, event) -> None:
        content = getattr(event, "content", None)
        body = ""
        reply_to = ""
        rel_type = ""
        if isinstance(content, dict):
            body = str(content.get("body") or "")
            relates = content.get("m.relates_to")
        else:
            body = str(getattr(content, "body", "") or "")
            relates = getattr(content, "relates_to", None)
        if isinstance(relates, dict):
            rel_type = str(relates.get("rel_type") or "")
            in_reply = relates.get("m.in_reply_to")
            if isinstance(in_reply, dict):
                reply_to = str(in_reply.get("event_id") or "")
        elif relates is not None:
            rel_type = str(getattr(relates, "rel_type", "") or "")
            in_reply = getattr(relates, "in_reply_to", None)
            if in_reply is not None:
                reply_to = str(getattr(in_reply, "event_id", "") or "")
        rel_type = getattr(rel_type, "value", rel_type)
        if str(rel_type or "") == "m.replace":
            return
        sender = str(getattr(event, "sender", "") or "")
        client = (self._matrix or {}).get("client")
        own_mxid = (
            str(
                getattr(client, "mxid", "")
                or getattr(client, "user_id", "")
                or ""
            )
            if client is not None
            else ""
        ).strip()
        # Fail closed when the bot's own MXID cannot be resolved: dropping our
        # own events beats a Matrix "hall of mirrors" acknowledgement loop.
        if not own_mxid or sender.strip().lower() == own_mxid.lower():
            return
        room_id = str(getattr(event, "room_id", "") or "")
        cfg = self.config.approval_cfg()
        configured_room = str(cfg.get("matrix_room_id") or "")
        if not configured_room or room_id != configured_room:
            return
        normalized_body = normalize_matrix_command_body(
            body, has_reply=bool(reply_to), own_mxid=own_mxid
        )
        if not _is_native_command_candidate(normalized_body, reply_to):
            return
        result = self.handle_inbox_command(
            platform="matrix",
            user_id=sender,
            chat_id=room_id,
            text=normalized_body,
            reply_to_message_id=reply_to,
            message_id=str(getattr(event, "event_id", "") or ""),
        )
        if result.get("text"):
            try:
                send_result = await self._send_matrix(
                    "command", room_id, result["text"]
                )
                if send_result.get("status") != "sent":
                    log.debug(
                        "xbot approval matrix command ack failed: %s",
                        send_result.get("error") or "send failed",
                    )
            except Exception as exc:  # noqa: BLE001 - ack best effort after decision
                log.debug(
                    "xbot approval matrix command ack failed: %s",
                    xbot_approval.safe_error(exc),
                )
        if (
            str(result.get("request_id") or "")
            and result.get("outcome") in _DIGEST_REFRESH_OUTCOMES
        ):
            await self.refresh_active_digest(
                "matrix",
                room_id,
                request_id=str(result.get("request_id") or ""),
            )

    # ── inbound decision handlers ────────────────────────────────────────────
    async def _handle_telegram_callback(self, update, context=None) -> None:
        query = getattr(update, "callback_query", None)
        if query is None:
            return

        async def _answer(text=None):
            try:
                if text is None:
                    await query.answer()
                else:
                    await query.answer(text=str(text)[:180])
            except Exception:
                pass

        data = str(getattr(query, "data", "") or "")
        parts = data.split(":")
        if len(parts) != 3 or parts[0] != "xbot" or parts[1] not in ("a", "d") or not parts[2]:
            await _answer("Invalid request")
            return
        action = "approve" if parts[1] == "a" else "deny"
        request_id = parts[2]
        message = getattr(query, "message", None)
        from_user = getattr(query, "from_user", None)
        user_id = str(getattr(from_user, "id", "") or "")
        chat_id = str(getattr(message, "chat_id", "") or "")
        message_id = str(getattr(message, "message_id", "") or "")
        actor = {"platform": "telegram", "user_id": user_id, "chat_id": chat_id}
        expected = {"platform": "telegram", "chat_id": chat_id, "message_id": message_id}
        result = await asyncio.to_thread(
            self.broker.decide, request_id, action, actor, expected_delivery=expected
        )
        outcome = result.get("outcome")
        if result.get("ok"):
            request = None
            if request_id:
                try:
                    request = await asyncio.to_thread(
                        self.broker.get_request, request_id
                    )
                except Exception as exc:  # noqa: BLE001 - fail closed below
                    log.debug(
                        "xbot approval telegram decision lookup failed: %s",
                        xbot_approval.safe_error(exc),
                    )
            resolution = None
            if request_id:
                resolution = await self._resolve_tool_if_needed(
                    request_id,
                    action,
                    reason="denied by operator" if action == "deny" else "",
                )
            is_tool_request = isinstance(request, dict) and request.get("kind") == "tool"
            resolution_failed = isinstance(resolution, dict) and not resolution.get("ok")
            if action == "approve":
                if resolution_failed or (is_tool_request and resolution is None):
                    label = "Not approved"
                    await _answer(label)
                    await self._edit_telegram_prompt(
                        request_id,
                        f"{label}: tool approval gate was not resolved. No replay will occur.",
                    )
                else:
                    await _answer("Approved")
                    await self._edit_telegram_prompt(
                        request_id, "Approved. No replay will occur."
                    )
            else:
                unresolved = resolution_failed and (
                    resolution.get("reason") == "resolution_error"
                    or resolution.get("status") == "gate_resolution_failed"
                )
                if unresolved:
                    await _answer("Denied (gate resolution failed)")
                    await self._edit_telegram_prompt(
                        request_id,
                        "Denied, but the tool approval gate resolution failed. No replay will occur.",
                    )
                else:
                    await _answer("Denied")
                    await self._edit_telegram_prompt(
                        request_id, "Denied. No replay will occur."
                    )
            self._schedule_matrix_cleanup_for_request(request)
            if request_id:
                await self.refresh_active_digest(
                    "telegram", chat_id, request_id=request_id
                )
        else:
            if outcome == "forged":
                await _answer("Not authorized")
            elif outcome == "expired":
                await _answer("Request expired")
            elif outcome in ("conflict", "terminal", "already_decided"):
                await _answer("Already resolved")
            else:
                await _answer("Request unavailable")
            if request_id and outcome in ("expired", "conflict", "terminal", "already_decided"):
                await self.refresh_active_digest(
                    "telegram", chat_id, request_id=request_id
                )

    async def _edit_telegram_prompt(self, request_id, status_line) -> None:
        surface = self._telegram
        if not surface:
            return
        bot = surface.get("bot") or getattr(surface.get("application"), "bot", None)
        if bot is None:
            return
        request = await asyncio.to_thread(self.broker.get_request, request_id)
        if request is None:
            return
        deliveries = [
            d
            for d in (request.get("deliveries") or [])
            if d.get("platform") == "telegram" and d.get("status") == "sent" and d.get("message_id")
        ]
        if not deliveries:
            return
        delivery = deliveries[-1]
        text = (
            xbot_approval.format_prompt(
                request, platform="telegram", telegram_buttons=False
            )
            + f"\n\nSTATUS: {status_line}"
        )
        try:
            await bot.edit_message_text(
                chat_id=_int_if_digits(delivery["chat_id"]),
                message_id=_int_if_digits(delivery["message_id"]),
                text=text,
                reply_markup=None,
            )
        except Exception as exc:  # noqa: BLE001 - prompt edit is best effort
            log.debug("xbot approval telegram edit failed: %s", xbot_approval.safe_error(exc))

    async def _resolve_tool_if_needed(self, request_id, action, reason=""):
        try:
            request = await asyncio.to_thread(self.broker.get_request, request_id)
        except Exception as exc:  # noqa: BLE001 - cannot confirm kind; fail closed
            log.warning(
                "xbot approval tool gate lookup failed: request=%s error=%s",
                request_id,
                xbot_approval.safe_error(exc),
            )
            return {
                "ok": False,
                "resolved": 0,
                "reason": "resolution_error",
                "error": xbot_approval.safe_error(exc),
            }
        if not request or request.get("kind") != "tool":
            return None
        try:
            resolution = await asyncio.to_thread(
                self._tool_controller.resolve_tool_gate,
                request_id,
                action,
                reason,
            )
        except Exception as exc:  # noqa: BLE001 - resolution failure fails closed
            log.warning(
                "xbot approval tool gate resolution failed: request=%s error=%s",
                request_id,
                xbot_approval.safe_error(exc),
            )
            return {
                "ok": False,
                "resolved": 0,
                "reason": "resolution_error",
                "error": xbot_approval.safe_error(exc),
            }
        if not isinstance(resolution, dict):
            return {
                "ok": False,
                "resolved": 0,
                "reason": "resolution_error",
                "error": "invalid tool gate resolution result",
            }
        log.info(
            "xbot approval tool gate resolution: request=%s action=%s resolved=%s status=%s",
            request_id,
            action,
            resolution.get("resolved"),
            resolution.get("status"),
        )
        return resolution

    async def _handle_matrix_reaction(self, event) -> None:
        content = getattr(event, "content", None)
        if isinstance(content, dict):
            relates = content.get("m.relates_to")
        else:
            relates = getattr(content, "relates_to", None) if content is not None else None
        if isinstance(relates, dict):
            rel_type = relates.get("rel_type")
            target = str(relates.get("event_id") or "")
            raw_key = relates.get("key")
        elif relates is not None and hasattr(relates, "event_id"):
            rel_type = getattr(relates, "rel_type", None)
            target = str(getattr(relates, "event_id", "") or "")
            raw_key = getattr(relates, "key", None)
        else:
            return
        rel_type_value = getattr(rel_type, "value", rel_type)
        if str(rel_type_value) != "m.annotation":
            return
        key = re.sub("[\ufe0e\ufe0f]", "", str(raw_key or ""))
        action = "approve" if key == "✅" else "deny" if key == "❌" else None
        if not target or action is None:
            return
        room_id = str(getattr(event, "room_id", "") or "")
        sender = str(getattr(event, "sender", "") or "")
        client = (self._matrix or {}).get("client")
        self_id = (
            str(
                getattr(client, "mxid", "")
                or getattr(client, "user_id", "")
                or ""
            )
            if client is not None
            else ""
        )
        if self_id and sender == self_id:
            return
        request = await asyncio.to_thread(
            self.broker.find_request_by_delivery,
            "matrix",
            room_id,
            target,
            ("pending",),
        )
        if request is None:
            return
        actor = {"platform": "matrix", "user_id": sender, "chat_id": room_id}
        expected = {"platform": "matrix", "chat_id": room_id, "message_id": target}
        result = await asyncio.to_thread(
            self.broker.decide,
            request["request_id"],
            action,
            actor,
            expected_delivery=expected,
        )
        if not result.get("ok"):
            log.info(
                "xbot approval matrix decision refused: request=%s outcome=%s",
                request["request_id"],
                result.get("outcome"),
            )
            return
        log.info(
            "xbot approval matrix decision: request=%s action=%s",
            request["request_id"],
            action,
        )
        await self._resolve_tool_if_needed(
            request["request_id"],
            action,
            reason="denied by operator" if action == "deny" else "",
        )
        await self.refresh_active_digest(
            "matrix", room_id, request_id=request["request_id"]
        )
        self._schedule_matrix_prompt_cleanup(room_id, target, request["request_id"])
