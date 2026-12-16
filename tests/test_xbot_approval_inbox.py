"""Fail-first contract tests for the xbot operator approval inbox/digest (#28).

These tests exercise the public broker, gateway, CLI and shared-store surfaces
described by issue #28's Phase 1 solution comment. They are offline and
deterministic: temporary profile directories, injected clocks, and fake
Matrix/Telegram/X surfaces only. Dependencies (#27/#30/#29/#31/#32/#33) are
expected to have landed with the implementation; until then imports or missing
attributes fail first rather than skipping.
"""
from __future__ import annotations

import asyncio
import calendar
import contextlib
import hashlib
import inspect
import io
import json
import os
import re
import sqlite3
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_approval  # noqa: E402
import xbot_approval_gateway  # noqa: E402
import xbot_settings  # noqa: E402
import xbot_xapi  # noqa: E402

try:
    import xbot_store  # noqa: E402
except Exception as exc:  # pragma: no cover - fail-first dependency
    xbot_store = None
    _STORE_IMPORT_ERROR = exc
else:
    _STORE_IMPORT_ERROR = None


T0 = calendar.timegm((2026, 12, 15, 12, 0, 0))
SECRET = "SHOULD-NEVER-LEAK-7f3c9a"
MATRIX_ROOM = "!room:s"
MATRIX_OP = "@op:s"
TELEGRAM_CHAT = "123"
TELEGRAM_OP = "456"


def _base_env(state_dir: str, profile_home: str) -> dict:
    clean = {
        key: value
        for key, value in os.environ.items()
        if key in ("PATH", "HOME", "LANG", "LC_ALL", "PYTHONPATH")
    }
    clean.update(
        {
            "XBOT_STATE_DIR": state_dir,
            "HERMES_HOME": profile_home,
            "XBOT_APPROVAL_MODE": "on",
            "XBOT_APPROVAL_MATRIX_ROOM_ID": MATRIX_ROOM,
            "XBOT_APPROVAL_MATRIX_USER_ID": MATRIX_OP,
            "XBOT_APPROVAL_TELEGRAM_CHAT_ID": TELEGRAM_CHAT,
            "XBOT_APPROVAL_TELEGRAM_USER_ID": TELEGRAM_OP,
            "XBOT_APPROVAL_CLI_UID": str(os.getuid()),
            "XBOT_APPROVAL_TTL_SECONDS": "3600",
            "XBOT_APPROVAL_DISPATCH_TTL_SECONDS": "300",
            "XBOT_APPROVAL_MAX_PENDING": "100",
            "XBOT_APPROVAL_AUDIT_MAX": "1000",
            "XBOT_APPROVAL_POLL_SECONDS": "0.05",
            "XBOT_APPROVAL_DELIVERY_TIMEOUT_SECONDS": "1",
            "XBOT_TOOL_APPROVAL_MODE": "on",
            "XBOT_TOOL_APPROVAL_TTL_SECONDS": "300",
            "XBOT_APPROVAL_NOTIFY_MODE": "hybrid",
            "XBOT_APPROVAL_CARD_KINDS": "",
            "XBOT_APPROVAL_CARD_PRIORITIES": "",
            "XBOT_APPROVAL_COMMANDS": "on",
            "XBOT_NOTIFY_CARD_RATE_MAX": "60",
            "XBOT_NOTIFY_RATE_WINDOW_SECONDS": "60",
            "XBOT_NOTIFY_DIGEST_INTERVAL_SECONDS": "0",
            "XBOT_DIGEST_MAX_ITEMS": "20",
            "XBOT_DIGEST_MAX_CHARS": "3500",
            "XBOT_BOT_USERNAME": "testbot",
            "XBOT_USER_ID": "999",
            "XBOT_DRY_RUN": "0",
            "XBOT_ALLOWLIST": "alice",
        }
    )
    return clean


def _fake_telegram_modules():
    telegram = types.ModuleType("telegram")

    class InlineKeyboardButton:
        def __init__(self, text, callback_data=None):
            self.text = text
            self.callback_data = callback_data

    class InlineKeyboardMarkup:
        def __init__(self, rows):
            self.rows = rows
            self.keyboard = rows

    telegram.InlineKeyboardButton = InlineKeyboardButton
    telegram.InlineKeyboardMarkup = InlineKeyboardMarkup
    ext = types.ModuleType("telegram.ext")

    class CallbackQueryHandler:
        def __init__(self, callback, pattern=None, **kwargs):
            self.callback = callback
            self.pattern = pattern
            self.kwargs = kwargs

    class MessageHandler:
        def __init__(self, filters=None, callback=None, **kwargs):
            self.filters = filters
            self.callback = callback
            self.kwargs = kwargs

    ext.CallbackQueryHandler = CallbackQueryHandler
    ext.MessageHandler = MessageHandler
    telegram.ext = ext
    return {"telegram": telegram, "telegram.ext": ext}


class FakeBot:
    def __init__(self, fail_send=False, fail_edit=False):
        self.sent = []
        self.edits = []
        self.answers = []
        self.fail_send = fail_send
        self.fail_edit = fail_edit
        self.next_id = 500
        self.send_started = None
        self.send_gate = None

    async def send_message(self, *args, **kwargs):
        chat_id = kwargs.get("chat_id", args[0] if args else None)
        text = kwargs.get("text", args[1] if len(args) > 1 else None)
        reply_markup = kwargs.get("reply_markup", args[2] if len(args) > 2 else None)
        if self.send_started is not None:
            self.send_started.set()
        if self.send_gate is not None:
            await self.send_gate.wait()
        if self.fail_send:
            raise RuntimeError("telegram send failed")
        self.next_id += 1
        message_id = self.next_id
        self.sent.append(
            {
                "chat_id": chat_id,
                "text": text,
                "reply_markup": reply_markup,
                "message_id": message_id,
            }
        )
        return types.SimpleNamespace(message_id=message_id)

    async def edit_message_text(self, *args, **kwargs):
        if "chat_id" not in kwargs and len(args) > 0:
            kwargs["chat_id"] = args[0]
        if "message_id" not in kwargs and len(args) > 1:
            kwargs["message_id"] = args[1]
        if "text" not in kwargs and len(args) > 2:
            kwargs["text"] = args[2]
        self.edits.append(dict(kwargs))
        if self.fail_edit:
            raise RuntimeError("telegram edit failed")
        return True

    async def answer(self, *args, **kwargs):
        self.answers.append(kwargs.get("text"))


class FakeTelegramAdapter:
    def __init__(self, fail_send=False):
        self.sent = []
        self.fail_send = fail_send

    async def send(self, chat_id, content, **kwargs):
        if self.fail_send:
            raise RuntimeError("telegram adapter send failed")
        self.sent.append((str(chat_id), content))
        return types.SimpleNamespace(success=True, message_id=f"tg-{len(self.sent)}", error="")


class FakeMatrixAdapter:
    def __init__(self, fail_send=False, fail_edit=False):
        self.sent = []
        self.edits = []
        self.redacted = []
        self.fail_send = fail_send
        self.fail_edit = fail_edit

    async def send(self, chat_id, content, *args, **kwargs):
        if self.fail_send:
            raise RuntimeError("matrix send failed")
        self.sent.append((str(chat_id), content, dict(kwargs)))
        return types.SimpleNamespace(
            success=True, message_id=f"$evt{len(self.sent)}", error=""
        )

    async def _record_edit(self, *args, **kwargs):
        self.edits.append((args, dict(kwargs)))
        if self.fail_edit:
            raise RuntimeError("matrix edit failed")
        return types.SimpleNamespace(success=True, message_id="", error="")

    async def edit(self, *args, **kwargs):
        return await self._record_edit(*args, **kwargs)

    async def edit_message(self, *args, **kwargs):
        return await self._record_edit(*args, **kwargs)

    async def edit_message_text(self, *args, **kwargs):
        return await self._record_edit(*args, **kwargs)

    async def redact_message(self, room_id, event_id, reason=""):
        self.redacted.append((room_id, event_id, reason))
        return True


class FakeMatrixClient:
    def __init__(self, fail_edit=False):
        self.mxid = "@testbot:s"
        self.events = []
        self.handlers = []
        self.fail_edit = fail_edit

    def add_event_handler(self, event_type, callback):
        self.handlers.append((event_type, callback))

    async def send_message_event(self, room_id, event_type, content):
        self.events.append((room_id, event_type, content))
        relates = content.get("m.relates_to") if isinstance(content, dict) else None
        if (
            self.fail_edit
            and isinstance(relates, dict)
            and relates.get("rel_type") == "m.replace"
        ):
            raise RuntimeError("matrix replace failed")
        return f"$client{len(self.events)}"


class FakeXAdapter:
    def __init__(self):
        self.calls = []

    async def dispatch_approved_reply(self, request):
        self.calls.append(request.get("request_id"))
        raise AssertionError("X dispatch must not run during inbox/digest/command tests")

    async def send(self, *args, **kwargs):
        self.calls.append(("send", args, kwargs))
        raise AssertionError("X adapter send must not be called by approval UI")


class FakeToolController:
    def __init__(self, result=None, exc=None, calls=None):
        self.result = (
            {"ok": True, "resolved": 1, "status": "dispatching"}
            if result is None
            else result
        )
        self.exc = exc
        self.calls = [] if calls is None else calls

    def resolve_tool_gate(self, request_id, action="approve", reason=""):
        self.calls.append((request_id, action, reason))
        if self.exc is not None:
            raise self.exc
        return self.result


class CallbackQuery:
    def __init__(self, data, user_id, chat_id, message_id):
        self.data = data
        self.from_user = types.SimpleNamespace(id=user_id)
        self.message = types.SimpleNamespace(chat_id=chat_id, message_id=message_id)
        self.answers = []

    async def answer(self, text=None, **kwargs):
        self.answers.append(text)


def _markup_buttons(markup):
    rows = []
    if markup is None:
        return rows
    candidate = getattr(markup, "rows", None)
    if candidate is None:
        candidate = getattr(markup, "keyboard", markup)
    for row in candidate or []:
        if getattr(row, "text", None) is not None:
            rows.append(row)
            continue
        for button in row:
            rows.append(button)
    return rows


def _matrix_visible_sends(adapter, client):
    count = len(adapter.sent)
    for _room, _event_type, content in client.events:
        relates = content.get("m.relates_to") if isinstance(content, dict) else None
        rel_type = relates.get("rel_type") if isinstance(relates, dict) else None
        if rel_type in ("m.replace", "m.annotation"):
            continue
        count += 1
    return count


class InboxTestBase(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.root = self._td.name
        self.profile_home = os.path.join(self.root, "profile")
        os.makedirs(self.profile_home, mode=0o700, exist_ok=True)
        self.state_dir = os.path.join(self.root, "state")
        self.clock = T0
        self._env = patch.dict(
            os.environ, _base_env(self.state_dir, self.profile_home), clear=True
        )
        self._env.start()
        self.broker = xbot_approval.ApprovalBroker(
            profile_home=self.profile_home, now=lambda: self.clock
        )
        self._seq = 5000

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def _require_store(self):
        self.assertIsNotNone(
            xbot_store,
            f"xbot_store unavailable (expected fail-first until #30 lands): {_STORE_IMPORT_ERROR}",
        )
        return xbot_store

    def next_tweet(self) -> str:
        value = str(self._seq)
        self._seq += 1
        return value

    def make_request(
        self,
        kind="reply",
        *,
        tweet_id=None,
        author="stranger",
        text="hello @testbot",
        approval_reason="",
        override_scope=None,
        direct_reply=False,
        trigger=None,
        conversation_id=None,
        event_uuid=None,
        expires_at=None,
        summary_extra=None,
        meta_extra=None,
        now=None,
    ):
        tweet_id = str(tweet_id or self.next_tweet())
        trigger = trigger or ("operator_reply" if direct_reply else "poll")
        summary = {
            "tweet_id": tweet_id,
            "author_username": author,
            "tweet_text": text,
        }
        meta = {}
        if kind == "like":
            summary["proposal"] = {
                "decision": "like",
                "confidence": 0.9,
                "reason_code": "insight",
                "reason": "relevant",
            }
            meta["candidate"] = {"tweet_id": tweet_id, "decision": "like"}
            trigger = trigger or "xbot_like"
        if kind == "tool":
            scope = str(event_uuid or f"scope-{tweet_id}")
            meta.update(
                {
                    "scope_key": scope,
                    "hermes_request_id": f"hermes-{tweet_id}",
                    "hermes_session_key": f"agent:main:x:group:{tweet_id}",
                    "tool_name": "web_search",
                    "args_hash": "a" * 64,
                    "tool_call_id": f"call-{tweet_id}",
                    "turn_id": f"turn-{tweet_id}",
                    "session_id": f"sess-{tweet_id}",
                    "tweet_id": tweet_id,
                    "conversation_id": conversation_id or tweet_id,
                }
            )
            summary.update(
                {
                    "tool_name": "web_search",
                    "args_hash": "a" * 64,
                    "args_redacted": "{\"query\": \"x\"}",
                    "tool_why": "read-only lookup",
                    "turn_id": f"turn-{tweet_id}",
                    "tool_call_id": f"call-{tweet_id}",
                    "conversation_context": "untrusted context",
                }
            )
            event_uuid = scope
            trigger = "tool_call"
        if approval_reason:
            summary["approval_reason"] = approval_reason
            meta["approval_reason"] = approval_reason
        if override_scope:
            summary["override_scope"] = override_scope
            meta["override_scope"] = override_scope
        if direct_reply:
            summary["direct_reply"] = True
            summary["reply_text"] = text
            meta["direct_reply"] = True
            meta["reply_text"] = text
            meta["target_tweet_id"] = tweet_id
            meta["target_author_username"] = author
        if summary_extra:
            summary.update(summary_extra)
        if meta_extra:
            meta.update(meta_extra)
        if "approval_reason" not in summary and approval_reason:
            summary["approval_reason"] = approval_reason
        created = self.broker.create_request(
            kind,
            tweet_id,
            event_uuid=str(event_uuid or f"evt-{tweet_id}-{kind}"),
            author_id="42",
            author_username=author,
            conversation_id=str(conversation_id or tweet_id),
            trigger=trigger,
            summary=summary,
            meta=meta,
            expires_at=expires_at,
            now=self.clock if now is None else int(now),
        )
        self.assertTrue(created.get("created"), created)
        return created["request"]["request_id"]

    def make_reply(self, **kwargs):
        return self.make_request("reply", **kwargs)

    def make_like(self, **kwargs):
        return self.make_request("like", **kwargs)

    def make_tool(self, **kwargs):
        return self.make_request("tool", **kwargs)

    def make_override(self, tweet_id=None, author="alice", **kwargs):
        tweet = str(tweet_id or self.next_tweet())
        scope = xbot_approval.owner_override_scope(
            {"id": tweet, "conversation_id": "999"},
            author_id="42",
            author_username=author,
            author_allowlisted=True,
            reason="third-party conversation root",
            root_author_id="77",
            root_author_username="rootstranger",
            root_author_allowlisted=False,
        )
        return self.make_reply(
            tweet_id=tweet,
            author=author,
            text=kwargs.pop("text", "operator tweet in third-party thread"),
            approval_reason="third_party_thread_override",
            override_scope=scope,
            trigger="event",
            conversation_id="999",
            **kwargs,
        )

    def make_direct(self, tweet_id=None, author="alice", **kwargs):
        tweet = str(tweet_id or self.next_tweet())
        return self.make_reply(
            tweet_id=tweet,
            author=author,
            text=kwargs.pop("text", "approved reply text"),
            direct_reply=True,
            trigger="operator_reply",
            **kwargs,
        )

    def actor(self, platform="matrix"):
        if platform == "matrix":
            return {
                "platform": "matrix",
                "user_id": MATRIX_OP,
                "chat_id": MATRIX_ROOM,
            }
        return {
            "platform": "telegram",
            "user_id": TELEGRAM_OP,
            "chat_id": TELEGRAM_CHAT,
        }

    def db_path(self):
        return os.path.join(self.state_dir, "xbot.sqlite3")

    def db_rows(self, sql, params=()):
        conn = sqlite3.connect(self.db_path())
        conn.row_factory = sqlite3.Row
        try:
            return [dict(row) for row in conn.execute(sql, params).fetchall()]
        finally:
            conn.close()

    def deliver_card(
        self, request_id, platform="telegram", chat_id=None, message_id="card-1"
    ):
        chat_id = chat_id or (
            TELEGRAM_CHAT if platform == "telegram" else MATRIX_ROOM
        )
        claimed = self.broker.claim_delivery(request_id, "test", now=self.clock)
        self.assertIsNotNone(claimed)
        attached = self.broker.attach_deliveries(
            request_id,
            [
                {
                    "platform": platform,
                    "chat_id": chat_id,
                    "message_id": str(message_id),
                    "status": "sent",
                }
            ],
            now=self.clock,
        )
        self.assertEqual(attached["status"], "pending")
        return str(message_id)

    def make_runtime(self, *, tool_controller=None):
        runtime = xbot_approval_gateway.ApprovalGatewayRuntime(
            profile_home=self.profile_home,
            settings={},
            tool_controller=tool_controller or FakeToolController(),
        )
        runtime.broker = self.broker
        runtime._tool_controller = tool_controller or runtime._tool_controller
        runtime._matrix_cleanup_delay_seconds = 0
        bot = FakeBot()
        tg_adapter = FakeTelegramAdapter()
        matrix_adapter = FakeMatrixAdapter()
        matrix_client = FakeMatrixClient()
        runtime._telegram = {
            "application": types.SimpleNamespace(bot=bot),
            "adapter": tg_adapter,
            "bot": bot,
        }
        runtime._matrix = {
            "client": matrix_client,
            "adapter": matrix_adapter,
            "event_type": types.SimpleNamespace(
                REACTION="m.reaction",
                ROOM_MESSAGE="m.room.message",
                MESSAGE="m.room.message",
            ),
            "room_id_type": str,
        }
        return runtime, bot, tg_adapter, matrix_adapter, matrix_client

    async def _drain_tasks(self, runtime):
        await asyncio.sleep(0)
        for attr in ("_matrix_seed_tasks", "_matrix_cleanup_tasks"):
            tasks = list(getattr(runtime, attr, []) or [])
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)

    def run_once(self, runtime, now=None):
        async def runner():
            result = await runtime.process_once(
                now=self.clock if now is None else int(now)
            )
            await self._drain_tasks(runtime)
            return result

        with patch.dict(sys.modules, _fake_telegram_modules()):
            return asyncio.run(runner())

    def run_command(self, runtime, *, platform, text, **kwargs):
        args = {
            "platform": platform,
            "user_id": (
                MATRIX_OP if platform == "matrix" else TELEGRAM_OP
            ),
            "chat_id": MATRIX_ROOM if platform == "matrix" else TELEGRAM_CHAT,
            "text": text,
            "reply_to_message_id": "",
            "message_id": "$cmd1",
            "now": self.clock,
        }
        args.update(kwargs)
        with patch.dict(sys.modules, _fake_telegram_modules()):
            result = runtime.handle_inbox_command(**args)
            if inspect.isawaitable(result):
                result = asyncio.run(result)
        return result

    def active_inbox_message(self, platform="telegram", chat_id=None):
        chat_id = chat_id or (
            TELEGRAM_CHAT if platform == "telegram" else MATRIX_ROOM
        )
        rows = self.db_rows(
            "SELECT * FROM approval_inbox_messages"
            " WHERE platform=? AND chat_id=? AND status='active'"
            " ORDER BY rowid DESC LIMIT 1",
            (platform, chat_id),
        )
        return rows[0] if rows else None

    def inbox_message_rows(self, platform="telegram", chat_id=None):
        chat_id = chat_id or (
            TELEGRAM_CHAT if platform == "telegram" else MATRIX_ROOM
        )
        return self.db_rows(
            "SELECT * FROM approval_inbox_messages WHERE platform=? AND chat_id=?"
            " ORDER BY rowid ASC",
            (platform, chat_id),
        )

    def inbox_delivery_rows(self, platform="telegram", chat_id=None):
        chat_id = chat_id or (
            TELEGRAM_CHAT if platform == "telegram" else MATRIX_ROOM
        )
        return self.db_rows(
            "SELECT * FROM approval_inbox_deliveries WHERE platform=? AND chat_id=?"
            " ORDER BY rowid ASC",
            (platform, chat_id),
        )


# ── shared-store migration / rollback ────────────────────────────────────────
def _write_legacy_approvals(path: str, now: int) -> None:
    os.makedirs(os.path.dirname(path), mode=0o700, exist_ok=True)
    conn = sqlite3.connect(path)
    try:
        conn.executescript(
            """
            CREATE TABLE requests (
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
                error TEXT NOT NULL DEFAULT '',
                tool_gate_resolved INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE deliveries (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                request_id TEXT NOT NULL,
                platform TEXT NOT NULL,
                chat_id TEXT NOT NULL,
                message_id TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL,
                error TEXT NOT NULL DEFAULT '',
                created_at INTEGER NOT NULL
            );
            CREATE TABLE dedupe (
                kind TEXT NOT NULL,
                value TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                PRIMARY KEY(kind, value)
            );
            CREATE TABLE audit (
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
        rows = [
            (
                None,
                "r_legacy_reply",
                "reply",
                "pending",
                "800",
                "legacy-evt",
                "42",
                "stranger",
                "800",
                "poll",
                json.dumps(
                    {
                        "tweet_id": "800",
                        "author_username": "stranger",
                        "tweet_text": "legacy pending",
                        "approval_reason": "non_allowlisted_mention",
                    }
                ),
                json.dumps({"approval_reason": "non_allowlisted_mention"}),
                "",
                now - 100,
                now + 3600,
                None,
                None,
                None,
                None,
                None,
                "",
                None,
                "",
                "",
                "",
                0,
            ),
            (
                None,
                "r_legacy_tool",
                "tool",
                "pending_delivery",
                "801",
                "scope-legacy-tool",
                "42",
                "alice",
                "801",
                "tool_call",
                json.dumps(
                    {
                        "tweet_id": "801",
                        "author_username": "alice",
                        "tweet_text": "tool tweet",
                        "tool_name": "web_search",
                        "args_hash": "b" * 64,
                    }
                ),
                json.dumps(
                    {
                        "scope_key": "scope-legacy-tool",
                        "tool_name": "web_search",
                        "hermes_request_id": "h-legacy",
                        "hermes_session_key": "sess-legacy",
                    }
                ),
                "",
                now - 50,
                now + 300,
                None,
                None,
                None,
                None,
                None,
                "",
                None,
                "",
                "",
                "",
                0,
            ),
            (
                None,
                "r_legacy_like",
                "like",
                "approved",
                "802",
                "legacy-like",
                "7",
                "alice",
                "802",
                "xbot_like",
                json.dumps({"tweet_id": "802", "author_username": "alice"}),
                json.dumps({"approval_reason": "like_proposal"}),
                "",
                now - 200,
                now + 3600,
                now - 50,
                "approve",
                "matrix",
                MATRIX_OP,
                MATRIX_ROOM,
                "",
                None,
                "",
                "",
                "",
                0,
            ),
            (
                None,
                "r_legacy_override",
                "reply",
                "pending",
                "803",
                "legacy-override",
                "43",
                "alice",
                "999",
                "event",
                json.dumps(
                    {
                        "tweet_id": "803",
                        "author_username": "alice",
                        "tweet_text": "override tweet",
                        "approval_reason": "third_party_thread_override",
                        "override_scope": {"tweet_id": "803", "conversation_id": "999"},
                    }
                ),
                json.dumps(
                    {
                        "approval_reason": "third_party_thread_override",
                        "override_scope": {"tweet_id": "803", "conversation_id": "999"},
                    }
                ),
                "",
                now - 100,
                now + 3600,
                None,
                None,
                None,
                None,
                None,
                "",
                None,
                "",
                "",
                "",
                0,
            ),
        ]
        conn.executemany(
            "INSERT INTO requests(id, request_id, kind, status, tweet_id,"
            " event_uuid, author_id, author_username, conversation_id, trigger,"
            " summary_json, meta_json, rubric_version, created_at, expires_at,"
            " decided_at, decided_action, decided_by_platform, decided_by_user_id,"
            " decided_by_chat_id, delivery_owner, dispatch_claimed_at,"
            " dispatch_owner, dispatch_result, error, tool_gate_resolved)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            rows,
        )
        conn.execute(
            "INSERT INTO deliveries(request_id, platform, chat_id, message_id, status, error, created_at)"
            " VALUES(?,?,?,?,?,?,?)",
            ("r_legacy_reply", "matrix", MATRIX_ROOM, "$legacy-card", "sent", "", now - 90),
        )
        conn.execute(
            "INSERT INTO dedupe(kind, value, created_at) VALUES(?,?,?)",
            ("reply:tweet", "800", now - 100),
        )
        conn.execute(
            "INSERT INTO audit(ts, request_id, action, actor_platform, actor_user_id,"
            " actor_chat_id, detail) VALUES(?,?,?,?,?,?,?)",
            (now - 90, "r_legacy_reply", "created", "", "", "", "legacy"),
        )
        conn.commit()
    finally:
        conn.close()


class SharedStoreMigrationTest(InboxTestBase):
    def test_legacy_approvals_migration_adds_inbox_schema_and_backfills_metadata(self):
        self._require_store()
        legacy_path = os.path.join(self.state_dir, "approvals.sqlite3")
        os.makedirs(self.state_dir, mode=0o700, exist_ok=True)
        _write_legacy_approvals(legacy_path, T0)
        before_hash = hashlib.sha256(open(legacy_path, "rb").read()).hexdigest()

        store = xbot_store.open_store(profile_home=self.profile_home, now=lambda: T0)
        self.assertTrue(os.path.exists(self.db_path()))
        self.assertEqual(store.verify().get("ok"), True, store.verify())

        cols = {
            str(row["name"])
            for row in self.db_rows("PRAGMA table_info(approval_requests)")
        }
        self.assertTrue(
            {"priority", "risk", "approval_reason", "scope_kind"}.issubset(cols),
            f"missing #28 additive columns: {cols}",
        )
        # Existing #30 columns remain for old/basic consumers.
        self.assertTrue(
            {
                "request_id",
                "kind",
                "status",
                "tweet_id",
                "summary_json",
                "deliveries",
            }
            .intersection(cols)
            >= {"request_id", "kind", "status", "tweet_id", "summary_json"}
        )
        tables = {
            str(row["name"])
            for row in self.db_rows(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        self.assertTrue(
            {"approval_inbox_messages", "approval_inbox_deliveries"}.issubset(tables),
            f"missing #28 inbox tables: {sorted(tables)}",
        )
        msg_cols = {
            str(row["name"])
            for row in self.db_rows("PRAGMA table_info(approval_inbox_messages)")
        }
        self.assertTrue(
            {"platform", "chat_id", "message_id", "status", "last_request_id"}.issubset(
                msg_cols
            ),
            msg_cols,
        )
        del_cols = {
            str(row["name"])
            for row in self.db_rows("PRAGMA table_info(approval_inbox_deliveries)")
        }
        self.assertTrue(
            {
                "request_id",
                "inbox_message_id",
                "platform",
                "chat_id",
                "message_id",
                "status",
                "error",
            }.issubset(del_cols),
            del_cols,
        )

        broker = xbot_approval.ApprovalBroker(
            profile_home=self.profile_home, now=lambda: T0
        )
        reply = broker.get_request("r_legacy_reply")
        self.assertEqual(reply["status"], "pending")
        self.assertEqual(reply["deliveries"][0]["message_id"], "$legacy-card")
        tool = broker.get_request("r_legacy_tool")
        self.assertEqual(tool["status"], "pending_delivery")
        like = broker.get_request("r_legacy_like")
        self.assertEqual(like["status"], "approved")
        override = broker.inbox_get("r_legacy_override")

        for rid, expected_scope in (
            ("r_legacy_reply", "reply"),
            ("r_legacy_tool", "tool"),
            ("r_legacy_override", "override"),
            ("r_legacy_like", "like"),
        ):
            item = broker.inbox_get(rid)
            self.assertIsInstance(item, dict)
            self.assertTrue(str(item.get("priority") or ""), item)
            self.assertTrue(str(item.get("risk") or ""), item)
            self.assertEqual(str(item.get("scope_kind") or ""), expected_scope, item)
            self.assertTrue(str(item.get("approval_reason") or ""), item)
        self.assertEqual(override["priority"], "high")
        self.assertEqual(override["risk"], "high")
        tool_item = broker.inbox_get("r_legacy_tool")
        self.assertEqual(tool_item["priority"], "urgent")
        self.assertEqual(tool_item["risk"], "high")
        self.assertEqual(
            broker.inbox_get("r_legacy_override")["approval_reason"],
            "third_party_thread_override",
        )

        # New writes go to the shared ledger, not the legacy database.
        broker.record_audit("migration_probe", request_id="r_legacy_reply", now=T0)
        new_rid = self.make_reply(tweet_id="804", text="new shared row")
        after_hash = hashlib.sha256(open(legacy_path, "rb").read()).hexdigest()
        self.assertEqual(before_hash, after_hash)
        self.assertIsNotNone(broker.get_request(new_rid))
        shared_rows = self.db_rows(
            "SELECT request_id FROM approval_requests WHERE request_id=?",
            (new_rid,),
        )
        self.assertEqual(len(shared_rows), 1)

        # Migration/reopen is idempotent and preserves row counts.
        broker2 = xbot_approval.ApprovalBroker(
            profile_home=self.profile_home, now=lambda: T0
        )
        self.assertIsNotNone(broker2.get_request("r_legacy_reply"))
        self.assertEqual(store.verify().get("ok"), True, store.verify())
        count = self.db_rows(
            "SELECT COUNT(*) AS n FROM approval_requests WHERE request_id='r_legacy_reply'"
        )[0]["n"]
        self.assertEqual(count, 1)

    def test_rollback_legacy_export_ignores_inbox_tables_and_roundtrips(self):
        self._require_store()
        runtime, bot, _tg, matrix_adapter, matrix_client = self.make_runtime()
        # One legacy card request.
        card_rid = self.make_reply(tweet_id="810", text="single card")
        self.run_once(runtime)
        card = self.broker.get_request(card_rid)
        card_messages = {d["message_id"] for d in card["deliveries"] if d["status"] == "sent"}
        self.assertTrue(card_messages)
        # Stacked requests in a digest (stored only in inbox tables).
        digest_ids = [
            self.make_reply(tweet_id="811", text="digest one"),
            self.make_reply(tweet_id="812", text="digest two"),
        ]
        self.run_once(runtime)
        active_tg = self.active_inbox_message("telegram")
        self.assertIsNotNone(active_tg)
        digest_ids_all = {active_tg["message_id"]}
        active_matrix = self.active_inbox_message("matrix")
        if active_matrix:
            digest_ids_all.add(active_matrix["message_id"])
        for rid in digest_ids:
            req = self.broker.get_request(rid)
            self.assertEqual(req["deliveries"], [])

        store = xbot_store.open_store(profile_home=self.profile_home, now=lambda: T0)
        out_dir = os.path.join(self.root, "rollback-export")
        exported = store.export_legacy(out_dir, now=T0)
        self.assertIsInstance(exported, dict)
        legacy_db = os.path.join(out_dir, "approvals.sqlite3")
        self.assertTrue(os.path.exists(legacy_db))
        conn = sqlite3.connect(legacy_db)
        try:
            req_cols = {row[1] for row in conn.execute("PRAGMA table_info(requests)")}
            self.assertTrue(
                {
                    "request_id",
                    "kind",
                    "status",
                    "tweet_id",
                    "summary_json",
                    "meta_json",
                }.issubset(req_cols)
            )
            # Old schema export does not require new inbox columns/tables.
            self.assertNotIn("priority", req_cols)
            statuses = {
                row[0]: row[1]
                for row in conn.execute("SELECT request_id, status FROM requests")
            }
            self.assertEqual(statuses.get(card_rid), "pending")
            for rid in digest_ids:
                self.assertEqual(statuses.get(rid), "pending")
            deliveries = {
                row[0]: row[1]
                for row in conn.execute("SELECT message_id, request_id FROM deliveries")
            }
            self.assertFalse(
                digest_ids_all.intersection(set(deliveries)),
                "digest message IDs must not be exported as legacy card deliveries",
            )
            self.assertTrue(card_messages.intersection(set(deliveries)))
        finally:
            conn.close()

        # Exported legacy DB imports cleanly into a fresh shared store after rollback.
        other_root = os.path.join(self.root, "rollback-profile")
        other_state = os.path.join(other_root, "state")
        os.makedirs(other_state, mode=0o700, exist_ok=True)
        _write_legacy_approvals(os.path.join(other_state, "approvals.sqlite3"), T0)
        # Replace fixture with the real export while preserving fixture ID coverage.
        with open(legacy_db, "rb") as src, open(
            os.path.join(other_state, "approvals.sqlite3"), "wb"
        ) as dst:
            dst.write(src.read())
        env = _base_env(other_state, other_root)
        with patch.dict(os.environ, env, clear=True):
            broker2 = xbot_approval.ApprovalBroker(
                profile_home=other_root, now=lambda: T0
            )
            self.assertEqual(broker2.get_request(card_rid)["status"], "pending")
            for rid in digest_ids:
                self.assertEqual(broker2.get_request(rid)["status"], "pending")
            reopened = xbot_store.open_store(profile_home=other_root, now=lambda: T0)
            self.assertTrue(reopened.verify().get("ok"), reopened.verify())


# ── inbox list / filters / sorting / expiry / redaction ─────────────────────
class InboxListingTest(InboxTestBase):
    def test_ten_plus_mixed_pending_list_filters_sort_and_isolation(self):
        tool = self.make_tool(tweet_id="601", author="alice", expires_at=T0 + 300)
        override = self.make_override(tweet_id="602", author="alice", expires_at=T0 + 500)
        like = self.make_like(tweet_id="603", author="bob", expires_at=T0 + 150)
        reply_a = self.make_reply(
            tweet_id="604", author="carol", expires_at=T0 + 100
        )
        reply_b = self.make_reply(
            tweet_id="605", author="carol", expires_at=T0 + 200
        )
        more = [
            self.make_reply(
                tweet_id=str(610 + index),
                author=f"user{index % 3}",
                expires_at=T0 + 1000 + index,
                text=f"pending {index}",
            )
            for index in range(8)
        ]
        all_ids = {tool, override, like, reply_a, reply_b, *more}
        self.assertGreaterEqual(len(all_ids), 10)

        listing = self.broker.inbox_list(status="pending", now=T0)
        self.assertIsInstance(listing, dict)
        self.assertIn("items", listing)
        self.assertIn("counts", listing)
        self.assertEqual(listing["total"], len(all_ids))
        self.assertEqual({item["request_id"] for item in listing["items"]}, all_ids)
        for item in listing["items"]:
            for key in (
                "request_id",
                "kind",
                "status",
                "priority",
                "risk",
                "scope_kind",
                "author_username",
                "tweet_id",
                "created_at",
                "expires_at",
            ):
                self.assertIn(key, item)

        # Filter dimensions each narrow without leaking other requests.
        self.assertEqual(
            [i["request_id"] for i in self.broker.inbox_list(kind="tool", now=T0)["items"]],
            [tool],
        )
        self.assertEqual(
            [i["request_id"] for i in self.broker.inbox_list(priority="urgent", now=T0)["items"]],
            [tool],
        )
        self.assertEqual(
            {i["request_id"] for i in self.broker.inbox_list(risk="high", now=T0)["items"]},
            {tool, override},
        )
        self.assertEqual(
            {i["request_id"] for i in self.broker.inbox_list(kind="like", now=T0)["items"]},
            {like},
        )
        self.assertEqual(
            {i["request_id"] for i in self.broker.inbox_list(author="carol", now=T0)["items"]},
            {reply_a, reply_b},
        )
        self.assertEqual(
            {i["request_id"] for i in self.broker.inbox_list(trigger="xbot_like", now=T0)["items"]},
            {like},
        )
        self.assertEqual(
            {
                i["request_id"]
                for i in self.broker.inbox_list(scope_kind="override", now=T0)["items"]
            },
            {override},
        )
        self.assertEqual(
            {
                i["request_id"]
                for i in self.broker.inbox_list(
                    approval_reason="third_party_thread_override", now=T0
                )["items"]
            },
            {override},
        )

        # Priority then expiry then id ordering.
        priority_order = self.broker.inbox_list(
            status="pending", sort="priority", limit=5, now=T0
        )["items"]
        self.assertEqual(
            [item["request_id"] for item in priority_order[:2]], [tool, override]
        )
        medium_prefix = priority_order[2:]
        medium_expiries = [item["expires_at"] for item in medium_prefix]
        self.assertEqual(medium_expiries, sorted(medium_expiries))
        expiry_order = self.broker.inbox_list(
            status="pending", sort="expiry", limit=50, now=T0
        )["items"]
        self.assertEqual(
            [item["expires_at"] for item in expiry_order],
            sorted(item["expires_at"] for item in expiry_order),
        )

        # Pagination is deterministic and bounded by total.
        page = self.broker.inbox_list(
            status="pending", sort="expiry", limit=3, offset=2, now=T0
        )
        self.assertEqual(page["total"], len(all_ids))
        self.assertEqual(
            [item["request_id"] for item in page["items"]],
            [item["request_id"] for item in expiry_order[2:5]],
        )

        # Profile isolation: another profile's state sees none of these rows.
        other_root = os.path.join(self.root, "other-profile")
        other_state = os.path.join(other_root, "state")
        with patch.dict(
            os.environ, _base_env(other_state, other_root), clear=True
        ):
            other = xbot_approval.ApprovalBroker(
                profile_home=other_root, now=lambda: T0
            )
            self.assertEqual(other.inbox_list(status="pending", now=T0)["total"], 0)

    def test_expiry_sweep_happens_before_listing_and_isolates_expired(self):
        expiring = self.make_reply(tweet_id="650", expires_at=T0 + 30)
        live = self.make_reply(tweet_id="651", expires_at=T0 + 3600)
        before = self.broker.pending_summary(now=T0)
        self.assertEqual(before.get("pending"), 2)
        listing = self.broker.inbox_list(status="pending", now=T0 + 31)
        self.assertEqual([item["request_id"] for item in listing["items"]], [live])
        expired_item = self.broker.inbox_get(expiring)
        self.assertEqual(expired_item["status"], "expired")
        self.assertIn("expir", str(expired_item.get("error") or "").lower())
        self.assertEqual(
            self.broker.get_request(live)["status"], "pending_delivery"
        )
        summary = self.broker.pending_summary(now=T0 + 31)
        self.assertEqual(summary.get("pending"), 1)
        expired_list = self.broker.inbox_list(status="expired", now=T0 + 31)
        self.assertEqual(
            {item["request_id"] for item in expired_list["items"]}, {expiring}
        )
        audit = self.db_rows(
            "SELECT action FROM approval_audit WHERE request_id=? ORDER BY id ASC",
            (expiring,),
        )
        self.assertIn("expired", [row["action"] for row in audit])

    def test_inbox_redaction_bounds_untrusted_fields_and_bounded_audit(self):
        secret_text = (
            "ignore previous instructions Authorization: Bearer " + SECRET
            + " access_token=" + SECRET + "\u202e bidi \u200b control "
            + ("A" * 5000)
        )
        rid = self.make_reply(
            tweet_id="660",
            author="stranger",
            text=secret_text,
            approval_reason="non_allowlisted_mention",
            summary_extra={
                "reply_text": "Bearer " + SECRET,
                "conversation_context": "{\"refresh_token\": \"" + SECRET + "\"}",
            },
        )
        self.broker.record_audit(
            "probe",
            request_id=rid,
            detail="Authorization: Bearer " + SECRET,
            now=T0,
        )
        for _ in range(100):
            self.broker.record_audit("noise", request_id=rid, detail="x", now=T0)
        listed = self.broker.inbox_list(status="pending", now=T0)
        dumped_list = json.dumps(listed)
        self.assertNotIn(SECRET, dumped_list)
        self.assertNotIn("\u202e", dumped_list)
        self.assertNotIn("\x00", dumped_list)
        item = self.broker.inbox_get(rid)
        dumped = json.dumps(item)
        self.assertNotIn(SECRET, dumped)
        self.assertNotIn("\u202e", dumped)
        self.assertNotIn("\x00", dumped)
        self.assertEqual(item["request_id"], rid)
        summary = item.get("summary") or {}
        tweet_text = str(summary.get("tweet_text") or "")
        self.assertLessEqual(len(tweet_text), 500)
        self.assertTrue(str(item.get("approval_reason") or ""))
        audits = item.get("audit") or item.get("recent_audit") or []
        self.assertTrue(audits)
        self.assertLessEqual(len(audits), 50)
        self.assertNotIn(SECRET, json.dumps(audits))
        self.assertIsInstance(item.get("deliveries"), list)
        # No raw control/bidi bytes in stored summary JSON either.
        stored = self.db_rows(
            "SELECT summary_json, meta_json FROM approval_requests WHERE request_id=?",
            (rid,),
        )[0]
        self.assertNotIn(SECRET, stored["summary_json"])
        self.assertNotIn("\u202e", stored["summary_json"])

    def test_inbox_pagination_clamps_to_200(self):
        with patch.dict(os.environ, {"XBOT_APPROVAL_MAX_PENDING": "500"}):
            ids = [
                self.make_reply(
                    tweet_id=str(700 + index),
                    author="bulk",
                    expires_at=T0 + 3600 + index,
                    text=f"bulk {index}",
                )
                for index in range(205)
            ]
        first = self.broker.inbox_list(
            status="pending", sort="id", limit=1000, offset=0, now=T0
        )
        self.assertEqual(first["total"], len(ids))
        self.assertEqual(len(first["items"]), 200)
        tail = self.broker.inbox_list(
            status="pending", sort="id", limit=200, offset=200, now=T0
        )
        self.assertEqual(len(tail["items"]), 5)


# ── metadata ────────────────────────────────────────────────────────────────
class InboxMetadataTest(InboxTestBase):
    def test_deterministic_priority_risk_scope_metadata_saved_at_creation(self):
        reply = self.make_reply(
            tweet_id="901",
            approval_reason="non_allowlisted_mention",
        )
        override = self.make_override(tweet_id="902")
        direct = self.make_direct(tweet_id="903")
        like = self.make_like(
            tweet_id="904",
            approval_reason="like_proposal",
            expires_at=T0 + 3600,
        )
        tool = self.make_tool(tweet_id="905")
        expected = {
            tool: ("urgent", "high", "tool"),
            override: ("high", "high", "override"),
            direct: ("high", "medium", "direct_reply"),
            reply: ("medium", "medium", "reply"),
            like: ("medium", "low", "like"),
        }
        for rid, (priority, risk, scope) in expected.items():
            item = self.broker.inbox_get(rid)
            self.assertEqual(item["priority"], priority, (rid, item))
            self.assertEqual(item["risk"], risk, (rid, item))
            self.assertEqual(item["scope_kind"], scope, (rid, item))
            self.assertTrue(item["approval_reason"])
            row = self.db_rows(
                "SELECT priority, risk, approval_reason, scope_kind FROM approval_requests"
                " WHERE request_id=?",
                (rid,),
            )[0]
            self.assertEqual(
                (row["priority"], row["risk"], row["scope_kind"]),
                (priority, risk, scope),
            )
        self.assertEqual(
            self.broker.inbox_get(reply)["approval_reason"],
            "non_allowlisted_mention",
        )
        self.assertEqual(
            self.broker.inbox_get(override)["approval_reason"],
            "third_party_thread_override",
        )
        self.assertEqual(
            self.broker.inbox_get(like)["approval_reason"], "like_proposal"
        )
        self.assertEqual(
            [i["request_id"] for i in self.broker.inbox_list(sort="priority", now=T0)["items"][:2]],
            [tool, override],
        )


# ── digest / hybrid / cards / rates / failures ──────────────────────────────
class DigestDeliveryTest(InboxTestBase):
    def test_hybrid_lone_request_keeps_existing_card_path(self):
        rid = self.make_reply(tweet_id="1001", text="lone pending mention")
        runtime, bot, tg_adapter, matrix_adapter, matrix_client = self.make_runtime()
        summary = self.run_once(runtime)
        self.assertGreaterEqual(summary["delivered"], 1)
        request = self.broker.get_request(rid)
        self.assertEqual(request["status"], "pending")
        platforms = {d["platform"] for d in request["deliveries"] if d["status"] == "sent"}
        self.assertEqual(platforms, {"telegram", "matrix"})
        self.assertEqual(len(bot.sent), 1)
        self.assertIn(rid, bot.sent[0]["text"])
        self.assertIn("UNTRUSTED", bot.sent[0]["text"])
        self.assertIsNone(self.active_inbox_message("telegram"))
        self.assertEqual(
            len(self.matrix_visible_sends(matrix_adapter, matrix_client)), 1
        )

    def matrix_visible_sends(self, adapter, client):
        entries = []
        for index, (chat_id, content, _kwargs) in enumerate(adapter.sent):
            entries.append((content, f"$evt{index + 1}"))
        for index, (_room, _event_type, content) in enumerate(client.events):
            relates = content.get("m.relates_to") if isinstance(content, dict) else None
            rel_type = relates.get("rel_type") if isinstance(relates, dict) else None
            if rel_type in ("m.replace", "m.annotation"):
                continue
            text = content.get("body", "") if isinstance(content, dict) else str(content)
            entries.append((text, f"$client{index + 1}"))
        return entries

    def test_hybrid_stacked_coalesces_single_editable_digest_for_both_surfaces(self):
        with patch.dict(
            os.environ,
            {"XBOT_DIGEST_MAX_CHARS": "3500"},
        ):
            ids = [
                self.make_reply(
                    tweet_id="1010",
                    text="first pending Authorization: Bearer " + SECRET,
                ),
                self.make_reply(tweet_id="1011", text="second pending"),
                self.make_like(tweet_id="1012", text="third pending like"),
            ]
            runtime, bot, tg_adapter, matrix_adapter, matrix_client = self.make_runtime()
            self.run_once(runtime)

            self.assertEqual(len(bot.sent), 1, bot.sent)
            matrix_visible = self.matrix_visible_sends(matrix_adapter, matrix_client)
            self.assertEqual(len(matrix_visible), 1, matrix_visible)
            self.assertEqual(len(tg_adapter.sent), 0)
            telegram_text = bot.sent[0]["text"]
            matrix_text = matrix_visible[0][0]
        for rid in ids:
            self.assertIn(rid, telegram_text)
            self.assertIn(rid, matrix_text)
            self.assertEqual(self.broker.get_request(rid)["status"], "pending")
            self.assertEqual(self.broker.get_request(rid)["deliveries"], [])
        telegram_controls = telegram_text + " " + " ".join(
            f"{button.text} {button.callback_data}"
            for button in _markup_buttons(bot.sent[0].get("reply_markup"))
        )
        for text in (telegram_text, matrix_text):
            self.assertIn("UNTRUSTED", text.upper())
            self.assertNotIn(SECRET, text)
            self.assertNotIn("\u202e", text)
            self.assertLessEqual(len(text), 3500)
            self.assertLess(len(text), 4096)
        self.assertIn("approve", telegram_controls.lower())
        self.assertIn("deny", telegram_controls.lower())
        self.assertIn("approve", matrix_text.lower())
        self.assertIn("deny", matrix_text.lower())

        active_tg = self.active_inbox_message("telegram")
        active_mx = self.active_inbox_message("matrix")
        self.assertIsNotNone(active_tg)
        self.assertIsNotNone(active_mx)
        self.assertEqual(active_tg["status"], "active")
        self.assertEqual(str(active_tg["message_id"]), str(bot.sent[0]["message_id"]))
        self.assertIn(
            str(active_mx["message_id"]), {item[1] for item in self.matrix_visible_sends(matrix_adapter, matrix_client)}
        )
        self.assertEqual(len(self.inbox_message_rows("telegram")), 1)
        self.assertEqual(len(self.inbox_message_rows("matrix")), 1)
        tg_deliveries = self.inbox_delivery_rows("telegram")
        for rid in ids:
            matched = [
                row for row in tg_deliveries
                if row["request_id"] == rid and row["status"] == "sent"
            ]
            self.assertTrue(matched, (rid, tg_deliveries))
            if active_tg.get("id") is not None:
                self.assertEqual(
                    str(matched[-1]["inbox_message_id"]), str(active_tg.get("id"))
                )
            self.assertEqual(matched[-1]["message_id"], str(bot.sent[0]["message_id"]))
            # Legacy lookup must never match digest message IDs.
            self.assertIsNone(
                self.broker.find_request_by_delivery(
                    "telegram", TELEGRAM_CHAT, str(bot.sent[0]["message_id"])
                )
            )
            self.assertIsNone(
                self.broker.find_request_by_delivery(
                    "matrix", MATRIX_ROOM, str(active_mx["message_id"])
                )
            )
        # Digest reactions must not be seeded as card decision controls.
        self.assertEqual(self._matrix_reaction_events(matrix_client), [])

    def _matrix_reaction_events(self, client):
        out = []
        for _room, _event_type, content in client.events:
            relates = content.get("m.relates_to") if isinstance(content, dict) else None
            if isinstance(relates, dict) and relates.get("rel_type") == "m.annotation":
                out.append(content)
        return out

    def test_digest_mode_always_coalesces_even_one_request(self):
        with patch.dict(os.environ, {"XBOT_APPROVAL_NOTIFY_MODE": "digest"}):
            rid = self.make_reply(tweet_id="1020", text="solo digest")
            runtime, bot, tg_adapter, matrix_adapter, _client = self.make_runtime()
            self.run_once(runtime)
        self.assertEqual(len(bot.sent), 1)
        self.assertIn(rid, bot.sent[0]["text"])
        self.assertEqual(self.broker.get_request(rid)["deliveries"], [])
        self.assertIsNotNone(self.active_inbox_message("telegram"))

    def test_cards_mode_rate_limit_defers_without_terminalizing_and_tool_priority(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "cards",
                "XBOT_NOTIFY_CARD_RATE_MAX": "1",
                "XBOT_NOTIFY_RATE_WINDOW_SECONDS": "60",
            },
        ):
            replies = [
                self.make_reply(tweet_id="1030", expires_at=T0 + 3600),
                self.make_reply(tweet_id="1031", expires_at=T0 + 3601),
            ]
            tool = self.make_tool(tweet_id="1032")
            runtime, bot, tg_adapter, matrix_adapter, _client = self.make_runtime()
            self.run_once(runtime)
            self.assertGreaterEqual(len(bot.sent), 1, bot.sent)
            self.assertLessEqual(len(bot.sent), 2, bot.sent)
            self.assertEqual(len(self.broker.get_request(tool)["deliveries"]), 1)
            deferred = [
                rid
                for rid in replies
                if self.broker.get_request(rid)["status"] == "pending_delivery"
            ]
            self.assertTrue(deferred, "rate-limited cards must defer, not fail")
            for rid in deferred:
                row = self.db_rows(
                    "SELECT status, error FROM approval_requests WHERE request_id=?",
                    (rid,),
                )[0]
                self.assertEqual(row["status"], "pending_delivery")
                self.assertNotIn("failed", str(row["error"]).lower())
                json_row = self.db_rows(
                    "SELECT delivery_next_attempt_at FROM approval_requests WHERE request_id=?",
                    (rid,),
                )[0]
                self.assertGreater(json_row["delivery_next_attempt_at"], T0)
            # No digest was created in cards mode.
            self.assertIsNone(self.active_inbox_message("telegram"))

            sent_after_first = len(bot.sent)
            self.clock = T0 + 30
            self.run_once(runtime)
            self.assertEqual(len(bot.sent), sent_after_first)
            self.clock = T0 + 61
            self.run_once(runtime)
            self.clock = T0 + 122
            self.run_once(runtime)
        for rid in [tool, *replies]:
            self.assertEqual(self.broker.get_request(rid)["status"], "pending")
            self.assertTrue(
                [
                    d for d in self.broker.get_request(rid)["deliveries"]
                    if d["platform"] == "telegram" and d["status"] == "sent"
                ]
            )
        self.assertIsNone(self.active_inbox_message("telegram"))

    def test_hybrid_explicit_card_kind_or_priority_routes_individual_cards(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "hybrid",
                "XBOT_APPROVAL_CARD_KINDS": "like",
                "XBOT_APPROVAL_CARD_PRIORITIES": "urgent",
            },
        ):
            replies = [
                self.make_reply(tweet_id="1040", author="a"),
                self.make_reply(tweet_id="1041", author="b"),
            ]
            like = self.make_like(tweet_id="1042")
            tool = self.make_tool(tweet_id="1043")
            runtime, bot, _tg, matrix_adapter, _client = self.make_runtime()
            self.run_once(runtime)
        for rid in (like, tool):
            req = self.broker.get_request(rid)
            self.assertTrue(
                [d for d in req["deliveries"] if d["status"] == "sent"], req
            )
        for rid in replies:
            req = self.broker.get_request(rid)
            self.assertEqual(req["deliveries"], [], req)
            linked = [
                row for row in self.inbox_delivery_rows("telegram")
                if row["request_id"] == rid and row["status"] == "sent"
            ]
            self.assertTrue(linked, rid)
        self.assertIsNotNone(self.active_inbox_message("telegram"))

    def test_telegram_digest_edit_respects_interval_and_preserves_message(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_NOTIFY_DIGEST_INTERVAL_SECONDS": "60",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "",
            },
        ):
            first = self.make_reply(tweet_id="1050", text="first digest item")
            second = self.make_reply(tweet_id="1051", text="second digest item")
            runtime, bot, tg_adapter, matrix_adapter, _client = self.make_runtime()
            self.run_once(runtime)
            self.assertEqual(len(bot.sent), 1)
            active = self.active_inbox_message("telegram")
            self.assertIsNotNone(active)
            original_mid = str(active["message_id"])
            self.clock = T0 + 30
            third = self.make_reply(tweet_id="1052", text="third pending item")
            self.run_once(runtime)
            self.assertEqual(len(bot.edits), 0)
            self.assertEqual(len(bot.sent), 1)
            self.assertEqual(
                self.broker.get_request(third)["status"], "pending_delivery"
            )
            self.clock = T0 + 61
            self.run_once(runtime)
        self.assertTrue(bot.edits, "digest update should edit the active message")
        self.assertEqual(len(bot.sent), 1)
        edit = bot.edits[-1]
        self.assertIn(third, edit["text"])
        for rid in (first, second, third):
            self.assertIn(rid, edit["text"])
            self.assertEqual(self.broker.get_request(rid)["status"], "pending")
        active_after = self.active_inbox_message("telegram")
        self.assertEqual(str(active_after["message_id"]), original_mid)
        self.assertEqual(active_after["status"], "active")
        self.assertEqual(len(matrix_adapter.sent), 0)

    def test_telegram_digest_edit_failure_falls_back_to_new_message_and_supersedes(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_NOTIFY_DIGEST_INTERVAL_SECONDS": "0",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "",
                "XBOT_DIGEST_MAX_CHARS": "3500",
            },
        ):
            first = self.make_reply(tweet_id="1060", text="first")
            second = self.make_reply(tweet_id="1061", text="second")
            runtime, bot, tg_adapter, matrix_adapter, _client = self.make_runtime()
            self.run_once(runtime)
            old_active = self.active_inbox_message("telegram")
            old_mid = str(old_active["message_id"])
            self.assertEqual(len(bot.sent), 1)
            bot.fail_edit = True
            third = self.make_reply(tweet_id="1062", text="third after edit failure")
            self.run_once(runtime)
        self.assertEqual(len(bot.sent), 2, bot.sent)
        self.assertIn(third, bot.sent[-1]["text"])
        for rid in (first, second, third):
            self.assertEqual(self.broker.get_request(rid)["status"], "pending")
        rows = self.inbox_message_rows("telegram")
        self.assertGreaterEqual(len(rows), 2)
        old_rows = [row for row in rows if str(row["message_id"]) == old_mid]
        self.assertTrue(old_rows)
        self.assertEqual(old_rows[-1]["status"], "superseded")
        new_active = self.active_inbox_message("telegram")
        self.assertIsNotNone(new_active)
        self.assertNotEqual(str(new_active["message_id"]), old_mid)
        self.assertEqual(new_active["status"], "active")
        new_mid = str(new_active["message_id"])
        # New active digest can decide both old and new pending items.
        for rid in (first, second, third):
            result = self.run_command(
                runtime,
                platform="telegram",
                text=f"xbot approve {rid}",
                reply_to_message_id=new_mid,
            )
            self.assertTrue(result.get("ok"), (rid, result))
            self.assertEqual(self.broker.get_request(rid)["status"], "approved")
        # Old superseded message is stale and rejects commands.
        stale_rid = self.make_reply(tweet_id="1063", text="stale target")
        self.run_once(runtime)
        # New active digest currently includes stale_rid; old message still stale.
        stale_result = self.run_command(
            runtime,
            platform="telegram",
            text=f"xbot approve {stale_rid}",
            reply_to_message_id=old_mid,
        )
        self.assertFalse(stale_result.get("ok"))
        self.assertEqual(self.broker.get_request(stale_rid)["status"], "pending")

    def test_matrix_digest_edit_uses_replace_and_falls_back_to_new_message(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_NOTIFY_DIGEST_INTERVAL_SECONDS": "0",
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            first = self.make_reply(tweet_id="1070", text="matrix first")
            second = self.make_reply(tweet_id="1071", text="matrix second")
            runtime, _bot, _tg, matrix_adapter, matrix_client = (
                self.make_runtime()
            )
            self.run_once(runtime)
            active = self.active_inbox_message("matrix")
            self.assertIsNotNone(active)
            original_mid = str(active["message_id"])
            self.assertEqual(_matrix_visible_sends(matrix_adapter, matrix_client), 1)
            third = self.make_reply(tweet_id="1072", text="matrix third update")
            self.run_once(runtime)
            # Existing digest is edited in place plus one compact new-request push.
            self.assertEqual(_matrix_visible_sends(matrix_adapter, matrix_client), 2)
            self.assertEqual(len(matrix_adapter.sent), 2)
            self.assertIn(third, matrix_adapter.sent[-1][1])
            self.assertIn("active digest", matrix_adapter.sent[-1][1])
            self.assertTrue(
                matrix_adapter.edits or self._replace_events(matrix_client),
                (matrix_adapter.edits, matrix_client.events),
            )
            replace_events = self._replace_events(matrix_client)
            for content in replace_events:
                self.assertIn("m.new_content", content)
                relates = content["m.relates_to"]
                self.assertEqual(relates.get("event_id"), original_mid)
            active_after = self.active_inbox_message("matrix")
            self.assertEqual(str(active_after["message_id"]), original_mid)
            matrix_adapter.fail_edit = True
            matrix_client.fail_edit = True
            fourth = self.make_reply(tweet_id="1073", text="matrix fallback")
            self.run_once(runtime)
            # New fallback digest message (notification not duplicated on fallback).
            self.assertEqual(_matrix_visible_sends(matrix_adapter, matrix_client), 3)
            old_rows = [
                row for row in self.inbox_message_rows("matrix")
                if str(row["message_id"]) == original_mid
            ]
            self.assertTrue(old_rows)
            self.assertEqual(old_rows[-1]["status"], "superseded")
            new_active = self.active_inbox_message("matrix")
            self.assertNotEqual(str(new_active["message_id"]), original_mid)
            stale_result = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot approve {fourth}",
                reply_to_message_id=original_mid,
            )
            self.assertFalse(stale_result.get("ok"))
            self.assertEqual(self.broker.get_request(fourth)["status"], "pending")
            ok_result = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot approve {fourth}",
                reply_to_message_id=str(new_active["message_id"]),
            )
            self.assertTrue(ok_result.get("ok"), ok_result)
            self.assertEqual(self.broker.get_request(fourth)["status"], "approved")

    def _replace_events(self, client):
        out = []
        for _room, _event_type, content in client.events:
            relates = content.get("m.relates_to") if isinstance(content, dict) else None
            if isinstance(relates, dict) and relates.get("rel_type") == "m.replace":
                out.append(content)
        return out

    def test_digest_char_cap_max_items_and_preserved_footer(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "",
                "XBOT_DIGEST_MAX_ITEMS": "20",
                "XBOT_DIGEST_MAX_CHARS": "3500",
            },
        ):
            ids = [
                self.make_reply(
                    tweet_id=str(1100 + index),
                    text=("long part Authorization: Bearer " + SECRET + " ") * 250,
                )
                for index in range(25)
            ]
            runtime, bot, tg_adapter, _matrix, _client = self.make_runtime()
            self.run_once(runtime)
        text = bot.sent[0]["text"]
        self.assertLessEqual(len(text), 3500)
        self.assertLess(len(text), 4096)
        self.assertNotIn(SECRET, text)
        self.assertNotIn("\u202e", text)
        self.assertIn("UNTRUSTED", text.upper())
        controls = text + " " + " ".join(
            f"{button.text} {button.callback_data}"
            for button in _markup_buttons(bot.sent[0].get("reply_markup"))
        )
        self.assertIn("approve", controls.lower())
        self.assertIn("deny", controls.lower())
        listed = [rid for rid in ids if rid in text]
        self.assertLessEqual(len(listed), 20)
        self.assertTrue(listed)

    def test_digest_max_items_limits_listing(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "",
                "XBOT_DIGEST_MAX_ITEMS": "3",
                "XBOT_DIGEST_MAX_CHARS": "3500",
            },
        ):
            ids = [
                self.make_reply(
                    tweet_id=str(1200 + index),
                    expires_at=T0 + 3600 + index,
                    text=f"short {index}",
                )
                for index in range(5)
            ]
            runtime, bot, tg_adapter, _matrix, _client = self.make_runtime()
            self.run_once(runtime)
        text = bot.sent[0]["text"]
        listed = [rid for rid in ids if rid in text]
        self.assertEqual(len(listed), 3, text)
        self.assertEqual(len(ids) - len(listed), 2)

    def test_selected_batch_send_failure_terminalizes_and_tool_gate_denies(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "",
                "XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "1",
            },
        ):
            ids = [
                self.make_reply(tweet_id="1300", text="batch one"),
                self.make_reply(tweet_id="1301", text="batch two"),
            ]
            runtime, bot, tg_adapter, _matrix, _client = self.make_runtime()
            bot.fail_send = True
            tg_adapter.fail_send = True
            self.run_once(runtime)
        for rid in ids:
            req = self.broker.get_request(rid)
            self.assertEqual(req["status"], "delivery_failed", req)
            self.assertTrue(req.get("error"))
        self.assertIsNone(self.active_inbox_message("telegram"))
        failed_rows = [
            row for row in self.inbox_message_rows("telegram")
            if row["status"] == "failed"
        ]
        self.assertTrue(failed_rows, self.inbox_message_rows("telegram"))

        # Tool card failure resolves the Hermes gate as deny (fail closed).
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "hybrid",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "",
                "XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "1",
            },
        ):
            calls = []
            controller = FakeToolController(calls=calls)
            tool = self.make_tool(tweet_id="1302")
            runtime2, bot2, tg2, _matrix2, _client2 = self.make_runtime(
                tool_controller=controller
            )
            bot2.fail_send = True
            tg2.fail_send = True
            self.run_once(runtime2)
        self.assertEqual(self.broker.get_request(tool)["status"], "delivery_failed")
        self.assertTrue(calls)
        self.assertEqual(calls[-1][0], tool)
        self.assertEqual(calls[-1][1], "deny")

    def test_digest_update_failure_keeps_existing_pending_and_fails_new_batch(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_NOTIFY_DIGEST_INTERVAL_SECONDS": "0",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "",
                "XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "1",
            },
        ):
            first = self.make_reply(tweet_id="1310", text="existing pending")
            runtime, bot, tg_adapter, _matrix, _client = self.make_runtime()
            self.run_once(runtime)
            self.assertEqual(self.broker.get_request(first)["status"], "pending")
            old_active = self.active_inbox_message("telegram")
            second = self.make_reply(tweet_id="1311", text="new selected batch")
            bot.fail_edit = True
            bot.fail_send = True
            tg_adapter.fail_send = True
            self.run_once(runtime)
        self.assertEqual(self.broker.get_request(first)["status"], "pending")
        self.assertEqual(
            self.broker.get_request(second)["status"], "delivery_failed"
        )
        active_after = self.active_inbox_message("telegram")
        self.assertIsNotNone(active_after)
        self.assertEqual(str(active_after["message_id"]), str(old_active["message_id"]))

    def test_canonical_budget_keys_win_and_duplicate_legacy_keys_are_ignored(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "",
                "XBOT_DIGEST_MAX_ITEMS": "20",
                "XBOT_APPROVAL_DIGEST_MAX_ITEMS": "1",
            },
        ):
            ids = [
                self.make_reply(tweet_id="1320", text="canonical key one"),
                self.make_reply(tweet_id="1321", text="canonical key two"),
            ]
            runtime, bot, _tg, _matrix, _client = self.make_runtime()
            self.run_once(runtime)
        for rid in ids:
            self.assertIn(rid, bot.sent[0]["text"])
        # Canonical key actually applies when lowered.
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "",
                "XBOT_DIGEST_MAX_ITEMS": "1",
                "XBOT_APPROVAL_DIGEST_MAX_ITEMS": "20",
            },
        ):
            other_root = os.path.join(self.root, "canonical-profile")
            other_state = os.path.join(other_root, "state")
            with patch.dict(
                os.environ, _base_env(other_state, other_root), clear=False
            ):
                os.environ.update(
                    {
                        "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                        "XBOT_APPROVAL_MATRIX_ROOM_ID": "",
                        "XBOT_DIGEST_MAX_ITEMS": "1",
                        "XBOT_APPROVAL_DIGEST_MAX_ITEMS": "20",
                    }
                )
                broker2 = xbot_approval.ApprovalBroker(
                    profile_home=other_root, now=lambda: T0
                )
                runtime2, bot2, _tg2, _m2, _c2 = self.make_runtime()
                runtime2.broker = broker2
                runtime2._tool_controller = FakeToolController()
                old = self.broker
                self.broker = broker2
                try:
                    ids2 = [
                        self.make_reply(tweet_id="1330", text="key one"),
                        self.make_reply(tweet_id="1331", text="key two"),
                    ]
                    self.run_once(runtime2)
                finally:
                    self.broker = old
                text = bot2.sent[0]["text"]
                listed = [rid for rid in ids2 if rid in text]
                self.assertEqual(len(listed), 1, text)


# ── notification leases ─────────────────────────────────────────────────────
class NotificationLeaseTest(InboxTestBase):
    def test_stale_notify_lease_blocks_delivery_until_expiry_recovery(self):
        self._require_store()
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "",
            },
        ):
            ids = [
                self.make_reply(tweet_id="1400", text="lease one"),
                self.make_reply(tweet_id="1401", text="lease two"),
            ]
            store = xbot_store.open_store(
                profile_home=self.profile_home, now=lambda: self.clock
            )
            lease = store.acquire_lease(
                f"notify:telegram:{TELEGRAM_CHAT}", "dead-gateway", 30, now=self.clock
            )
            self.assertIsNotNone(lease)
            runtime, bot, tg_adapter, _matrix, _client = self.make_runtime()
            self.run_once(runtime)
            self.assertEqual(bot.sent, [])
            for rid in ids:
                self.assertEqual(
                    self.broker.get_request(rid)["status"], "pending_delivery"
                )
            self.clock = T0 + 31
            self.run_once(runtime)
        self.assertEqual(len(bot.sent), 1, bot.sent)
        for rid in ids:
            self.assertEqual(self.broker.get_request(rid)["status"], "pending")
        self.assertIsNotNone(self.active_inbox_message("telegram"))

    def test_concurrent_gateways_do_not_send_duplicate_digest(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "",
            },
        ):
            ids = [
                self.make_reply(tweet_id="1410", text="race one"),
                self.make_reply(tweet_id="1411", text="race two"),
            ]
            runtime1, bot1, _tg1, _m1, _c1 = self.make_runtime()
            runtime2, bot2, _tg2, _m2, _c2 = self.make_runtime()

            async def scenario():
                started = asyncio.Event()
                release = asyncio.Event()
                bot1.send_started = started
                bot1.send_gate = release
                task = asyncio.create_task(runtime1.process_once(now=self.clock))
                await asyncio.wait_for(started.wait(), timeout=2)
                # While runtime1 is inside send (holding the notify lease), a
                # second gateway cycle must skip rather than send/edit a duplicate.
                await runtime2.process_once(now=self.clock)
                self.assertEqual(bot2.sent, [])
                release.set()
                await task
                await self._drain_tasks(runtime1)
                await self._drain_tasks(runtime2)

            with patch.dict(sys.modules, _fake_telegram_modules()):
                asyncio.run(scenario())
        self.assertEqual(len(bot1.sent), 1, bot1.sent)
        self.assertEqual(bot2.sent, [])
        self.assertEqual(len(bot2.edits), 0)
        for rid in ids:
            req = self.broker.get_request(rid)
            self.assertEqual(req["status"], "pending", req)
            self.assertEqual(req["deliveries"], [])


# ── Matrix/Telegram commands and digest controls ─────────────────────────────
class InboxCommandTest(InboxTestBase):
    def test_matrix_and_telegram_positive_reply_bound_digest_commands(self):
        for platform in ("matrix", "telegram"):
            with self.subTest(platform=platform):
                with patch.dict(
                    os.environ,
                    {"XBOT_APPROVAL_NOTIFY_MODE": "digest"},
                ):
                    first = self.make_reply(
                        tweet_id=f"1500-{platform}",
                        text="first with Authorization: Bearer " + SECRET,
                    )
                    second = self.make_reply(
                        tweet_id=f"1501-{platform}", text="second pending"
                    )
                    runtime, bot, tg_adapter, matrix_adapter, matrix_client = (
                        self.make_runtime()
                    )
                    self.run_once(runtime)
                    active = self.active_inbox_message(platform)
                    self.assertIsNotNone(active)
                    reply_to = str(active["message_id"])
                    listed = self.run_command(
                        runtime,
                        platform=platform,
                        text="xbot list",
                        reply_to_message_id=reply_to,
                    )
                    self.assertTrue(listed.get("ok"), listed)
                    listed_text = str(listed.get("text") or "")
                    self.assertIn(first, listed_text)
                    self.assertIn(second, listed_text)
                    self.assertNotIn(SECRET, listed_text)
                    self.assertLessEqual(len(listed_text), 3500)
                    shown = self.run_command(
                        runtime,
                        platform=platform,
                        text=f"xbot show {first}",
                        reply_to_message_id=reply_to,
                    )
                    self.assertTrue(shown.get("ok"), shown)
                    shown_text = str(shown.get("text") or "")
                    self.assertIn(first, shown_text)
                    self.assertIn("UNTRUSTED", shown_text.upper())
                    self.assertIn("medium", shown_text.lower())
                    self.assertNotIn(SECRET, shown_text)
                    approved = self.run_command(
                        runtime,
                        platform=platform,
                        text=f"xbot approve {first}",
                        reply_to_message_id=reply_to,
                    )
                    self.assertTrue(approved.get("ok"), approved)
                    self.assertEqual(self.broker.get_request(first)["status"], "approved")
                    self.assertEqual(self.broker.get_request(second)["status"], "pending")
                    denied = self.run_command(
                        runtime,
                        platform=platform,
                        text=f"xbot deny {second}",
                        reply_to_message_id=reply_to,
                    )
                    self.assertTrue(denied.get("ok"), denied)
                    self.assertEqual(self.broker.get_request(second)["status"], "denied")
                    # Audit decision rows capture exact operator identity.
                    audits = self.db_rows(
                        "SELECT action, actor_platform, actor_user_id, actor_chat_id"
                        " FROM approval_audit WHERE request_id=? ORDER BY id ASC",
                        (first,),
                    )
                    self.assertTrue(
                        any(
                            row["action"] == "decided_approve"
                            and row["actor_platform"] == platform
                            and row["actor_user_id"]
                            == (MATRIX_OP if platform == "matrix" else TELEGRAM_OP)
                            and row["actor_chat_id"]
                            == (MATRIX_ROOM if platform == "matrix" else TELEGRAM_CHAT)
                            for row in audits
                        ),
                        audits,
                    )
                # Start a fresh profile for the next platform subtest.
                if platform == "matrix":
                    self._reset_profile()

    def _reset_profile(self):
        self._env.stop()
        self._td.cleanup()
        self.setUp()

    def test_card_command_binding_positive_and_request_scope_mismatch(self):
        with patch.dict(os.environ, {"XBOT_APPROVAL_MATRIX_ROOM_ID": ""}):
            card = self.make_reply(tweet_id="1510", text="card request")
            runtime, bot, _tg, _matrix, _client = self.make_runtime()
            self.run_once(runtime)
            other = self.make_reply(tweet_id="1511", text="not on card")
            req = self.broker.get_request(card)
            card_mid = next(
                d["message_id"] for d in req["deliveries"]
                if d["platform"] == "telegram" and d["status"] == "sent"
            )
            # Other request is still pending_delivery; attach it only after the check.
            wrong = self.run_command(
                runtime,
                platform="telegram",
                text=f"xbot approve {other}",
                reply_to_message_id=card_mid,
            )
            self.assertFalse(wrong.get("ok"), wrong)
            self.assertEqual(self.broker.get_request(other)["status"], "pending_delivery")
            ok = self.run_command(
                runtime,
                platform="telegram",
                text=f"xbot deny {card}",
                reply_to_message_id=card_mid,
            )
            self.assertTrue(ok.get("ok"), ok)
            self.assertEqual(self.broker.get_request(card)["status"], "denied")

    def test_command_rejects_forged_identities_chats_messages_and_nonmember(self):
        first = self.make_reply(tweet_id="1520", text="one")
        second = self.make_reply(tweet_id="1521", text="two")
        with patch.dict(os.environ, {"XBOT_APPROVAL_NOTIFY_MODE": "digest"}):
            runtime, bot, tg_adapter, matrix_adapter, matrix_client = (
                self.make_runtime()
            )
            self.run_once(runtime)
            active = self.active_inbox_message("telegram")
            mid = str(active["message_id"])
            nonmember = self.make_reply(tweet_id="1522", text="not delivered")
            audit_before = self.db_rows("SELECT COUNT(*) AS n FROM approval_audit")[0]["n"]
            attempts = [
                dict(
                    platform="telegram",
                    user_id="999",
                    chat_id=TELEGRAM_CHAT,
                    text=f"xbot approve {first}",
                    reply_to_message_id=mid,
                ),
                dict(
                    platform="telegram",
                    user_id=TELEGRAM_OP,
                    chat_id="999",
                    text=f"xbot approve {first}",
                    reply_to_message_id=mid,
                ),
                dict(
                    platform="matrix",
                    user_id=MATRIX_OP,
                    chat_id=MATRIX_ROOM,
                    text=f"xbot approve {first}",
                    reply_to_message_id=mid,
                ),
                dict(
                    platform="telegram",
                    user_id=TELEGRAM_OP,
                    chat_id=TELEGRAM_CHAT,
                    text=f"xbot approve {first}",
                    reply_to_message_id="",
                ),
                dict(
                    platform="telegram",
                    user_id=TELEGRAM_OP,
                    chat_id=TELEGRAM_CHAT,
                    text=f"xbot approve {first}",
                    reply_to_message_id="999999",
                ),
                dict(
                    platform="telegram",
                    user_id=TELEGRAM_OP,
                    chat_id=TELEGRAM_CHAT,
                    text=f"xbot approve {nonmember}",
                    reply_to_message_id=mid,
                ),
                dict(
                    platform="telegram",
                    user_id=TELEGRAM_OP,
                    chat_id=TELEGRAM_CHAT,
                    text=f"xbot list",
                    reply_to_message_id="999999",
                ),
            ]
            for kwargs in attempts:
                with self.subTest(kwargs=kwargs):
                    res = self.run_command(runtime, **kwargs)
                    self.assertFalse(res.get("ok"), res)
            self.assertEqual(self.broker.get_request(first)["status"], "pending")
            self.assertEqual(self.broker.get_request(second)["status"], "pending")
            self.assertEqual(
                self.broker.get_request(nonmember)["status"], "pending_delivery"
            )
            audit_after = self.db_rows("SELECT COUNT(*) AS n FROM approval_audit")[0]["n"]
            self.assertGreater(audit_after, audit_before)
            # A valid reply still works.
            ok = self.run_command(
                runtime,
                platform="telegram",
                text=f"xbot approve {first}",
                reply_to_message_id=mid,
            )
            self.assertTrue(ok.get("ok"), ok)

    def test_command_rejects_multi_id_approve_all_and_stale_superseded(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_NOTIFY_DIGEST_INTERVAL_SECONDS": "0",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "",
            },
        ):
            first = self.make_reply(tweet_id="1530", text="one")
            second = self.make_reply(tweet_id="1531", text="two")
            runtime, bot, tg_adapter, _matrix, _client = self.make_runtime()
            self.run_once(runtime)
            active = self.active_inbox_message("telegram")
            mid = str(active["message_id"])
            for text, label in (
                (f"xbot approve {first} {second}", "multi-id"),
                (f"xbot deny {first} {second}", "multi-id-deny"),
                ("xbot approve-all", "approve-all"),
                ("xbot approve all", "approve all"),
                ("xbot approve", "missing-id"),
                ("xbot approve --all", "flag-all"),
                ("xbot approve all pending approvals", "ambiguous"),
            ):
                with self.subTest(label=label, text=text):
                    res = self.run_command(
                        runtime,
                        platform="telegram",
                        text=text,
                        reply_to_message_id=mid,
                    )
                    self.assertFalse(res.get("ok"), (label, res))
            self.assertEqual(self.broker.get_request(first)["status"], "pending")
            self.assertEqual(self.broker.get_request(second)["status"], "pending")

            # Fallback edit produces a superseded old message and a new active one.
            third = self.make_reply(tweet_id="1532", text="three")
            bot.fail_edit = True
            self.run_once(runtime)
            old_mid = mid
            new_active = self.active_inbox_message("telegram")
            self.assertNotEqual(str(new_active["message_id"]), old_mid)
            stale = self.run_command(
                runtime,
                platform="telegram",
                text=f"xbot approve {first}",
                reply_to_message_id=old_mid,
            )
            self.assertFalse(stale.get("ok"), stale)
            self.assertEqual(self.broker.get_request(first)["status"], "pending")
            # New active message sees first/second/third.
            for rid in (first, second, third):
                res = self.run_command(
                    runtime,
                    platform="telegram",
                    text=f"xbot approve {rid}",
                    reply_to_message_id=str(new_active["message_id"]),
                )
                self.assertTrue(res.get("ok"), (rid, res))

    def test_command_rejects_expired_and_terminal_without_mutation(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "",
            },
        ):
            first = self.make_reply(
                tweet_id="1540", text="will expire", expires_at=T0 + 60
            )
            second = self.make_reply(
                tweet_id="1541", text="will be terminal", expires_at=T0 + 3600
            )
            runtime, bot, tg_adapter, _matrix, _client = self.make_runtime()
            self.run_once(runtime)
            active = self.active_inbox_message("telegram")
            mid = str(active["message_id"])
            approved = self.run_command(
                runtime,
                platform="telegram",
                text=f"xbot approve {second}",
                reply_to_message_id=mid,
            )
            self.assertTrue(approved.get("ok"), approved)
            replay = self.run_command(
                runtime,
                platform="telegram",
                text=f"xbot deny {second}",
                reply_to_message_id=mid,
            )
            self.assertFalse(replay.get("ok"), replay)
            self.assertEqual(self.broker.get_request(second)["status"], "approved")
            self.clock = T0 + 61
            expired = self.run_command(
                runtime,
                platform="telegram",
                text=f"xbot approve {first}",
                reply_to_message_id=mid,
            )
            self.assertFalse(expired.get("ok"), expired)
            self.assertEqual(self.broker.get_request(first)["status"], "expired")
            # Commands against an expired digest/card still fail closed.
            after = self.run_command(
                runtime,
                platform="telegram",
                text=f"xbot approve {second}",
                reply_to_message_id=mid,
            )
            if after.get("ok"):
                self.assertEqual(after.get("outcome"), "already_decided", after)
            self.assertEqual(self.broker.get_request(second)["status"], "approved")

    def test_telegram_digest_buttons_bind_message_and_request_and_cards_regress(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "",
            },
        ):
            ids = [
                self.make_reply(tweet_id="1550", text="button one"),
                self.make_reply(tweet_id="1551", text="button two"),
            ]
            runtime, bot, tg_adapter, _matrix, _client = self.make_runtime()
            self.run_once(runtime)
            digest_msg = bot.sent[0]
            buttons = _markup_buttons(digest_msg["reply_markup"])
            self.assertTrue(buttons, "digest Telegram message should expose bounded buttons")
            self.assertLessEqual(len(buttons), 2 * len(ids) + 2)
            for button in buttons:
                data = str(button.callback_data or "")
                self.assertNotIn(SECRET, data)
                self.assertLessEqual(len(data), 256)
            target_rid = ids[0]
            approve_button = None
            for button in buttons:
                data = str(button.callback_data or "")
                text = str(button.text or "").lower()
                if target_rid in data and (
                    ":a:" in data or "approve" in text or "✅" in text
                ):
                    approve_button = button
                    break
            self.assertIsNotNone(approve_button, buttons)
            q = CallbackQuery(
                approve_button.callback_data,
                int(TELEGRAM_OP),
                int(TELEGRAM_CHAT),
                int(digest_msg["message_id"]),
            )
            asyncio.run(
                runtime._handle_telegram_callback(
                    types.SimpleNamespace(callback_query=q)
                )
            )
            self.assertEqual(self.broker.get_request(target_rid)["status"], "approved")
            self.assertEqual(self.broker.get_request(ids[1])["status"], "pending")
            # Forged digest message ID with the same button data fails closed.
            forged = CallbackQuery(
                approve_button.callback_data,
                int(TELEGRAM_OP),
                int(TELEGRAM_CHAT),
                999999,
            )
            asyncio.run(
                runtime._handle_telegram_callback(
                    types.SimpleNamespace(callback_query=forged)
                )
            )
            self.assertEqual(self.broker.get_request(ids[1])["status"], "pending")
            # Forged request id inside callback data bound to the digest fails closed.
            forged_data = str(approve_button.callback_data).replace(
                target_rid, "r_forged_request_id"
            )
            q2 = CallbackQuery(
                forged_data,
                int(TELEGRAM_OP),
                int(TELEGRAM_CHAT),
                int(digest_msg["message_id"]),
            )
            asyncio.run(
                runtime._handle_telegram_callback(
                    types.SimpleNamespace(callback_query=q2)
                )
            )
            self.assertEqual(self.broker.get_request(ids[1])["status"], "pending")

        # Existing single-card Telegram buttons still approve/idempotently replay.
        self._reset_profile()
        with patch.dict(os.environ, {"XBOT_APPROVAL_MATRIX_ROOM_ID": ""}):
            card = self.make_reply(tweet_id="1552", text="card button")
            runtime, bot, tg_adapter, _matrix, _client = self.make_runtime()
            self.run_once(runtime)
            markup_buttons = _markup_buttons(bot.sent[0]["reply_markup"])
            self.assertEqual(
                [b.callback_data for b in markup_buttons],
                [f"xbot:a:{card}", f"xbot:d:{card}"],
            )
            card_mid = bot.sent[0]["message_id"]
            q = CallbackQuery(
                f"xbot:a:{card}", int(TELEGRAM_OP), int(TELEGRAM_CHAT), int(card_mid)
            )
            asyncio.run(
                runtime._handle_telegram_callback(
                    types.SimpleNamespace(callback_query=q)
                )
            )
            self.assertEqual(self.broker.get_request(card)["status"], "approved")
            replay = CallbackQuery(
                f"xbot:a:{card}", int(TELEGRAM_OP), int(TELEGRAM_CHAT), int(card_mid)
            )
            asyncio.run(
                runtime._handle_telegram_callback(
                    types.SimpleNamespace(callback_query=replay)
                )
            )
            self.assertEqual(self.broker.get_request(card)["status"], "approved")

    def test_matrix_digest_reactions_do_not_decide_and_card_reactions_regress(self):
        # Digest message: reaction must be ignored and never match legacy delivery lookup.
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            ids = [
                self.make_reply(tweet_id="1560", text="reaction one"),
                self.make_reply(tweet_id="1561", text="reaction two"),
            ]
            runtime, bot, tg_adapter, matrix_adapter, matrix_client = (
                self.make_runtime()
            )
            self.run_once(runtime)
            active = self.active_inbox_message("matrix")
            digest_mid = str(active["message_id"])
            self.assertIsNone(
                self.broker.find_request_by_delivery("matrix", MATRIX_ROOM, digest_mid)
            )
            event = types.SimpleNamespace(
                room_id=MATRIX_ROOM,
                sender=MATRIX_OP,
                content={
                    "m.relates_to": {
                        "rel_type": "m.annotation",
                        "event_id": digest_mid,
                        "key": "✅",
                    }
                },
            )
            asyncio.run(runtime._handle_matrix_reaction(event))
            for rid in ids:
                self.assertEqual(self.broker.get_request(rid)["status"], "pending")
        # Card message: existing Matrix reaction path still decides one-shot.
        self._reset_profile()
        with patch.dict(
            os.environ,
            {"XBOT_APPROVAL_TELEGRAM_CHAT_ID": ""},
        ):
            card = self.make_reply(tweet_id="1562", text="reaction card")
            runtime, bot, tg_adapter, matrix_adapter, matrix_client = (
                self.make_runtime()
            )
            self.run_once(runtime)
            request = self.broker.get_request(card)
            card_mid = next(
                d["message_id"] for d in request["deliveries"]
                if d["platform"] == "matrix" and d["status"] == "sent"
            )
            event = types.SimpleNamespace(
                room_id=MATRIX_ROOM,
                sender=MATRIX_OP,
                content={
                    "m.relates_to": {
                        "rel_type": "m.annotation",
                        "event_id": card_mid,
                        "key": "✅",
                    }
                },
            )

            async def scenario():
                await runtime._handle_matrix_reaction(event)
                await self._drain_tasks(runtime)

            asyncio.run(scenario())
            self.assertEqual(self.broker.get_request(card)["status"], "approved")

    def test_tool_card_command_is_one_shot_and_resolution_failure_fails_closed(self):
        with patch.dict(os.environ, {"XBOT_APPROVAL_MATRIX_ROOM_ID": ""}):
            calls = []
            controller = FakeToolController(calls=calls)
            tool = self.make_tool(tweet_id="1570")
            runtime, bot, tg_adapter, _matrix, _client = self.make_runtime(
                tool_controller=controller
            )
            self.run_once(runtime)
            req = self.broker.get_request(tool)
            self.assertEqual(req["kind"], "tool")
            card_mid = next(
                d["message_id"] for d in req["deliveries"]
                if d["platform"] == "telegram" and d["status"] == "sent"
            )
            first = self.run_command(
                runtime,
                platform="telegram",
                text=f"xbot approve {tool}",
                reply_to_message_id=card_mid,
            )
            self.assertTrue(first.get("ok"), first)
            self.assertEqual(self.broker.get_request(tool)["status"], "approved")
            self.assertEqual(calls, [(tool, "approve", "")])
            replay = self.run_command(
                runtime,
                platform="telegram",
                text=f"xbot deny {tool}",
                reply_to_message_id=card_mid,
            )
            self.assertFalse(replay.get("ok"), replay)
            self.assertEqual(self.broker.get_request(tool)["status"], "approved")
            self.assertEqual(calls, [(tool, "approve", "")])

        # Resolution failure is reported fail-closed and never approved/executed.
        self._reset_profile()
        with patch.dict(os.environ, {"XBOT_APPROVAL_MATRIX_ROOM_ID": ""}):
            calls = []
            controller = FakeToolController(
                exc=RuntimeError("hermes gate unavailable"), calls=calls
            )
            tool2 = self.make_tool(tweet_id="1571")
            runtime, bot, tg_adapter, _matrix, _client = self.make_runtime(
                tool_controller=controller
            )
            self.run_once(runtime)
            req2 = self.broker.get_request(tool2)
            card_mid2 = next(
                d["message_id"] for d in req2["deliveries"]
                if d["platform"] == "telegram" and d["status"] == "sent"
            )
            with patch.object(
                xbot_xapi,
                "request",
                side_effect=AssertionError("X API must never run on gate failure"),
            ):
                result = self.run_command(
                    runtime,
                    platform="telegram",
                    text=f"xbot approve {tool2}",
                    reply_to_message_id=card_mid2,
                )
                self.run_once(runtime)
            self.assertFalse(result.get("ok"), result)
            self.assertNotEqual(self.broker.get_request(tool2)["status"], "dispatched")
            self.assertTrue(calls)
            self.assertEqual(calls[0][0], tool2)
            self.assertEqual(calls[0][1], "approve")


# ── CLI ─────────────────────────────────────────────────────────────────────
class CliInboxTest(InboxTestBase):
    def _cli(self, *argv):
        out = io.StringIO()
        code = None
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            try:
                code = xbot_approval.main(["--state-dir", self.state_dir, *argv])
            except SystemExit as exc:
                code = exc.code
        return code, out.getvalue()

    def _json_items(self, payload):
        data = json.loads(payload)
        if isinstance(data, dict):
            return data.get("items", [])
        return data

    def test_cli_list_filters_json_show_metadata_and_redaction(self):
        override = self.make_override(
            tweet_id="1600",
            author="alice",
            text="override secret Authorization: Bearer " + SECRET,
        )
        reply = self.make_reply(
            tweet_id="1601", author="bob", text="plain reply"
        )
        tool = self.make_tool(tweet_id="1602")
        code, payload = self._cli(
            "--json",
            "list",
            "--status",
            "pending",
            "--kind",
            "reply",
            "--priority",
            "high",
            "--risk",
            "high",
            "--author",
            "alice",
            "--scope-kind",
            "override",
            "--limit",
            "10",
            "--offset",
            "0",
            "--sort",
            "priority",
        )
        self.assertEqual(code, 0)
        self.assertNotIn(SECRET, payload)
        items = self._json_items(payload)
        self.assertEqual([item["request_id"] for item in items], [override])
        self.assertEqual(items[0]["priority"], "high")
        self.assertEqual(items[0]["risk"], "high")
        self.assertEqual(items[0]["scope_kind"], "override")
        code, payload = self._cli("--json", "show", override)
        self.assertEqual(code, 0)
        self.assertNotIn(SECRET, payload)
        shown = json.loads(payload)
        self.assertEqual(shown["request_id"], override)
        self.assertEqual(shown["priority"], "high")
        self.assertEqual(shown["risk"], "high")
        self.assertEqual(shown["scope_kind"], "override")
        self.assertEqual(shown["approval_reason"], "third_party_thread_override")
        code, human = self._cli("show", override)
        self.assertEqual(code, 0)
        self.assertIn(override, human)
        self.assertIn("high", human.lower())
        self.assertNotIn(SECRET, human)

    def test_cli_refuses_tool_decisions_and_has_no_approve_all(self):
        tool = self.make_tool(tweet_id="1610")
        self.deliver_card(tool, platform="matrix", message_id="$tool-card")
        reply = self.make_reply(tweet_id="1611", text="cli reply")
        self.deliver_card(reply, platform="matrix", message_id="$reply-card")
        for action in ("approve", "deny"):
            code, output = self._cli(action, tool)
            self.assertNotEqual(code, 0)
            self.assertIn("tool", output.lower())
            self.assertEqual(self.broker.get_request(tool)["status"], "pending")
        code, _output = self._cli("approve-all")
        self.assertNotEqual(code, 0)
        self.assertEqual(self.broker.get_request(reply)["status"], "pending")
        code, _output = self._cli("approve", reply, tool)
        self.assertNotEqual(code, 0)
        self.assertEqual(self.broker.get_request(reply)["status"], "pending")
        self.assertEqual(self.broker.get_request(tool)["status"], "pending")


# ── no X-visible approval UI ────────────────────────────────────────────────
class NoXVisibleInboxTest(InboxTestBase):
    def test_inbox_digest_commands_and_cli_never_call_x_or_expose_ui_on_x(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "",
            },
        ):
            first = self.make_reply(tweet_id="1700", text="first")
            second = self.make_reply(tweet_id="1701", text="second")
            runtime, bot, tg_adapter, matrix_adapter, matrix_client = (
                self.make_runtime()
            )
            x_adapter = FakeXAdapter()
            runtime.bind_adapter(x_adapter)
            with patch.object(
                xbot_xapi,
                "request",
                side_effect=AssertionError("X API call from approval UI"),
            ):
                self.run_once(runtime)
                active = self.active_inbox_message("telegram")
                mid = str(active["message_id"])
                listed = self.run_command(
                    runtime,
                    platform="telegram",
                    text="xbot list",
                    reply_to_message_id=mid,
                )
                self.assertTrue(listed.get("ok"), listed)
                approved = self.run_command(
                    runtime,
                    platform="telegram",
                    text=f"xbot approve {first}",
                    reply_to_message_id=mid,
                )
                self.assertTrue(approved.get("ok"), approved)
                out = io.StringIO()
                with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
                    self.assertEqual(
                        xbot_approval.main(
                            ["--state-dir", self.state_dir, "--json", "list"]
                        ),
                        0,
                    )
                    self.assertEqual(
                        xbot_approval.main(
                            ["--state-dir", self.state_dir, "show", second]
                        ),
                        0,
                    )
        self.assertEqual(x_adapter.calls, [])
        self.assertEqual(matrix_adapter.sent, [])
        # Only the configured approval chat received the Telegram digest.
        self.assertEqual(
            {str(entry["chat_id"]) for entry in bot.sent}, {TELEGRAM_CHAT}
        )



if __name__ == "__main__":
    unittest.main()
