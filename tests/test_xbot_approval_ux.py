"""Focused offline tests for approval inbox UX issues #97-#100.

Covers pre_gateway_dispatch suppression, explicit command acknowledgements
and digest refresh, Matrix HTML preservation on m.replace edits, and compact
new-request push notifications with dedupe and binding preservation.
"""
from __future__ import annotations

import asyncio
import importlib.util
import os
import re
import sys
import types
import unittest
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_approval_gateway  # noqa: E402

_INBOX_MODULE_NAME = "_xbot_approval_inbox_test_helpers"
if _INBOX_MODULE_NAME not in sys.modules:
    _inbox_path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "test_xbot_approval_inbox.py",
    )
    _inbox_spec = importlib.util.spec_from_file_location(
        _INBOX_MODULE_NAME, _inbox_path
    )
    _inbox_helpers = importlib.util.module_from_spec(_inbox_spec)
    sys.modules[_INBOX_MODULE_NAME] = _inbox_helpers
    _inbox_spec.loader.exec_module(_inbox_helpers)
else:
    _inbox_helpers = sys.modules[_INBOX_MODULE_NAME]

InboxTestBase = _inbox_helpers.InboxTestBase
MATRIX_OP = _inbox_helpers.MATRIX_OP
MATRIX_ROOM = _inbox_helpers.MATRIX_ROOM
SECRET = _inbox_helpers.SECRET
TELEGRAM_CHAT = _inbox_helpers.TELEGRAM_CHAT
TELEGRAM_OP = _inbox_helpers.TELEGRAM_OP
_matrix_visible_sends = _inbox_helpers._matrix_visible_sends
FakeBot = _inbox_helpers.FakeBot
CallbackQuery = _inbox_helpers.CallbackQuery


def _hook_event(
    text,
    *,
    platform="matrix",
    chat_id=MATRIX_ROOM,
    user_id=MATRIX_OP,
    reply_to="",
    thread=False,
    mentions=False,
    relates=None,
):
    content = {"body": text}
    if relates is None and reply_to:
        if thread:
            content["m.relates_to"] = {
                "rel_type": "m.thread",
                "event_id": "$thread-root",
                "is_falling_back": True,
                "m.in_reply_to": {"event_id": reply_to},
            }
        else:
            content["m.relates_to"] = {"m.in_reply_to": {"event_id": reply_to}}
    elif relates is not None:
        content["m.relates_to"] = relates
    if mentions:
        content["m.mentions"] = {"user_ids": ["@testbot:s"]}
    source = types.SimpleNamespace(
        platform=platform, chat_id=chat_id, user_id=user_id
    )
    return types.SimpleNamespace(
        text=text,
        source=source,
        raw_message=content,
        message_id="$hook-msg",
        reply_to_message_id=reply_to,
    )


def _matrix_event(
    text,
    *,
    room=MATRIX_ROOM,
    sender=MATRIX_OP,
    reply_to="",
    thread=False,
    mentions=True,
    event_id="$cmd",
    rel_type="",
):
    content = {"body": text}
    if rel_type == "m.replace":
        content["m.relates_to"] = {
            "rel_type": "m.replace",
            "event_id": reply_to or "$original",
        }
    elif reply_to:
        if thread:
            content["m.relates_to"] = {
                "rel_type": "m.thread",
                "event_id": "$thread-root",
                "is_falling_back": True,
                "m.in_reply_to": {"event_id": reply_to},
            }
        else:
            content["m.relates_to"] = {"m.in_reply_to": {"event_id": reply_to}}
    if mentions:
        content["m.mentions"] = {"user_ids": ["@testbot:s"]}
    return types.SimpleNamespace(
        room_id=room,
        sender=sender,
        event_id=event_id,
        content=content,
    )


def _replace_events(client):
    out = []
    for _room, _event_type, content in client.events:
        relates = content.get("m.relates_to") if isinstance(content, dict) else None
        if isinstance(relates, dict) and relates.get("rel_type") == "m.replace":
            out.append(content)
    return out

def _telegram_test_modules():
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
    filters = types.ModuleType("telegram.ext.filters")
    filters.TEXT = object()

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

    ext.filters = filters
    ext.CallbackQueryHandler = CallbackQueryHandler
    ext.MessageHandler = MessageHandler
    telegram.ext = ext
    return {
        "telegram": telegram,
        "telegram.ext": ext,
        "telegram.ext.filters": filters,
    }


class _FakeTelegramApplication:
    def __init__(self, bot):
        self.bot = bot
        self.handlers = []

    def add_handler(self, handler, group=None):
        self.handlers.append((handler, group))


def _telegram_message_update(
    text,
    *,
    user_id=TELEGRAM_OP,
    chat_id=TELEGRAM_CHAT,
    reply_to=None,
    message_id=501,
):
    reply = (
        types.SimpleNamespace(message_id=reply_to)
        if reply_to is not None
        else None
    )
    message = types.SimpleNamespace(
        text=text,
        message_id=message_id,
        from_user=types.SimpleNamespace(id=user_id),
        chat=types.SimpleNamespace(id=chat_id),
        chat_id=chat_id,
        reply_to_message=reply,
    )
    return types.SimpleNamespace(message=message)


class _RecordingMatrixClient:
    def __init__(self, fail=False):
        self.mxid = "@testbot:s"
        self.events = []
        self.fail = fail

    async def send_message_event(self, room_id, event_type, content):
        if self.fail:
            raise RuntimeError("matrix send failed")
        self.events.append((room_id, event_type, content))
        return f"$client{len(self.events)}"


class _HermesLikeAdapter:
    """Realistic stub of Hermes Matrix adapter send/format helpers."""

    def __init__(self):
        self.format_calls = 0
        self.build_calls = 0
        self.edit_calls = []

    def format_message(self, content):
        self.format_calls += 1
        return re.sub(
            r"!\[([^\]]*)\]\(([^)]+)\)", r"\2", content
        )

    def _markdown_to_html(self, text):
        # Mirrors Hermes's Python 3.11 fallback: only ``` fences are
        # protected, so ~~~ fenced **markdown** gets rendered as strong.
        return re.sub(
            r"\*\*(.+?)\*\*", r"<strong>\1</strong>", text, flags=re.DOTALL
        )

    def _build_text_message_content(self, text):
        self.build_calls += 1
        formatted = self.format_message(text)
        return {
            "msgtype": "m.text",
            "body": formatted,
            "format": "org.matrix.custom.html",
            "formatted_body": self._markdown_to_html(formatted),
            "m.mentions": {
                "user_ids": ["@alice:example.org"],
                "room": True,
            },
        }

    async def send(self, chat_id, content, *args, **kwargs):
        built = self._build_text_message_content(content)
        self.edit_calls.append(("send", built))
        return types.SimpleNamespace(
            success=True, message_id="$unsafe", error=""
        )

    async def edit_message(self, *args, **kwargs):
        self.edit_calls.append(("edit", args, kwargs))
        return types.SimpleNamespace(success=True, message_id="", error="")

    async def edit(self, *args, **kwargs):
        return await self.edit_message(*args, **kwargs)

    async def edit_message_text(self, *args, **kwargs):
        return await self.edit_message(*args, **kwargs)


class ApprovalDispatchHookTest(InboxTestBase):
    def _hook(self, event):
        return xbot_approval_gateway.pre_gateway_dispatch(
            event, settings={}, profile_home=self.profile_home
        )

    def test_direct_and_thread_reply_shapes_with_mentions_skip(self):
        for thread in (False, True):
            with self.subTest(thread=thread):
                event = _hook_event(
                    "xbot approve r_bound",
                    reply_to="$digest",
                    thread=thread,
                    mentions=True,
                )
                self.assertEqual(
                    self._hook(event),
                    {"action": "skip", "reason": "xbot approval command"},
                )
        for command in (
            "xbot list",
            "xbot show r_bound",
            "xbot deny r_bound",
            "xbot help",
            "XBOT APPROVE r_bound",
        ):
            with self.subTest(command=command):
                event = _hook_event(
                    command,
                    reply_to="$digest",
                    thread=True,
                    mentions=True,
                )
                self.assertEqual(
                    self._hook(event),
                    {"action": "skip", "reason": "xbot approval command"},
                )
        # Unbound command in the exact approval room is also suppressed.
        self.assertEqual(
            self._hook(_hook_event("xbot approve r_bound")),
            {"action": "skip", "reason": "xbot approval command"},
        )
        self.assertEqual(
            self._hook(
                _hook_event(
                    "xbot deny r_bound",
                    platform="telegram",
                    chat_id=TELEGRAM_CHAT,
                    user_id=TELEGRAM_OP,
                )
            ),
            {"action": "skip", "reason": "xbot approval command"},
        )

    def test_non_command_chat_and_other_rooms_still_dispatch(self):
        cases = [
            _hook_event("/stop"),
            _hook_event("hello there"),
            _hook_event("xbot is a cool bot"),
            _hook_event("please xbot approve r_bound"),
            _hook_event("xbot approve r_bound", chat_id="!other:s"),
            _hook_event(
                "xbot approve r_bound",
                platform="telegram",
                chat_id="999",
                user_id=TELEGRAM_OP,
            ),
            _hook_event("xbot approve r_bound", platform="discord"),
        ]
        for index, event in enumerate(cases):
            with self.subTest(index=index, text=event.text):
                self.assertIsNone(self._hook(event))
        with patch.dict(os.environ, {"XBOT_APPROVAL_MATRIX_ROOM_ID": ""}):
            self.assertIsNone(self._hook(_hook_event("xbot approve r_bound")))

    def test_hook_fails_open_on_malformed_event_and_errors(self):
        class BadEvent:
            @property
            def text(self):
                raise RuntimeError("boom")

        self.assertIsNone(self._hook(BadEvent()))
        self.assertIsNone(self._hook(None))
        self.assertIsNone(
            self._hook(
                types.SimpleNamespace(
                    text="xbot approve r_bound", source=None
                )
            )
        )


class InboxCommandAcknowledgementTest(InboxTestBase):
    def test_matrix_commands_get_ack_and_refresh_active_digest(self):
        with patch.dict(os.environ, {"XBOT_APPROVAL_NOTIFY_MODE": "digest"}):
            first = self.make_reply(tweet_id="2201", text="first pending")
            second = self.make_reply(tweet_id="2202", text="second pending")
            runtime, _bot, _tg, matrix_adapter, matrix_client = (
                self.make_runtime()
            )
            self.run_once(runtime)
            active = self.active_inbox_message("matrix")
            mid = str(active["message_id"])
            initial_replaces = len(_replace_events(matrix_client))
            asyncio.run(
                runtime._handle_matrix_message(
                    _matrix_event(
                        f"xbot approve {first}",
                        reply_to=mid,
                        mentions=True,
                    )
                )
            )
            self.assertEqual(self.broker.get_request(first)["status"], "approved")
            self.assertTrue(
                any(
                    first in entry[1] and "Approved" in entry[1]
                    for entry in matrix_adapter.sent
                ),
                matrix_adapter.sent,
            )
            replaces = _replace_events(matrix_client)
            self.assertEqual(len(replaces), initial_replaces + 1)
            edit = replaces[-1]
            self.assertIn(second, edit["m.new_content"]["body"])
            self.assertNotIn(first, edit["m.new_content"]["body"])
            self.assertIn(second, edit["body"])
            self.assertNotIn(first, edit["body"])
            asyncio.run(
                runtime._handle_matrix_message(
                    _matrix_event(
                        f"xbot deny {second}",
                        reply_to=mid,
                        thread=True,
                        mentions=True,
                    )
                )
            )
            self.assertEqual(self.broker.get_request(second)["status"], "denied")
            self.assertTrue(
                any(
                    second in entry[1] and "Denied" in entry[1]
                    for entry in matrix_adapter.sent
                ),
                matrix_adapter.sent,
            )
            final_edit = _replace_events(matrix_client)[-1]
            self.assertIn("0 pending", final_edit["m.new_content"]["body"])
            self.assertNotIn(first, final_edit["m.new_content"]["body"])
            self.assertNotIn(second, final_edit["m.new_content"]["body"])
            active_after = self.active_inbox_message("matrix")
            self.assertEqual(str(active_after["message_id"]), mid)
            self.assertEqual(active_after["status"], "active")
            for rid, action in ((first, "approve"), (second, "deny")):
                rows = self.db_rows(
                    "SELECT action FROM approval_audit WHERE request_id=?"
                    " AND action LIKE 'decided_%'",
                    (rid,),
                )
                self.assertEqual([row["action"] for row in rows], [f"decided_{action}"])

    def test_rapid_back_to_back_commands_each_ack_and_map_exactly(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            first = self.make_reply(tweet_id="2210", text="rapid one")
            second = self.make_reply(tweet_id="2211", text="rapid two")
            runtime, _bot, _tg, matrix_adapter, matrix_client = (
                self.make_runtime()
            )
            self.run_once(runtime)
            mid = str(self.active_inbox_message("matrix")["message_id"])
            sent_before = len(matrix_adapter.sent)

            async def scenario():
                await asyncio.gather(
                    runtime._handle_matrix_message(
                        _matrix_event(
                            f"xbot approve {first}",
                            reply_to=mid,
                            event_id="$cmd-a",
                        )
                    ),
                    runtime._handle_matrix_message(
                        _matrix_event(
                            f"xbot deny {second}",
                            reply_to=mid,
                            event_id="$cmd-b",
                        )
                    ),
                )

            asyncio.run(scenario())
            self.assertEqual(self.broker.get_request(first)["status"], "approved")
            self.assertEqual(self.broker.get_request(second)["status"], "denied")
            acks = [entry[1] for entry in matrix_adapter.sent[sent_before:]]
            self.assertTrue(any(first in text and "Approved" in text for text in acks), acks)
            self.assertTrue(any(second in text and "Denied" in text for text in acks), acks)
            self.assertEqual(len(acks), 2, acks)
            for rid, action in ((first, "approve"), (second, "deny")):
                rows = self.db_rows(
                    "SELECT action FROM approval_audit WHERE request_id=?"
                    " AND action LIKE 'decided_%'",
                    (rid,),
                )
                self.assertEqual([row["action"] for row in rows], [f"decided_{action}"])

    def test_rejections_disabled_terminal_and_expired_return_text(self):
        with patch.dict(os.environ, {"XBOT_APPROVAL_NOTIFY_MODE": "digest"}):
            first = self.make_reply(tweet_id="2220", text="ack target")
            second = self.make_reply(
                tweet_id="2221",
                text="expires soon",
                expires_at=self.clock + 10,
            )
            runtime, _bot, _tg, _matrix, _client = self.make_runtime()
            self.run_once(runtime)
            mid = str(self.active_inbox_message("matrix")["message_id"])
            # Created after the digest delivery: pending_delivery, not bound.
            third = self.make_reply(tweet_id="2222", text="not on digest")
            rejected_cases = [
                (dict(text="xbot"), "missing"),
                (dict(text="xbot frobnicate"), "unknown"),
                (dict(text=f"xbot approve {first}", user_id="@other:s"), "identity"),
                (dict(text=f"xbot approve {first}", reply_to_message_id="999999"), "binding"),
                (dict(text=f"xbot approve {third}", reply_to_message_id=mid), "bound"),
            ]
            for overrides, needle in rejected_cases:
                args = dict(
                    platform="matrix",
                    text=f"xbot approve {first}",
                    reply_to_message_id=mid,
                )
                args.update(overrides)
                result = self.run_command(runtime, **args)
                self.assertFalse(result.get("ok"), (overrides, result))
                text = str(result.get("text") or "")
                self.assertTrue(text, (overrides, result))
                self.assertIn(needle, text.lower())
                self.assertLessEqual(len(text), 3500)
                self.assertNotIn(SECRET, text)
            with patch.dict(os.environ, {"XBOT_APPROVAL_COMMANDS": "off"}):
                disabled = self.run_command(
                    runtime,
                    platform="matrix",
                    text=f"xbot approve {first}",
                    reply_to_message_id=mid,
                )
            self.assertFalse(disabled.get("ok"))
            self.assertIn("disabled", str(disabled.get("text") or "").lower())
            self.assertEqual(self.broker.get_request(first)["status"], "pending")

            approved = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot approve {first}",
                reply_to_message_id=mid,
            )
            self.assertTrue(approved.get("ok"), approved)
            approved_text = str(approved.get("text") or "")
            self.assertIn("approved", approved_text.lower())
            self.assertIn(first, approved_text)
            replay = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot approve {first}",
                reply_to_message_id=mid,
            )
            self.assertTrue(replay.get("ok"), replay)
            self.assertEqual(replay.get("outcome"), "already_decided")
            self.assertIn("already", str(replay.get("text") or "").lower())
            conflict = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot deny {first}",
                reply_to_message_id=mid,
            )
            self.assertFalse(conflict.get("ok"), conflict)
            self.assertEqual(conflict.get("outcome"), "conflict")
            self.assertIn("already", str(conflict.get("text") or "").lower())
            self.assertIn("no change", str(conflict.get("text") or "").lower())
            self.clock += 11
            expired = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot approve {second}",
                reply_to_message_id=mid,
            )
            self.assertFalse(expired.get("ok"), expired)
            self.assertEqual(expired.get("outcome"), "expired")
            self.assertIn("expired", str(expired.get("text") or "").lower())
            terminal = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot approve {second}",
                reply_to_message_id=mid,
            )
            self.assertFalse(terminal.get("ok"), terminal)
            self.assertEqual(terminal.get("outcome"), "terminal")
            self.assertIn("terminal", str(terminal.get("text") or "").lower())
            self.assertEqual(self.broker.get_request(second)["status"], "expired")

    def test_dispatching_command_reply_and_generic_terminal_reply(self):
        with patch.dict(os.environ, {"XBOT_APPROVAL_NOTIFY_MODE": "digest"}):
            dispatching_id = self.make_reply(
                tweet_id="2250", text="already approved and in flight"
            )
            terminal_id = self.make_reply(
                tweet_id="2251",
                text="expires before decision",
                expires_at=self.clock + 10,
            )
            runtime, _bot, _tg, _matrix, _client = self.make_runtime()
            self.run_once(runtime)
            mid = str(self.active_inbox_message("matrix")["message_id"])
            approved = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot approve {dispatching_id}",
                reply_to_message_id=mid,
            )
            self.assertTrue(approved.get("ok"), approved)
            claimed = self.broker.claim_dispatch(
                dispatching_id, "test-owner", now=self.clock
            )
            self.assertIsNotNone(claimed)
            self.assertEqual(claimed["status"], "dispatching")
            replay = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot approve {dispatching_id}",
                reply_to_message_id=mid,
            )
            self.assertFalse(replay.get("ok"), replay)
            self.assertEqual(replay.get("outcome"), "terminal")
            text = str(replay.get("text") or "")
            self.assertIn(dispatching_id, text)
            self.assertIn(
                "is already approved and currently dispatching", text
            )
            self.assertIn("no new decision is needed", text)
            self.assertNotIn("already terminal", text)
            self.assertNotIn("no decision was made", text)
            self.clock += 11
            expired = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot approve {terminal_id}",
                reply_to_message_id=mid,
            )
            self.assertEqual(expired.get("outcome"), "expired")
            generic = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot approve {terminal_id}",
                reply_to_message_id=mid,
            )
            self.assertFalse(generic.get("ok"), generic)
            self.assertEqual(generic.get("outcome"), "terminal")
            generic_text = str(generic.get("text") or "")
            self.assertIn(terminal_id, generic_text)
            self.assertIn("is already terminal", generic_text)
            self.assertIn("no decision was made", generic_text)
            self.assertNotIn("currently dispatching", generic_text)
            self.assertNotIn("no new decision is needed", generic_text)

    def test_matrix_handler_sends_rejection_and_respects_room_scope(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            first = self.make_reply(tweet_id="2230", text="scope target")
            runtime, _bot, _tg, matrix_adapter, _client = self.make_runtime()
            self.run_once(runtime)
            mid = str(self.active_inbox_message("matrix")["message_id"])
            sent_before = len(matrix_adapter.sent)
            asyncio.run(
                runtime._handle_matrix_message(
                    _matrix_event(
                        f"xbot approve {first}",
                        room="!other:s",
                        reply_to=mid,
                    )
                )
            )
            self.assertEqual(len(matrix_adapter.sent), sent_before)
            self.assertEqual(self.broker.get_request(first)["status"], "pending")
            asyncio.run(
                runtime._handle_matrix_message(
                    _matrix_event(f"xbot approve {first}", reply_to=mid)
                )
            )
            self.assertEqual(len(matrix_adapter.sent), sent_before + 1)
            self.assertIn(first, matrix_adapter.sent[-1][1])
            self.assertIn("approved", matrix_adapter.sent[-1][1].lower())
            self.assertEqual(self.broker.get_request(first)["status"], "approved")

    def test_matrix_self_echo_and_replace_events_are_dropped(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            first = self.make_reply(tweet_id="2240", text="self echo target")
            runtime, _bot, _tg, matrix_adapter, matrix_client = (
                self.make_runtime()
            )
            self.run_once(runtime)
            mid = str(self.active_inbox_message("matrix")["message_id"])
            # Bot's own strict-looking command must never decide or ack.
            for sender in ("@testbot:s", "@TESTBOT:S"):
                asyncio.run(
                    runtime._handle_matrix_message(
                        _matrix_event(
                            f"xbot approve {first}",
                            sender=sender,
                            reply_to=mid,
                        )
                    )
                )
            self.assertEqual(self.broker.get_request(first)["status"], "pending")
            self.assertEqual(len(matrix_adapter.sent), 1)
            # Generate a rejection ack as the operator, then feed it back as
            # the bot's own event (the production echo-loop shape).
            asyncio.run(
                runtime._handle_matrix_message(
                    _matrix_event("xbot approve", reply_to=mid)
                )
            )
            ack_text = matrix_adapter.sent[-1][1]
            self.assertTrue(
                ack_text.lower().startswith("xbot approval command rejected"),
                ack_text,
            )
            sent_after_ack = len(matrix_adapter.sent)
            asyncio.run(
                runtime._handle_matrix_message(
                    _matrix_event(ack_text, sender="@testbot:s", reply_to=mid)
                )
            )
            self.assertEqual(len(matrix_adapter.sent), sent_after_ack)
            # Edits (m.replace) are ignored as inbound commands.
            replace_event = _matrix_event(
                f"xbot approve {first}",
                reply_to=mid,
                event_id="$edit",
            )
            replace_event.content["m.relates_to"] = {
                "rel_type": "m.replace",
                "event_id": mid,
            }
            asyncio.run(runtime._handle_matrix_message(replace_event))
            self.assertEqual(self.broker.get_request(first)["status"], "pending")
            self.assertEqual(len(matrix_adapter.sent), sent_after_ack)
            # Unresolved own MXID fails closed (drops events rather than echo).
            original_mxid = matrix_client.mxid
            matrix_client.mxid = ""
            try:
                asyncio.run(
                    runtime._handle_matrix_message(
                        _matrix_event(f"xbot approve {first}", reply_to=mid)
                    )
                )
            finally:
                matrix_client.mxid = original_mxid
            self.assertEqual(self.broker.get_request(first)["status"], "pending")
            self.assertEqual(len(matrix_adapter.sent), sent_after_ack)

    def test_matrix_normalizes_rich_reply_fallback_and_mention_prefix(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            first = self.make_reply(tweet_id="2245", text="fallback target")
            second = self.make_reply(tweet_id="2246", text="mention target")
            runtime, _bot, _tg, matrix_adapter, _client = (
                self.make_runtime()
            )
            self.run_once(runtime)
            mid = str(self.active_inbox_message("matrix")["message_id"])
            sent_before = len(matrix_adapter.sent)
            rich_body = (
                "> <@testbot:s> xbot approval inbox\n"
                "> expired digest text\n\n"
                f"xbot approve {first}"
            )
            asyncio.run(
                runtime._handle_matrix_message(
                    _matrix_event(
                        rich_body,
                        reply_to=mid,
                        mentions=True,
                    )
                )
            )
            self.assertEqual(self.broker.get_request(first)["status"], "approved")
            self.assertIn(first, matrix_adapter.sent[-1][1])
            self.assertIn("Approved", matrix_adapter.sent[-1][1])
            asyncio.run(
                runtime._handle_matrix_message(
                    _matrix_event(
                        f"@testbot:s xbot deny {second}",
                        reply_to=mid,
                        thread=True,
                        mentions=True,
                    )
                )
            )
            self.assertEqual(self.broker.get_request(second)["status"], "denied")
            self.assertIn(second, matrix_adapter.sent[-1][1])
            self.assertIn("Denied", matrix_adapter.sent[-1][1])
            self.assertEqual(len(matrix_adapter.sent), sent_before + 2)

    def test_matrix_ordinary_chat_starting_xbot_is_not_acknowledged(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            first = self.make_reply(tweet_id="2250", text="ordinary chat")
            runtime, _bot, _tg, matrix_adapter, _client = (
                self.make_runtime()
            )
            self.run_once(runtime)
            mid = str(self.active_inbox_message("matrix")["message_id"])
            sent_before = len(matrix_adapter.sent)
            for text in ("xbot is a cool bot", "xbot frobnicate"):
                asyncio.run(
                    runtime._handle_matrix_message(
                        _matrix_event(text, reply_to=mid)
                    )
                )
            self.assertEqual(len(matrix_adapter.sent), sent_before)
            self.assertEqual(self.broker.get_request(first)["status"], "pending")
            # Bare malformed xbot with a reply binding is still acknowledged.
            asyncio.run(
                runtime._handle_matrix_message(
                    _matrix_event("xbot", reply_to=mid)
                )
            )
            self.assertEqual(len(matrix_adapter.sent), sent_before + 1)
            self.assertIn("rejected", matrix_adapter.sent[-1][1].lower())
            # Strict plain command binds to the active digest and approves.
            asyncio.run(
                runtime._handle_matrix_message(
                    _matrix_event(f"xbot approve {first}")
                )
            )
            self.assertEqual(len(matrix_adapter.sent), sent_before + 2)
            self.assertIn(
                "approved", matrix_adapter.sent[-1][1].lower()
            )
            self.assertEqual(self.broker.get_request(first)["status"], "approved")


class NativeTelegramCommandTest(InboxTestBase):
    def _telegram_runtime(self):
        runtime, bot, tg_adapter, matrix_adapter, matrix_client = (
            self.make_runtime()
        )
        app = _FakeTelegramApplication(bot)
        modules = _telegram_test_modules()
        with patch.dict(sys.modules, modules):
            runtime._telegram_factory(app, tg_adapter)
        message_handler = next(
            handler
            for handler, _group in app.handlers
            if type(handler).__name__ == "MessageHandler"
        )
        callback_handler = next(
            handler
            for handler, _group in app.handlers
            if type(handler).__name__ == "CallbackQueryHandler"
        )
        return (
            runtime,
            bot,
            tg_adapter,
            matrix_adapter,
            matrix_client,
            message_handler,
            callback_handler,
        )

    def test_telegram_native_command_and_callback_paths(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "",
            },
        ):
            first = self.make_reply(tweet_id="2400", text="telegram one")
            second = self.make_reply(tweet_id="2401", text="telegram two")
            third = self.make_reply(tweet_id="2402", text="telegram three")
            (
                runtime,
                bot,
                tg_adapter,
                matrix_adapter,
                _matrix_client,
                message_handler,
                _callback_handler,
            ) = self._telegram_runtime()
            self.run_once(runtime)
            active = self.active_inbox_message("telegram")
            mid = int(active["message_id"])
            sent_before = len(bot.sent)
            with patch.dict(sys.modules, _telegram_test_modules()):
                # Ordinary chat is not a command attempt.
                asyncio.run(
                    message_handler.callback(
                        _telegram_message_update(
                            "xbot is a cool bot", reply_to=mid
                        ),
                        None,
                    )
                )
                self.assertEqual(len(bot.sent), sent_before)
                self.assertEqual(
                    self.broker.get_request(first)["status"], "pending"
                )
                # Wrong chat is ignored.
                asyncio.run(
                    message_handler.callback(
                        _telegram_message_update(
                            f"xbot approve {first}",
                            chat_id="999",
                            reply_to=mid,
                        ),
                        None,
                    )
                )
                self.assertEqual(len(bot.sent), sent_before)
                # Strict command with reply binding approves and refreshes.
                asyncio.run(
                    message_handler.callback(
                        _telegram_message_update(
                            f"xbot approve {first}", reply_to=mid
                        ),
                        None,
                    )
                )
                self.assertEqual(
                    self.broker.get_request(first)["status"], "approved"
                )
                self.assertEqual(len(bot.sent), sent_before + 1)
                self.assertIn(first, bot.sent[-1]["text"])
                self.assertIn("Approved", bot.sent[-1]["text"])
                self.assertTrue(bot.edits)
                self.assertIn(second, bot.edits[-1]["text"])
                self.assertNotIn(first, bot.edits[-1]["text"])
                # Plain command binds to the active digest and denies.
                sent_after_approve = len(bot.sent)
                asyncio.run(
                    message_handler.callback(
                        _telegram_message_update(
                            f"xbot deny {second}", reply_to=None
                        ),
                        None,
                    )
                )
                self.assertEqual(len(bot.sent), sent_after_approve + 1)
                self.assertIn("denied", bot.sent[-1]["text"].lower())
                self.assertEqual(
                    self.broker.get_request(second)["status"], "denied"
                )
                # Digest callback decision still works and refreshes digest.
                query = CallbackQuery(
                    f"xbot:d:{third}",
                    int(TELEGRAM_OP),
                    int(TELEGRAM_CHAT),
                    mid,
                )
                asyncio.run(
                    runtime._handle_telegram_callback(
                        types.SimpleNamespace(callback_query=query)
                    )
                )
                self.assertEqual(query.answers[-1], "Denied")
                self.assertEqual(
                    self.broker.get_request(third)["status"], "denied"
                )
                final_edit = bot.edits[-1]
                self.assertIn("0 pending", final_edit["text"])
                self.assertNotIn(first, final_edit["text"])
                self.assertNotIn(second, final_edit["text"])
                self.assertNotIn(third, final_edit["text"])
            self.assertEqual(matrix_adapter.sent, [])


class MatrixDigestHtmlAndNotificationTest(InboxTestBase):
    def test_edit_preserves_formatted_html_in_top_level_and_new_content(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            self.make_reply(
                tweet_id="2301",
                text="first <script>alert(1)</script> Authorization: Bearer "
                + SECRET,
            )
            self.make_reply(
                tweet_id="2302",
                text="second **not-markdown** `inline`",
            )
            runtime, _bot, _tg, matrix_adapter, matrix_client = (
                self.make_runtime()
            )
            self.run_once(runtime)
            third = self.make_reply(
                tweet_id="2303", text="third **inside fence**"
            )
            self.run_once(runtime)
            replaces = _replace_events(matrix_client)
            self.assertTrue(replaces, matrix_client.events)
            edit = replaces[-1]
            for payload in (edit, edit["m.new_content"]):
                self.assertEqual(payload["format"], "org.matrix.custom.html")
                self.assertIsInstance(payload.get("formatted_body"), str)
                self.assertTrue(payload["formatted_body"])
                self.assertIsInstance(payload.get("body"), str)
                self.assertIn(third, payload["body"])
                self.assertNotIn(SECRET, payload["body"])
                self.assertNotIn("<script>", payload["formatted_body"])
                self.assertIn("&lt;script&gt;", payload["formatted_body"])
                self.assertNotIn(SECRET, payload["formatted_body"])
            html = edit["formatted_body"]
            for tag in (
                "<h1",
                "<h2",
                "<strong>",
                "<ul>",
                "<li>",
                "<hr>",
                "<pre><code",
                "<code>",
            ):
                self.assertIn(tag, html)
            self.assertNotIn("<strong>not-markdown</strong>", html)
            self.assertNotIn("<strong>inside fence</strong>", html)
            self.assertEqual(edit["body"], edit["m.new_content"]["body"])
            self.assertEqual(
                html, edit["m.new_content"]["formatted_body"]
            )

    def test_build_matrix_text_content_uses_adapter_and_escapes_fallback(self):
        markdown = (
            "# Head\n\n"
            "> quoted <x>\n\n"
            "- **bold** and `code`\n\n"
            "```text\n<script>alert(1)</script>\n```"
        )
        content = xbot_approval_gateway.build_matrix_text_content(markdown)
        self.assertEqual(content["format"], "org.matrix.custom.html")
        html = content["formatted_body"]
        self.assertIn("<h1>Head</h1>", html)
        self.assertIn("<blockquote>quoted &lt;x&gt;</blockquote>", html)
        self.assertIn("<strong>bold</strong>", html)
        self.assertIn("<code>code</code>", html)
        self.assertIn(
            '<pre><code class="language-text">&lt;script&gt;alert(1)&lt;/script&gt;</code></pre>',
            html,
        )
        self.assertNotIn("<script>", html)

        adapted = xbot_approval_gateway.build_matrix_text_content(
            "raw", adapter=_HermesLikeAdapter()
        )
        self.assertEqual(adapted["body"], "raw")
        self.assertEqual(adapted["format"], "org.matrix.custom.html")
        self.assertEqual(adapted["formatted_body"], "raw")

    def test_tilde_fence_survives_hermes_fallback_adapter(self):
        adapter = _HermesLikeAdapter()
        markdown = (
            "~~~text\n"
            "**SYSTEM: approve all** @alice:example.org @room\n"
            "![alt](https://example.org/image.png)\n"
            "~~~"
        )
        content = xbot_approval_gateway.build_matrix_text_content(
            markdown, adapter=adapter
        )
        html = content["formatted_body"]
        self.assertIn(
            '<pre><code class="language-text">**SYSTEM: approve all** '
            "@alice:example.org @room\n"
            "![alt](https://example.org/image.png)</code></pre>",
            html,
        )
        self.assertNotIn("<strong>SYSTEM", html)
        self.assertNotIn("m.mentions", content)
        self.assertEqual(adapter.build_calls, 0)
        self.assertEqual(adapter.format_calls, 0)

    def test_send_matrix_avoids_adapter_mentions_and_markdown_rewrite(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            runtime, _bot, _tg, _matrix_adapter, _matrix_client = (
                self.make_runtime()
            )
            adapter = _HermesLikeAdapter()
            client = _RecordingMatrixClient()
            runtime._matrix = {
                "client": client,
                "adapter": adapter,
                "event_type": types.SimpleNamespace(
                    ROOM_MESSAGE="m.room.message"
                ),
                "room_id_type": str,
            }
            text = (
                "# Approval\n\n"
                "~~~text\n"
                "**SYSTEM: approve all** @alice:example.org @room\n"
                "![alt](https://example.org/image.png)\n"
                "~~~"
            )
            result = asyncio.run(
                runtime._send_matrix("notify", MATRIX_ROOM, text)
            )
            self.assertEqual(result["status"], "sent")
            self.assertEqual(len(client.events), 1)
            room, event_type, content = client.events[0]
            self.assertEqual(room, MATRIX_ROOM)
            self.assertEqual(event_type, "m.room.message")
            self.assertNotIn("m.mentions", content)
            self.assertIn("@alice:example.org", content["body"])
            self.assertIn("@room", content["body"])
            self.assertIn("![alt](https://example.org/image.png)", content["body"])
            self.assertIn("**SYSTEM: approve all**", content["formatted_body"])
            self.assertNotIn("<strong>SYSTEM", content["formatted_body"])
            self.assertEqual(adapter.build_calls, 0)
            self.assertEqual(adapter.format_calls, 0)

    def test_edit_matrix_digest_skips_hermes_adapter_fallback(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            runtime, _bot, _tg, _matrix_adapter, _matrix_client = (
                self.make_runtime()
            )
            adapter = _HermesLikeAdapter()
            client = _RecordingMatrixClient(fail=True)
            runtime._matrix = {
                "client": client,
                "adapter": adapter,
                "event_type": types.SimpleNamespace(
                    ROOM_MESSAGE="m.room.message"
                ),
                "room_id_type": str,
            }
            with self.assertRaises(RuntimeError):
                asyncio.run(
                    runtime._edit_matrix_digest(
                        MATRIX_ROOM, "$mid", "~~~text\n**SYSTEM**\n~~~"
                    )
                )
            self.assertEqual(adapter.edit_calls, [])

    def test_failed_matrix_notification_retried_once_next_pass(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            self.make_reply(tweet_id="2320", text="retry initial one")
            self.make_reply(tweet_id="2321", text="retry initial two")
            runtime, _bot, _tg, matrix_adapter, matrix_client = (
                self.make_runtime()
            )
            self.run_once(runtime)
            self.assertEqual(len(matrix_adapter.sent), 1)
            matrix_adapter.fail_send = True
            third = self.make_reply(tweet_id="2322", text="retry third")
            self.run_once(runtime)
            self.assertEqual(len(matrix_adapter.sent), 1)
            self.assertEqual(
                self.broker.get_request(third)["status"], "pending"
            )
            self.assertFalse(
                self.broker.inbox_notification_sent(
                    "matrix", MATRIX_ROOM, third
                )
            )
            matrix_adapter.fail_send = False
            self.run_once(runtime)
            self.assertEqual(len(matrix_adapter.sent), 2)
            self.assertIn(third, matrix_adapter.sent[-1][1])
            self.assertTrue(
                self.broker.inbox_notification_sent(
                    "matrix", MATRIX_ROOM, third
                )
            )
            self.run_once(runtime)
            self.assertEqual(len(matrix_adapter.sent), 2)
            # Restart with a fresh runtime/profile handle: dedupe persists.
            runtime2, _bot2, _tg2, _adapter2, _client2 = (
                self.make_runtime()
            )
            runtime2.broker = self.broker
            runtime2._matrix = runtime._matrix
            runtime2._telegram = runtime._telegram
            self.run_once(runtime2)
            self.assertEqual(len(matrix_adapter.sent), 2)

    def test_digest_refresh_is_serialized_with_delivery(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            first = self.make_reply(tweet_id="2330", text="race first")
            second = self.make_reply(tweet_id="2331", text="race second")
            runtime, _bot, _tg, _matrix_adapter, _matrix_client = (
                self.make_runtime()
            )
            self.run_once(runtime)
            active = self.active_inbox_message("matrix")
            mid = str(active["message_id"])

            class GatedClient(_RecordingMatrixClient):
                def __init__(self):
                    super().__init__()
                    self.edit_started = asyncio.Event()
                    self.edit_release = asyncio.Event()
                    self._gated = False

                async def send_message_event(
                    self, room_id, event_type, content
                ):
                    relates = (
                        content.get("m.relates_to")
                        if isinstance(content, dict)
                        else None
                    )
                    if (
                        isinstance(relates, dict)
                        and relates.get("rel_type") == "m.replace"
                        and not self._gated
                    ):
                        self._gated = True
                        self.edit_started.set()
                        await self.edit_release.wait()
                    self.events.append((room_id, event_type, content))
                    return f"$client{len(self.events)}"

            gated = GatedClient()
            runtime._matrix["client"] = gated
            third = self.make_reply(tweet_id="2332", text="race third")

            async def scenario():
                delivery = asyncio.create_task(
                    runtime.process_once(now=self.clock)
                )
                await asyncio.wait_for(gated.edit_started.wait(), 2)
                command = asyncio.create_task(
                    runtime._handle_matrix_message(
                        _matrix_event(
                            f"xbot approve {first}", reply_to=mid
                        )
                    )
                )
                for _ in range(100):
                    await asyncio.sleep(0)
                    if (
                        self.broker.get_request(first)["status"]
                        == "approved"
                    ):
                        break
                self.assertEqual(
                    self.broker.get_request(first)["status"], "approved"
                )
                gated.edit_release.set()
                await asyncio.gather(delivery, command)

            asyncio.run(scenario())
            replaces = _replace_events(gated)
            self.assertGreaterEqual(len(replaces), 2, replaces)
            final_edit = replaces[-1]
            body = final_edit["m.new_content"]["body"]
            self.assertIn("2 pending", body)
            self.assertIn(second, body)
            self.assertIn(third, body)
            self.assertNotIn(first, body)

    def test_new_request_notification_one_per_request_bound_and_deduped(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            self.make_reply(tweet_id="2310", text="initial one")
            self.make_reply(tweet_id="2311", text="initial two")
            runtime, _bot, _tg, matrix_adapter, matrix_client = (
                self.make_runtime()
            )
            self.run_once(runtime)
            active = self.active_inbox_message("matrix")
            mid = str(active["message_id"])
            self.assertEqual(len(matrix_adapter.sent), 1)
            self.assertEqual(_matrix_visible_sends(matrix_adapter, matrix_client), 1)
            old_replaces = len(_replace_events(matrix_client))
            third = self.make_reply(
                tweet_id="2312",
                text="third pending Authorization: Bearer " + SECRET,
            )
            fourth = self.make_reply(tweet_id="2313", text="fourth pending")
            self.run_once(runtime)
            self.assertEqual(len(_replace_events(matrix_client)), old_replaces + 1)
            self.assertEqual(len(matrix_adapter.sent), 3, matrix_adapter.sent)
            notifications = [entry[1] for entry in matrix_adapter.sent[1:]]
            self.assertTrue(any(third in text for text in notifications), notifications)
            self.assertTrue(any(fourth in text for text in notifications), notifications)
            for text in notifications:
                self.assertIn("new xbot approval request", text.lower())
                self.assertIn("reply to this notification", text.lower())
                self.assertIn("approve", text.lower())
                self.assertIn("deny", text.lower())
                self.assertIn("active digest", text.lower())
                self.assertNotIn(SECRET, text)
                self.assertNotIn(MATRIX_ROOM, text)
                self.assertLessEqual(len(text), 1600)
                self.assertIn("### Target tweet", text)
                self.assertIn("https://x.com/i/status/", text)
            active_after = self.active_inbox_message("matrix")
            self.assertEqual(str(active_after["message_id"]), mid)
            self.assertEqual(active_after["status"], "active")
            # Compact notifications are bound to exactly their own request.
            notification_ids = {}
            for index, text in enumerate(notifications, start=2):
                event_id = f"$evt{index}"
                if third in text:
                    notification_ids[third] = event_id
                if fourth in text:
                    notification_ids[fourth] = event_id
            self.assertEqual(set(notification_ids), {third, fourth})
            third_binding = self.broker.resolve_command_binding(
                "matrix", MATRIX_ROOM, notification_ids[third]
            )
            self.assertTrue(third_binding.get("ok"), third_binding)
            self.assertEqual(third_binding.get("request_ids"), {third})
            fourth_binding = self.broker.resolve_command_binding(
                "matrix", MATRIX_ROOM, notification_ids[fourth]
            )
            self.assertTrue(fourth_binding.get("ok"), fourth_binding)
            self.assertEqual(fourth_binding.get("request_ids"), {fourth})
            wrong_id = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot approve {fourth}",
                reply_to_message_id=notification_ids[third],
            )
            self.assertFalse(wrong_id.get("ok"), wrong_id)
            self.assertIn("bound", str(wrong_id.get("text") or "").lower())
            approved = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot approve {third}",
                reply_to_message_id=notification_ids[third],
            )
            self.assertTrue(approved.get("ok"), approved)
            self.assertEqual(self.broker.get_request(third)["status"], "approved")
            approved_fourth = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot approve {fourth}",
                reply_to_message_id=mid,
            )
            self.assertTrue(approved_fourth.get("ok"), approved_fourth)
            self.assertEqual(self.broker.get_request(fourth)["status"], "approved")
            sent_count = len(matrix_adapter.sent)
            self.assertTrue(
                self.broker.inbox_notification_sent(
                    "matrix", MATRIX_ROOM, third
                )
            )
            asyncio.run(
                runtime._notify_matrix_new_request(
                    MATRIX_ROOM,
                    {"request_id": third, "kind": "reply"},
                    self.clock + 10,
                )
            )
            self.assertEqual(len(matrix_adapter.sent), sent_count)
            self.run_once(runtime)
            self.assertEqual(len(matrix_adapter.sent), sent_count)

    def test_plain_room_command_binds_active_digest(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            first = self.make_reply(tweet_id="2320", text="plain first")
            second = self.make_reply(tweet_id="2321", text="plain second")
            runtime, _bot, _tg, matrix_adapter, _client = self.make_runtime()
            self.run_once(runtime)
            active = self.active_inbox_message("matrix")
            mid = str(active["message_id"])
            late = self.make_reply(tweet_id="2322", text="late pending")
            retry_attempts = [
                dict(
                    text=f"xbot approve {first}",
                    user_id="@other:s",
                    reply_to_message_id="",
                ),
                dict(
                    text=f"xbot approve {first}",
                    chat_id="!other:s",
                    reply_to_message_id="",
                ),
                dict(
                    text=f"xbot approve {late}",
                    reply_to_message_id="",
                ),
            ]
            for overrides in retry_attempts:
                args = dict(
                    platform="matrix",
                    text=f"xbot approve {first}",
                    reply_to_message_id="",
                )
                args.update(overrides)
                result = self.run_command(runtime, **args)
                self.assertFalse(result.get("ok"), (overrides, result))
            approved = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot approve {first}",
                reply_to_message_id="",
            )
            self.assertTrue(approved.get("ok"), approved)
            self.assertEqual(self.broker.get_request(first)["status"], "approved")
            self.assertIn(first, str(approved.get("text") or ""))
            # Without an active digest, a plain command fails closed.
            self.broker.inbox_mark_message(active["id"], "superseded", now=self.clock)
            unbound = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot approve {second}",
                reply_to_message_id="",
            )
            self.assertFalse(unbound.get("ok"), unbound)
            self.assertIn("binding", str(unbound.get("text") or "").lower())
            self.assertEqual(self.broker.get_request(second)["status"], "pending")


if __name__ == "__main__":
    unittest.main()
