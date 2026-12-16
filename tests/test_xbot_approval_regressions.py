"""Regression/adversarial tests for the #28/#45 review findings.

Offline stdlib tests covering tool retry gate semantics, digest pagination and
command binding, CLI override-scope requeue, terminal requeue immutability,
untrusted escaping, UTF-16 hard limits, actual expiry display, and migration
verification/backfill by migration name.
"""
from __future__ import annotations

import asyncio
import calendar
import contextlib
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
import xbot_operator_reply  # noqa: E402
import xbot_store  # noqa: E402
import xbot_tool_approval  # noqa: E402
import xbot_worker  # noqa: E402
import xbot_xapi  # noqa: E402

T0 = calendar.timegm((2026, 12, 15, 12, 0, 0))
MATRIX_ROOM = "!room:s"
MATRIX_OP = "@op:s"
TELEGRAM_CHAT = "123"
TELEGRAM_OP = "456"
SECRET = "SHOULD-NEVER-LEAK-8a7c2d"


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

    ext.CallbackQueryHandler = CallbackQueryHandler
    telegram.ext = ext
    return {"telegram": telegram, "telegram.ext": ext}


class FakeBot:
    def __init__(self, fail_send=False, fail_edit=False):
        self.sent = []
        self.edits = []
        self.fail_send = fail_send
        self.fail_edit = fail_edit
        self.next_id = 500

    async def send_message(self, *args, **kwargs):
        chat_id = kwargs.get("chat_id", args[0] if args else None)
        text = kwargs.get("text", args[1] if len(args) > 1 else None)
        markup = kwargs.get("reply_markup", args[2] if len(args) > 2 else None)
        if self.fail_send:
            raise RuntimeError("telegram send failed")
        self.next_id += 1
        message_id = self.next_id
        self.sent.append(
            {
                "chat_id": chat_id,
                "text": text,
                "reply_markup": markup,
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

    async def answer(self, text=None, **kwargs):
        return None


class FakeTelegramAdapter:
    def __init__(self, fail_send=False):
        self.sent = []
        self.fail_send = fail_send

    async def send(self, chat_id, content, **kwargs):
        if self.fail_send:
            raise RuntimeError("telegram adapter send failed")
        self.sent.append((str(chat_id), content))
        return types.SimpleNamespace(
            success=True, message_id=f"tg-{len(self.sent)}", error=""
        )


class FakeMatrixAdapter:
    def __init__(self, fail_send=False, fail_edit=False, fail_exc=None):
        self.sent = []
        self.edits = []
        self.redacted = []
        self.fail_send = fail_send
        self.fail_edit = fail_edit
        self.fail_exc = fail_exc

    async def send(self, chat_id, content, *args, **kwargs):
        if self.fail_exc is not None:
            raise self.fail_exc
        if self.fail_send:
            raise RuntimeError("matrix send failed")
        self.sent.append((str(chat_id), content))
        return types.SimpleNamespace(
            success=True, message_id=f"$evt{len(self.sent)}", error=""
        )

    async def _record_edit(self, *args, **kwargs):
        self.edits.append((args, dict(kwargs)))
        if self.fail_edit or self.fail_exc is not None:
            raise self.fail_exc or RuntimeError("matrix edit failed")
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
        self.fail_edit = fail_edit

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


class DispatchAdapter:
    def __init__(self):
        self.calls = []

    async def dispatch_approved_reply(self, request):
        self.calls.append(request.get("request_id"))
        return ("dispatched", "")


def _strip_inline_code(text):
    return re.sub(r"(`+)(?:(?!\1).)*?\1", "", text, flags=re.S)


def _strip_fenced_blocks(text):
    return re.sub(
        r"(?ms)^(`{3,}|~{3,})[^\n]*\n.*?^\1\s*$",
        "",
        text,
    )


def _outside_code(text):
    return _strip_inline_code(_strip_fenced_blocks(text))


def _utf16_len(text):
    return len(str(text or "").encode("utf-16-le")) // 2


class RegressionTestBase(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.root = self._td.name
        self.profile_home = os.path.join(self.root, "profile")
        os.makedirs(self.profile_home, mode=0o700, exist_ok=True)
        self.state_dir = os.path.join(self.root, "state")
        self.clock = T0
        env = {
            "PATH": os.environ.get("PATH", ""),
            "HOME": self.profile_home,
            "LANG": "C.UTF-8",
            "LC_ALL": "C.UTF-8",
            "XBOT_STATE_DIR": self.state_dir,
            "HERMES_HOME": self.profile_home,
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
            "XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "3",
            "XBOT_APPROVAL_DELIVERY_RETRY_SECONDS": "30",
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
            "XBOT_ALLOW_OPERATOR_REPLIES": "1",
            "XBOT_USER_ID": "bot-id",
            "XBOT_BOT_USERNAME": "testbot",
            "XBOT_DRY_RUN": "0",
            "XBOT_ALLOWLIST": "1001",
        }
        self._env = patch.dict(os.environ, env, clear=True)
        self._env.start()
        self.broker = xbot_approval.ApprovalBroker(
            profile_home=self.profile_home, now=lambda: self.clock
        )
        self._seq = 2000

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def next_tweet(self):
        value = str(self._seq)
        self._seq += 1
        return value

    def matrix_actor(self):
        return {
            "platform": "matrix",
            "user_id": MATRIX_OP,
            "chat_id": MATRIX_ROOM,
        }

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
        event_uuid=None,
        conversation_id=None,
        expires_at=None,
        summary_extra=None,
        meta_extra=None,
        now=None,
    ):
        tweet_id = str(tweet_id or self.next_tweet())
        if kind == "tool":
            trigger = trigger or "tool_call"
        elif direct_reply:
            trigger = trigger or "operator_reply"
        elif kind == "like":
            trigger = trigger or "xbot_like"
        else:
            trigger = trigger or "poll"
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
        if direct_reply:
            summary["direct_reply"] = True
            summary["reply_text"] = text
            meta["direct_reply"] = True
            meta["reply_text"] = text
            meta["target_tweet_id"] = tweet_id
            meta["target_author_username"] = author
            meta["target_author_id"] = "42"
        if approval_reason:
            summary["approval_reason"] = approval_reason
            meta["approval_reason"] = approval_reason
        if override_scope:
            summary["override_scope"] = override_scope
            meta["override_scope"] = override_scope
        if kind == "tool":
            scope = str(event_uuid or f"scope-{tweet_id}")
            meta.update(
                {
                    "scope_key": scope,
                    "hermes_request_id": f"hermes-{tweet_id}",
                    "hermes_session_key": f"session-{tweet_id}",
                    "tool_name": "web_search",
                    "args_hash": "a" * 64,
                    "tool_call_id": f"call-{tweet_id}",
                    "turn_id": f"turn-{tweet_id}",
                    "session_id": f"sess-{tweet_id}",
                    "tweet_id": tweet_id,
                    "conversation_id": str(conversation_id or tweet_id),
                }
            )
            summary.update(
                {
                    "tool_name": "web_search",
                    "args_hash": "a" * 64,
                    "args_redacted": "{\"query\":\"x\"}",
                    "tool_why": "read-only lookup",
                    "turn_id": f"turn-{tweet_id}",
                    "tool_call_id": f"call-{tweet_id}",
                    "conversation_context": "untrusted context",
                }
            )
            event_uuid = scope
        if summary_extra:
            summary.update(summary_extra)
        if meta_extra:
            meta.update(meta_extra)
        created = self.broker.create_request(
            kind,
            tweet_id,
            event_uuid=str(
                event_uuid if event_uuid is not None else f"evt-{tweet_id}-{kind}"
            ),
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

    def make_runtime(
        self,
        *,
        tool_controller=None,
        matrix_adapter=None,
        matrix_client=None,
        bot=None,
        tg_adapter=None,
    ):
        runtime = xbot_approval_gateway.ApprovalGatewayRuntime(
            profile_home=self.profile_home,
            settings={},
            tool_controller=tool_controller
            or types.SimpleNamespace(
                resolve_tool_gate=lambda request_id, action="approve", reason="": {
                    "ok": True,
                    "resolved": 1,
                    "status": "dispatching",
                }
            ),
        )
        runtime.broker = self.broker
        runtime._matrix_cleanup_delay_seconds = 0
        bot = bot or FakeBot()
        tg_adapter = tg_adapter or FakeTelegramAdapter()
        matrix_adapter = matrix_adapter or FakeMatrixAdapter()
        matrix_client = matrix_client or FakeMatrixClient()
        runtime._telegram = {
            "application": types.SimpleNamespace(bot=bot),
            "adapter": tg_adapter,
            "bot": bot,
        }
        runtime._matrix = {
            "client": matrix_client,
            "adapter": matrix_adapter,
            "event_type": types.SimpleNamespace(
                REACTION="m.reaction", ROOM_MESSAGE="m.room.message"
            ),
            "room_id_type": str,
        }
        return runtime, bot, tg_adapter, matrix_adapter, matrix_client

    async def _drain(self, runtime):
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
            await self._drain(runtime)
            return result

        with patch.dict(sys.modules, _fake_telegram_modules()):
            return asyncio.run(runner())

    def run_command(self, runtime, **kwargs):
        args = {
            "platform": "matrix",
            "user_id": MATRIX_OP,
            "chat_id": MATRIX_ROOM,
            "text": "",
            "reply_to_message_id": "",
            "message_id": "$cmd",
            "now": self.clock,
        }
        args.update(kwargs)
        with patch.dict(sys.modules, _fake_telegram_modules()):
            result = runtime.handle_inbox_command(**args)
            if asyncio.iscoroutine(result):
                result = asyncio.run(result)
        return result

    def deliver_pending(self, rid, message_id="$m-card", platform="matrix", chat=None):
        chat = chat or (MATRIX_ROOM if platform == "matrix" else TELEGRAM_CHAT)
        self.assertIsNotNone(
            self.broker.claim_delivery(rid, "test", now=self.clock)
        )
        attached = self.broker.attach_deliveries(
            rid,
            [
                {
                    "platform": platform,
                    "chat_id": chat,
                    "message_id": message_id,
                    "status": "sent",
                }
            ],
            now=self.clock,
        )
        self.assertEqual(attached["status"], "pending")
        return message_id

    def cli(self, *argv):
        out = io.StringIO()
        code = None
        with patch.object(xbot_approval.time, "time", return_value=self.clock):
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
                try:
                    code = xbot_approval.main(
                        ["--state-dir", self.state_dir, *argv]
                    )
                except SystemExit as exc:
                    code = exc.code
        return code, out.getvalue()


class ToolDeliveryRetryGateTest(RegressionTestBase):
    def _controller(self):
        controller = xbot_tool_approval.ToolApprovalController(
            profile_home=self.profile_home, settings={}, broker=self.broker
        )
        calls = []

        def fake_resolve(session_key, action, hermes_request, reason=None):
            calls.append((session_key, action, hermes_request, reason))
            return 1

        controller._resolve_gateway = fake_resolve
        return controller, calls

    def test_tool_retryable_delivery_failure_leaves_gate_pending_until_success(self):
        controller, calls = self._controller()
        rid = self.make_request(kind="tool", tweet_id="3300")
        adapter = FakeMatrixAdapter(fail_exc=RuntimeError("matrix unavailable"))
        runtime, _bot, _tg, _matrix, _client = self.make_runtime(
            tool_controller=controller, matrix_adapter=adapter
        )
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_MATRIX_ROOM_ID": MATRIX_ROOM,
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            self.run_once(runtime)
            item = self.broker.get_request(rid)
            self.assertEqual(item["status"], "pending_delivery")
            self.assertEqual(int(item["delivery_attempts"]), 1)
            self.assertGreater(int(item["next_delivery_at"]), T0)
            self.assertIsNone(item.get("terminal_at"))
            self.assertEqual(int(item["tool_gate_resolved"]), 0)
            self.assertEqual(calls, [])
            self.assertEqual(
                self.broker.list_unresolved_tool_gate_failures(), []
            )
            adapter.fail_exc = None
            self.clock = T0 + 31
            self.run_once(runtime)
            item = self.broker.get_request(rid)
            self.assertEqual(item["status"], "pending")
            self.assertEqual(int(item["tool_gate_resolved"]), 0)
            self.assertEqual(calls, [])
            sent = [
                d for d in item["deliveries"] if d["status"] == "sent"
            ]
            self.assertEqual(len(sent), 1)

    def test_tool_terminal_delivery_failure_resolves_gate_deny(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "2",
                "XBOT_APPROVAL_DELIVERY_RETRY_SECONDS": "10",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": MATRIX_ROOM,
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            controller, calls = self._controller()
            rid = self.make_request(kind="tool", tweet_id="3301")
            adapter = FakeMatrixAdapter(
                fail_exc=RuntimeError("matrix unavailable")
            )
            runtime, _bot, _tg, _matrix, _client = self.make_runtime(
                tool_controller=controller, matrix_adapter=adapter
            )
            self.run_once(runtime)
            item = self.broker.get_request(rid)
            self.assertEqual(item["status"], "pending_delivery")
            self.assertEqual(int(item["delivery_attempts"]), 1)
            self.assertEqual(calls, [])
            self.clock = T0 + 11
            self.run_once(runtime)
            item = self.broker.get_request(rid)
            self.assertEqual(item["status"], "delivery_failed")
            self.assertEqual(int(item["delivery_attempts"]), 2)
            self.assertIsNotNone(item.get("terminal_at"))
            self.assertEqual(int(item["tool_gate_resolved"]), 1)
            self.assertEqual(len(calls), 1)
            self.assertEqual(calls[0][1], "deny")
            self.assertEqual(calls[0][2], "hermes-3301")
            self.assertEqual(
                self.broker.list_unresolved_tool_gate_failures(), []
            )


class DigestRotationTest(RegressionTestBase):
    def test_digest_max_items_rotates_omitted_requests_and_binds_commands(self):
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
                self.make_request(tweet_id=str(2100 + i), text=f"item {i}")
                for i in range(5)
            ]
            runtime, bot, _tg, _matrix, _client = self.make_runtime()
            self.run_once(runtime)
            self.assertEqual(len(bot.sent), 1)
            first_text = bot.sent[0]["text"]
            first_shown = [rid for rid in ids if rid in first_text]
            self.assertEqual(len(first_shown), 3)
            omitted = [rid for rid in ids if rid not in first_text]
            self.assertEqual(len(omitted), 2)
            active = self.broker.inbox_active_message("telegram", TELEGRAM_CHAT)
            self.assertIsNotNone(active)
            mid = str(active["message_id"])
            self.assertEqual(mid, str(bot.sent[0]["message_id"]))
            # Omitted requests rotate into the next digest page before repeats.
            self.run_once(runtime)
            self.assertEqual(len(bot.sent), 1)
            self.assertTrue(bot.edits)
            edited_text = bot.edits[-1]["text"]
            for rid in omitted:
                self.assertIn(rid, edited_text)
            active_after = self.broker.inbox_active_message(
                "telegram", TELEGRAM_CHAT
            )
            self.assertEqual(str(active_after["message_id"]), mid)
            # All pending requests are bound to the active digest for commands.
            listed = self.run_command(
                runtime,
                platform="telegram",
                user_id=TELEGRAM_OP,
                chat_id=TELEGRAM_CHAT,
                text="xbot list",
                reply_to_message_id=mid,
            )
            self.assertTrue(listed.get("ok"), listed)
            listed_text = str(listed.get("text") or "")
            for rid in ids:
                self.assertIn(rid, listed_text)
            self.assertLessEqual(len(listed_text), 3500)
            shown = self.run_command(
                runtime,
                platform="telegram",
                user_id=TELEGRAM_OP,
                chat_id=TELEGRAM_CHAT,
                text=f"xbot show {omitted[0]}",
                reply_to_message_id=mid,
            )
            self.assertTrue(shown.get("ok"), shown)
            self.assertIn("UNTRUSTED", str(shown.get("text") or "").upper())
            approved = self.run_command(
                runtime,
                platform="telegram",
                user_id=TELEGRAM_OP,
                chat_id=TELEGRAM_CHAT,
                text=f"xbot approve {omitted[0]}",
                reply_to_message_id=mid,
            )
            self.assertTrue(approved.get("ok"), approved)
            self.assertEqual(
                self.broker.get_request(omitted[0])["status"], "approved"
            )
            self.assertEqual(
                self.broker.get_request(omitted[1])["status"], "pending"
            )


class CliOverrideRequeueTest(RegressionTestBase):
    def _bot_root_scope(self, tweet_id):
        return xbot_approval.owner_override_scope(
            {"id": tweet_id, "conversation_id": "400"},
            author_id="alice-id",
            author_username="alice",
            author_allowlisted=True,
            reason="conversation root is authored by the bot",
            root_author_id="bot-id",
            root_author_username="testbot",
            root_author_allowlisted=False,
        )

    def _failed_override(self, tweet_id):
        scope = self._bot_root_scope(tweet_id)
        rid = self.make_request(
            tweet_id=tweet_id,
            author="alice",
            text="operator tweet in bot-rooted thread",
            trigger="stream",
            conversation_id="400",
            approval_reason="third_party_thread_override",
            override_scope=scope,
            expires_at=T0 + 100,
        )
        self.assertIsNotNone(
            self.broker.claim_delivery(rid, "test", now=self.clock)
        )
        self.broker.attach_deliveries(
            rid,
            [
                {
                    "platform": "matrix",
                    "chat_id": MATRIX_ROOM,
                    "message_id": "",
                    "status": "failed",
                    "error": "matrix: delivery timeout",
                }
            ],
            now=self.clock,
        )
        self.assertEqual(
            self.broker.get_request(rid)["status"], "pending_delivery"
        )
        return rid, scope

    def test_cli_requeue_override_scope_forged_refusal_and_end_to_end(self):
        rid, scope = self._failed_override("3400")
        self.clock = T0 + 1
        self.assertEqual(
            self.broker.get_request(rid)["status"], "pending_delivery"
        )
        no_scope_code, _out = self.cli("requeue", rid)
        self.assertNotEqual(no_scope_code, 0)
        self.assertEqual(
            self.broker.get_request(rid)["status"], "pending_delivery"
        )
        forged = dict(scope, root_author_id="other-id")
        forged_code, forged_out = self.cli(
            "requeue", rid, "--expected-scope", json.dumps(forged)
        )
        self.assertNotEqual(forged_code, 0)
        self.assertNotIn(SECRET, forged_out)
        self.assertEqual(
            self.broker.get_request(rid)["status"], "pending_delivery"
        )
        audit = self.broker.inbox_get(rid, expire=False).get("audit") or []
        self.assertTrue(
            any("requeue" in str(row.get("action") or "") for row in audit)
        )
        code, output = self.cli(
            "requeue", rid, "--expected-scope", json.dumps(scope)
        )
        self.assertEqual(code, 0, output)
        item = self.broker.get_request(rid)
        self.assertEqual(item["status"], "pending_delivery")
        self.assertEqual(item.get("error") or "", "")
        self.assertEqual(int(item["expires_at"]), T0 + 100)
        self.assertEqual(item["summary"]["override_scope"], scope)
        self.assertEqual(item["meta"]["override_scope"], scope)
        # End-to-end recovery: deliver, exact operator approve, dispatch once.
        adapter = FakeMatrixAdapter()
        runtime, _bot, _tg, _matrix, _client = self.make_runtime(
            matrix_adapter=adapter
        )
        dispatch_adapter = DispatchAdapter()
        runtime.bind_adapter(dispatch_adapter)
        with patch.object(
            xbot_xapi,
            "request",
            side_effect=AssertionError("X API must not be called"),
        ), patch.object(
            xbot_xapi,
            "post_tweet",
            side_effect=AssertionError("X post must not be called"),
        ):
            self.run_once(runtime)
            delivered = self.broker.get_request(rid)
            self.assertEqual(delivered["status"], "pending")
            sent_mid = next(
                d["message_id"]
                for d in delivered["deliveries"]
                if d["status"] == "sent" and d["platform"] == "matrix"
            )
            decided = self.broker.decide(
                rid,
                "approve",
                self.matrix_actor(),
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": MATRIX_ROOM,
                    "message_id": sent_mid,
                },
                now=self.clock,
            )
            self.assertTrue(decided["ok"], decided)
            self.run_once(runtime)
        self.assertEqual(
            self.broker.get_request(rid)["status"], "dispatched"
        )
        self.assertEqual(dispatch_adapter.calls, [rid])

        # --expected-scope-file uses the same exact scope comparison.
        rid2, scope2 = self._failed_override("3401")
        scope_file = os.path.join(self.root, "scope.json")
        with open(scope_file, "w", encoding="utf-8") as fh:
            json.dump(scope2, fh)
        code2, output2 = self.cli(
            "requeue", rid2, "--expected-scope-file", scope_file
        )
        self.assertEqual(code2, 0, output2)
        self.assertEqual(
            self.broker.get_request(rid2)["status"], "pending_delivery"
        )


class RequeueTerminalTTLTest(RegressionTestBase):
    def _dispatch_request(self, status, tweet_id):
        rid = self.make_request(tweet_id=tweet_id, expires_at=T0 + 10)
        message_id = self.deliver_pending(rid, f"$m-{tweet_id}")
        self.assertTrue(
            self.broker.decide(
                rid,
                "deny" if status == "denied" else "approve",
                self.matrix_actor(),
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": MATRIX_ROOM,
                    "message_id": message_id,
                },
                now=T0,
            )["ok"]
        )
        if status in (
            "dispatching",
            "dispatched",
            "post_failed",
            "gate_rejected",
            "dispatch_failed",
        ):
            claimed = self.broker.claim_dispatch(rid, "gw", now=T0)
            self.assertIsNotNone(claimed)
            if status != "dispatching":
                done = self.broker.complete_dispatch(
                    rid,
                    status,
                    now=T0,
                    owner=claimed.get("dispatch_owner"),
                    fencing_token=claimed.get("dispatch_fencing_token"),
                    version=claimed.get("version"),
                )
                self.assertTrue(done.get("updated"), done)
        self.assertEqual(self.broker.get_request(rid)["status"], status)
        return rid

    def test_requeue_does_not_rewrite_terminal_or_tool_resolved_past_ttl(self):
        statuses = (
            "approved",
            "denied",
            "dispatching",
            "dispatched",
            "post_failed",
            "gate_rejected",
            "dispatch_failed",
        )
        rids = {
            status: self._dispatch_request(status, str(3500 + idx))
            for idx, status in enumerate(statuses)
        }
        tool = self.make_request(kind="tool", tweet_id="3520", expires_at=T0 + 10)
        with patch.dict(os.environ, {"XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "1"}):
            self.assertIsNotNone(
                self.broker.claim_delivery(tool, "test", now=T0)
            )
            self.broker.attach_deliveries(
                tool,
                [
                    {
                        "platform": "matrix",
                        "chat_id": MATRIX_ROOM,
                        "message_id": "",
                        "status": "failed",
                        "error": "timeout",
                    }
                ],
                now=T0,
            )
        self.assertTrue(self.broker.mark_tool_gate_resolved(tool, now=T0))
        expired = self.make_request(tweet_id="3521", expires_at=T0 + 10)
        self.clock = T0 + 100
        for status, rid in rids.items():
            before = self.broker.get_request(rid)
            result = self.broker.requeue_request(
                rid, actor=self.matrix_actor(), now=self.clock
            )
            self.assertFalse(result.get("ok"), (status, result))
            self.assertEqual(result.get("outcome"), "terminal", status)
            self.assertEqual(result.get("status"), status, status)
            after = self.broker.get_request(rid)
            self.assertEqual(after["status"], status)
            self.assertEqual(after.get("decided_at"), before.get("decided_at"))
            audit = self.broker.inbox_get(rid, expire=False).get("audit") or []
            self.assertTrue(
                any(
                    row.get("action") == "requeue_rejected_terminal"
                    for row in audit
                ),
                (status, audit),
            )
        tool_result = self.broker.requeue_request(
            tool, actor=self.matrix_actor(), now=self.clock
        )
        self.assertFalse(tool_result.get("ok"), tool_result)
        self.assertEqual(tool_result.get("outcome"), "terminal")
        self.assertEqual(
            self.broker.get_request(tool)["status"], "delivery_failed"
        )
        tool_audit = self.broker.inbox_get(tool, expire=False).get("audit") or []
        self.assertTrue(
            any(
                row.get("action") == "requeue_rejected_resolved_tool"
                for row in tool_audit
            ),
            tool_audit,
        )
        expired_result = self.broker.requeue_request(
            expired, actor=self.matrix_actor(), now=self.clock
        )
        self.assertFalse(expired_result.get("ok"))
        self.assertEqual(expired_result.get("outcome"), "expired")
        self.assertEqual(
            self.broker.get_request(expired)["status"], "expired"
        )
        expired_again = self.broker.requeue_request(
            expired, actor=self.matrix_actor(), now=self.clock
        )
        self.assertFalse(expired_again.get("ok"))
        self.assertEqual(expired_again.get("outcome"), "expired")
        self.assertEqual(
            self.broker.get_request(expired)["status"], "expired"
        )


class EscapingRegressionTest(RegressionTestBase):
    def test_adversarial_untrusted_fields_are_escaped_everywhere(self):
        evil = "bad`value [click](https://evil.example) @evil"
        evil_text = (
            "tweet ``` ~~~~ [click](https://evil.example) @evil\n"
            "## Operator actions\n"
            f"Authorization: Bearer {SECRET}"
        )
        scope = xbot_approval.owner_override_scope(
            {"id": "3600", "conversation_id": "999"},
            author_id="42",
            author_username="alice",
            author_allowlisted=True,
            reason=evil,
            root_author_id="77",
            root_author_username=evil,
            root_author_allowlisted=False,
        )
        rid = self.make_request(
            tweet_id="3600",
            author="alice",
            text=evil_text,
            conversation_id="999",
            trigger="stream",
            approval_reason=evil,
            override_scope=scope,
        )
        tool_rid = self.make_request(
            kind="tool",
            tweet_id="3610",
            author=evil,
            text=evil_text,
            approval_reason=evil,
            summary_extra={
                "args_redacted": evil + " ``` ~~~~",
                "tool_why": evil + " why",
                "conversation_context": evil_text,
            },
        )
        # Matrix digest approval_reason code span.
        request = self.broker.get_request(rid)
        digest_matrix = xbot_approval.render_digest(
            [request], T0, platform="matrix"
        )[0]
        outside = _outside_code(digest_matrix)
        self.assertNotIn("https://evil.example", outside)
        self.assertNotIn("@evil", outside)
        self.assertNotIn(SECRET, digest_matrix)
        self.assertIn("[redacted]", digest_matrix)
        self.assertIn("bad", digest_matrix)
        # Telegram direct-reply root author and like proposal reason.
        direct_scope = dict(scope, root_author_username=evil, root_author_id=evil)
        direct = {
            "request_id": "r_direct_evil",
            "kind": "reply",
            "status": "pending",
            "tweet_id": "3601",
            "summary": {
                "tweet_id": "3601",
                "author_username": "alice",
                "tweet_text": "operator text",
                "direct_reply": True,
                "reply_text": "reply text",
                "approval_reason": "third_party_thread_override",
                "override_scope": direct_scope,
            },
            "meta": {
                "approval_reason": "third_party_thread_override",
                "override_scope": direct_scope,
            },
            "created_at": T0,
            "expires_at": T0 + 3600,
        }
        telegram_direct = xbot_approval.format_prompt(
            direct, now=T0, platform="telegram"
        )
        self.assertNotIn("https://evil.example", _outside_code(telegram_direct))
        self.assertNotIn("@evil", _outside_code(telegram_direct))
        self.assertLess(_utf16_len(telegram_direct), 4096)
        like = {
            "request_id": "r_like_evil",
            "kind": "like",
            "status": "pending",
            "tweet_id": "3602",
            "summary": {
                "tweet_id": "3602",
                "author_username": "stranger",
                "tweet_text": "tweet",
                "approval_reason": "like_proposal",
                "proposal": {
                    "decision": "like",
                    "confidence": 0.9,
                    "reason_code": "insight",
                    "reason": evil + " ``` ~~~~",
                },
	        },
            "meta": {"approval_reason": "like_proposal"},
            "created_at": T0,
            "expires_at": T0 + 3600,
        }
        for platform in ("matrix", "telegram"):
            prompt = xbot_approval.format_prompt(
                like, now=T0, platform=platform
            )
            outside = _outside_code(prompt)
            self.assertNotIn("https://evil.example", outside, platform)
            self.assertNotIn("@evil", outside, platform)
            self.assertNotIn(SECRET, prompt)
        # Reply-bound list/show outputs escape untrusted metadata/content.
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": MATRIX_ROOM,
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            runtime, _bot, _tg, matrix_adapter, _client = self.make_runtime()
            self.run_once(runtime)
            active = self.broker.inbox_active_message("matrix", MATRIX_ROOM)
            self.assertIsNotNone(active)
            mid = str(active["message_id"])
            for target_rid in (rid, tool_rid):
                shown = self.run_command(
                    runtime,
                    platform="matrix",
                    user_id=MATRIX_OP,
                    chat_id=MATRIX_ROOM,
                    text=f"xbot show {target_rid}",
                    reply_to_message_id=mid,
                )
                self.assertTrue(shown.get("ok"), shown)
                shown_text = str(shown.get("text") or "")
                self.assertNotIn(SECRET, shown_text)
                self.assertIn("[redacted]", shown_text)
                self.assertNotIn("https://evil.example", _outside_code(shown_text))
                self.assertNotIn("@evil", _outside_code(shown_text))
            listed = self.run_command(
                runtime,
                platform="matrix",
                user_id=MATRIX_OP,
                chat_id=MATRIX_ROOM,
                text="xbot list",
                reply_to_message_id=mid,
            )
            self.assertTrue(listed.get("ok"), listed)
            listed_text = str(listed.get("text") or "")
            self.assertNotIn("https://evil.example", _outside_code(listed_text))
            self.assertNotIn("@evil", _outside_code(listed_text))
            # Direct command formatter escaping for Telegram too.
            item = self.broker.inbox_get(rid, expire=False)
            tool_item = self.broker.inbox_get(tool_rid, expire=False)
            for target_item in (item, tool_item):
                tg_show = runtime._command_show_text(
                    target_item, T0, "telegram"
                )
                self.assertNotIn(
                    "https://evil.example", _outside_code(tg_show)
                )
                self.assertNotIn("@evil", _outside_code(tg_show))
                self.assertLess(_utf16_len(tg_show), 4096)
            tg_list = runtime._command_list_text(
                [item], {rid}, T0, "telegram"
            )
            self.assertNotIn("https://evil.example", _outside_code(tg_list))
            self.assertNotIn("@evil", _outside_code(tg_list))
        self.assertNotIn(SECRET, json.dumps(self.broker.inbox_get(rid, expire=False)))


class Utf16LimitRegressionTest(RegressionTestBase):
    def test_telegram_card_digest_and_command_utf16_caps(self):
        emoji = "😀" * 2000
        tool = {
            "request_id": "r_emoji_tool",
            "kind": "tool",
            "status": "pending_delivery",
            "tweet_id": "3700",
            "summary": {
                "tweet_id": "3700",
                "author_username": "alice",
                "tweet_text": emoji,
                "approval_reason": "tool_call",
                "tool_name": "web_search",
                "args_hash": "a" * 64,
                "args_redacted": emoji,
                "tool_why": emoji,
                "conversation_context": emoji,
                "turn_id": "turn-1",
                "tool_call_id": "call-1",
            },
            "created_at": T0,
            "expires_at": T0 + 300,
        }
        prompt = xbot_approval.format_prompt(
            tool, now=T0, platform="telegram", telegram_buttons=True
        )
        self.assertLess(_utf16_len(prompt), 4096)
        for required in (
            "*Request ID:* `r_emoji_tool`",
            "*Expires:*",
            "*UNTRUSTED TWEET CONTENT*",
            "*UNTRUSTED CONVERSATION CONTEXT*",
            "*TOOL CALL REQUEST*",
            "• Telegram: press Approve or Deny below.",
            "Approval authorizes exactly ONE execution",
            "nothing is replayed",
        ):
            self.assertIn(required, prompt)
        self.assertEqual(
            sum(1 for line in prompt.splitlines() if line == "```") % 2, 0
        )
        requests = []
        for index in range(20):
            requests.append(
                {
                    "request_id": f"r_emoji_{index:02d}",
                    "kind": "reply",
                    "status": "pending",
                    "tweet_id": str(3800 + index),
                    "priority": "medium",
                    "risk": "medium",
                    "scope_kind": "reply",
                    "summary": {
                        "tweet_id": str(3800 + index),
                        "author_username": "alice",
                        "tweet_text": emoji,
                        "approval_reason": "non_allowlisted_mention",
                    },
                    "meta": {"approval_reason": "non_allowlisted_mention"},
                    "created_at": T0,
                    "expires_at": T0 + 3600,
                }
            )
        digest = xbot_approval.format_digest(
            requests,
            now=T0,
            platform="telegram",
            max_items=20,
            max_chars=3500,
        )
        self.assertLessEqual(_utf16_len(digest), 3500)
        self.assertIn("UNTRUSTED", digest.upper())
        self.assertIn("nothing is replayed", digest)
        self.assertIn("r_emoji_00", digest)
        runtime, _bot, _tg, _matrix, _client = self.make_runtime()
        item = {
            "request_id": "r_emoji_show",
            "kind": "tool",
            "status": "pending_delivery",
            "tweet_id": "3900",
            "priority": "urgent",
            "risk": "high",
            "scope_kind": "tool",
            "approval_reason": "tool_call",
            "author_username": "alice",
            "expires_at": T0 + 300,
            "summary": {
                "tweet_id": "3900",
                "author_username": "alice",
                "tweet_text": emoji,
                "tool_name": "web_search",
                "args_hash": "a" * 64,
                "args_redacted": emoji,
                "tool_why": emoji,
                "conversation_context": emoji,
            },
        }
        show = runtime._command_show_text(item, T0, "telegram")
        self.assertLessEqual(_utf16_len(show), 3500)
        self.assertIn("xbot approval detail", show)
        self.assertIn("UNTRUSTED", show.upper())
        list_items = [
            dict(item, request_id=f"r_emoji_list_{i:03d}", author_username="😀" * 200)
            for i in range(120)
        ]
        listing = runtime._command_list_text(
            list_items, set(), T0, "telegram"
        )
        self.assertLessEqual(_utf16_len(listing), 3500)
        self.assertIn("xbot pending approvals", listing)


class ExpiryDisplayRegressionTest(RegressionTestBase):
    def test_custom_and_tool_ttl_display_actual_expires_at(self):
        for kind, expires in (("tool", T0 + 123), ("reply", T0 + 777)):
            request = {
                "request_id": f"r_expiry_{kind}",
                "kind": kind,
                "status": "pending",
                "tweet_id": "4000",
                "summary": {
                    "tweet_id": "4000",
                    "author_username": "alice",
                    "tweet_text": "tweet",
                    "approval_reason": "tool_call" if kind == "tool" else "non_allowlisted_mention",
                    "tool_name": "web_search",
                    "args_hash": "a" * 64,
                    "args_redacted": "{}",
                    "tool_why": "why",
                    "conversation_context": "ctx",
                },
                "meta": {},
                "created_at": T0,
                "expires_at": expires,
            }
            for platform in ("matrix", "telegram"):
                prompt = xbot_approval.format_prompt(
                    request, now=T0, platform=platform
                )
                self.assertIn(xbot_approval._utc(expires), prompt)
                self.assertIn(f"({expires - T0}s remaining)", prompt)
                self.assertNotIn(xbot_approval._utc(T0 + 3600), prompt)


class MigrationVerifyRegressionTest(RegressionTestBase):
    def _make_store(self, name):
        root = os.path.join(self.root, name)
        state = os.path.join(root, "state")
        os.makedirs(state, mode=0o700, exist_ok=True)
        return xbot_store.open_store(
            profile_home=root, state_dir=state, now=lambda: T0
        ), state

    def test_verify_requires_inbox_tables(self):
        for table in (
            "approval_inbox_messages",
            "approval_inbox_deliveries",
        ):
            store, state = self._make_store(f"verify-{table}")
            self.assertTrue(store.verify().get("ok"), store.verify())
            conn = sqlite3.connect(os.path.join(state, "xbot.sqlite3"))
            try:
                conn.execute(f"DROP TABLE {table}")
                conn.commit()
            finally:
                conn.close()
            result = store.verify()
            self.assertFalse(result.get("ok"), (table, result))
            self.assertIn("required table missing", result.get("errors") or [])

    def test_backfill_runs_by_migration_name_after_version_renumber(self):
        root = os.path.join(self.root, "renumber")
        state = os.path.join(root, "state")
        os.makedirs(state, mode=0o700, exist_ok=True)
        original = xbot_store.MIGRATIONS
        first_four = tuple(m for m in original if m["version"] <= 4)
        with patch.object(
            xbot_store, "MIGRATIONS", first_four
        ), patch.object(xbot_store, "_EXPECTED_SCHEMA_CACHE", None):
            store = xbot_store.open_store(
                profile_home=root, state_dir=state, now=lambda: T0
            )
            with store.transaction() as conn:
                conn.execute(
                    "INSERT INTO approval_requests(profile_id, id, request_id,"
                    " kind, status, tweet_id, summary_json, meta_json,"
                    " created_at, expires_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (
                        store.profile_id,
                        1,
                        "r_pre_backfill",
                        "reply",
                        "pending_delivery",
                        "4100",
                        json.dumps(
                            {
                                "tweet_id": "4100",
                                "approval_reason": "non_allowlisted_mention",
                            }
                        ),
                        json.dumps(
                            {"approval_reason": "non_allowlisted_mention"}
                        ),
                        T0,
                        T0 + 3600,
                    ),
                )
        renamed = tuple(
            dict(
                m,
                version=8
                if m["name"] == "approval_inbox_and_delivery_recovery"
                else m["version"],
            )
            for m in original
        )
        with patch.object(
            xbot_store, "MIGRATIONS", renamed
        ), patch.object(xbot_store, "_EXPECTED_SCHEMA_CACHE", None):
            store2 = xbot_store.open_store(
                profile_home=root, state_dir=state, now=lambda: T0
            )
            row = store2.get_request("r_pre_backfill") if hasattr(store2, "get_request") else None
            conn = sqlite3.connect(os.path.join(state, "xbot.sqlite3"))
            conn.row_factory = sqlite3.Row
            try:
                row = dict(
                    conn.execute(
                        "SELECT priority, risk, scope_kind, approval_reason"
                        " FROM approval_requests WHERE request_id='r_pre_backfill'"
                    ).fetchone()
                )
                versions = [
                    int(r[0])
                    for r in conn.execute(
                        "SELECT version FROM schema_migrations ORDER BY version"
                    ).fetchall()
                ]
            finally:
                conn.close()
            self.assertEqual(versions, [1, 2, 3, 4, 5, 6, 8])
            self.assertEqual(row["priority"], "medium")
            self.assertEqual(row["risk"], "medium")
            self.assertEqual(row["scope_kind"], "reply")
            self.assertEqual(row["approval_reason"], "non_allowlisted_mention")
            self.assertTrue(store2.verify().get("ok"), store2.verify())


class BotRootedUnrelatedReplyTest(RegressionTestBase):
    def test_unrelated_bot_rooted_reply_fails_closed(self):
        tweets = {
            "400": (
                {"id": "400", "author_id": "999", "conversation_id": "400", "text": "bot root"},
                "testbot",
                {},
            ),
            "403": (
                {
                    "id": "403",
                    "author_id": "2002",
                    "conversation_id": "400",
                    "text": "unrelated author tweet",
                    "referenced_tweets": [{"type": "replied_to", "id": "400"}],
                },
                "stranger",
                {},
            ),
        }
        before = len(self.broker.list_requests(limit=100))
        with patch(
            "xbot_worker._fetch_tweet", side_effect=lambda tid: tweets[str(tid)]
        ), patch("xbot_xapi.post_tweet") as post:
            result = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "403", "text": "unrelated reply"},
                profile_home=self.profile_home,
                now=self.clock,
            )
        self.assertFalse(result.get("ok"), result)
        self.assertEqual(result.get("reason"), "target_author_not_allowlisted")
        post.assert_not_called()
        self.assertEqual(len(self.broker.list_requests(limit=100)), before)


if __name__ == "__main__":
    unittest.main()
