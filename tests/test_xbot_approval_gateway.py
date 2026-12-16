"""Offline tests for approval gateway delivery, native handlers and dispatch."""
import asyncio
import os
import sys
import tempfile
import time
import types
import unittest
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_approval  # noqa: E402
import xbot_approval_gateway  # noqa: E402


def _env(td):
    return {
        "XBOT_STATE_DIR": td,
        "HERMES_HOME": td,
        "XBOT_APPROVAL_MODE": "on",
        "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
        "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
        "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "123",
        "XBOT_APPROVAL_TELEGRAM_USER_ID": "456",
        "XBOT_APPROVAL_TTL_SECONDS": "3600",
        "XBOT_APPROVAL_DISPATCH_TTL_SECONDS": "300",
        "XBOT_APPROVAL_POLL_SECONDS": "0.05",
        "XBOT_APPROVAL_DELIVERY_TIMEOUT_SECONDS": "1",
        "XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "3",
        "XBOT_APPROVAL_DELIVERY_RETRY_SECONDS": "30",
        "XBOT_TOOL_APPROVAL_MODE": "on",
        "XBOT_DRY_RUN": "0",
        "XBOT_ALLOWLIST": "alice",
    }


class FakeBot:
    def __init__(self, fail_inline=False):
        self.sent = []
        self.edits = []
        self.fail_inline = fail_inline
        self.fail_plain = False

    async def send_message(self, chat_id=None, text=None, reply_markup=None):
        if reply_markup is not None and self.fail_inline:
            raise RuntimeError("inline unavailable")
        if reply_markup is None and self.fail_plain and not self.sent:
            raise RuntimeError("plain unavailable")
        self.sent.append({"chat_id": chat_id, "text": text, "reply_markup": reply_markup})
        return types.SimpleNamespace(message_id=100 + len(self.sent))

    async def edit_message_text(self, **kwargs):
        self.edits.append(kwargs)


class FakeTelegramAdapter:
    def __init__(self, ok=True):
        self.ok = ok
        self.sent = []

    async def send(self, chat_id, content, **kwargs):
        self.sent.append((chat_id, content))
        if self.ok:
            return types.SimpleNamespace(success=True, message_id="tg-fallback")
        return types.SimpleNamespace(success=False, error="send failed")


class FakeMatrixAdapter:
    def __init__(self, ok=True, delay=0.0):
        self.ok = ok
        self.delay = delay
        self.sent = []
        self.redacted = []

    async def send(self, chat_id, content, **kwargs):
        if self.delay:
            await asyncio.sleep(self.delay)
        self.sent.append((chat_id, content))
        if self.ok:
            return types.SimpleNamespace(success=True, message_id=f"$evt{len(self.sent)}")
        return types.SimpleNamespace(success=False, error="matrix failed")

    async def redact_message(self, room_id, event_id, reason=""):
        self.redacted.append((room_id, event_id, reason))
        return True


class FakeToolController:
    def __init__(self, result=None, exc=None, calls=None, broker=None):
        self.result = (
            {"ok": True, "resolved": 1, "status": "dispatching"}
            if result is None
            else result
        )
        self.exc = exc
        self.calls = [] if calls is None else calls
        self.broker = broker

    def resolve_tool_gate(self, request_id, action="approve", reason=""):
        self.calls.append((request_id, action, reason))
        if self.exc is not None:
            raise self.exc
        if self.broker is not None:
            self.broker.mark_tool_gate_resolved(request_id)
        return self.result


class CallbackQuery:
    def __init__(self, data, user_id, chat_id, message_id):
        self.data = data
        self.from_user = types.SimpleNamespace(id=user_id)
        self.message = types.SimpleNamespace(chat_id=chat_id, message_id=message_id)
        self.answers = []

    async def answer(self, text=None, **kwargs):
        self.answers.append(text)


def _fake_telegram_modules():
    telegram = types.ModuleType("telegram")

    class InlineKeyboardButton:
        def __init__(self, text, callback_data=None):
            self.text = text
            self.callback_data = callback_data

    class InlineKeyboardMarkup:
        def __init__(self, rows):
            self.rows = rows

    telegram.InlineKeyboardButton = InlineKeyboardButton
    telegram.InlineKeyboardMarkup = InlineKeyboardMarkup
    ext = types.ModuleType("telegram.ext")

    class CallbackQueryHandler:
        def __init__(self, callback, pattern=None):
            self.callback = callback
            self.pattern = pattern

    ext.CallbackQueryHandler = CallbackQueryHandler
    telegram.ext = ext
    return {"telegram": telegram, "telegram.ext": ext}


class GatewayRuntimeTest(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self.clock = int(time.time())
        self._env = patch.dict(os.environ, _env(self.td), clear=False)
        self._env.start()
        self.broker = xbot_approval.ApprovalBroker(now=lambda: self.clock)
        self.runtime = xbot_approval_gateway.ApprovalGatewayRuntime()
        self.runtime.broker = self.broker

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def create_pending_request(self, tweet_id="111", event_uuid="evt-1", kind="reply", summary=None, meta=None):
        summary = summary or {
            "tweet_id": tweet_id,
            "author_username": "stranger",
            "tweet_text": "untrusted tweet text",
        }
        created = self.broker.create_request(
            kind,
            tweet_id,
            event_uuid=event_uuid,
            author_id="42",
            author_username="stranger",
            conversation_id=tweet_id,
            trigger="poll",
            summary=summary,
            meta=meta,
            now=self.clock,
        )
        self.assertTrue(created["created"], created)
        return created["request"]["request_id"]

    def deliver_pending(self, rid):
        self.assertIsNotNone(self.broker.claim_delivery(rid, "test", now=self.clock))
        attached = self.broker.attach_deliveries(
            rid,
            [
                {
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$delivered",
                    "status": "sent",
                }
            ],
            now=self.clock,
        )
        self.assertEqual(attached["status"], "pending")

    def create_tool_request(
        self,
        tweet_id="700",
        event_uuid="scope-700",
        hermes_request="hermes-700",
        hermes_session="agent:main:x:group:700",
    ):
        meta = {
            "hermes_request_id": hermes_request,
            "hermes_session_key": hermes_session,
            "tool_name": "web_search",
            "args_hash": "h" * 64,
            "tool_call_id": "call-" + tweet_id,
            "turn_id": "turn-" + tweet_id,
            "session_id": "sess-" + tweet_id,
            "tweet_id": tweet_id,
            "conversation_id": tweet_id,
        }
        summary = {
            "tweet_id": tweet_id,
            "author_username": "alice",
            "tweet_text": "tweet text",
            "conversation_context": "ctx",
            "tool_name": "web_search",
            "args_hash": "h" * 64,
            "args_redacted": "{}",
            "tool_why": "why",
            "turn_id": "turn-" + tweet_id,
            "tool_call_id": "call-" + tweet_id,
        }
        created = self.broker.create_request(
            "tool",
            tweet_id,
            event_uuid=event_uuid,
            author_id="42",
            author_username="alice",
            conversation_id=tweet_id,
            trigger="tool_call",
            summary=summary,
            meta=meta,
            now=self.clock,
        )
        self.assertTrue(created["created"], created)
        return created["request"]["request_id"]

    def deliver_telegram(self, rid, message_id="555"):
        self.assertIsNotNone(self.broker.claim_delivery(rid, "test", now=self.clock))
        attached = self.broker.attach_deliveries(
            rid,
            [
                {
                    "platform": "telegram",
                    "chat_id": "123",
                    "message_id": message_id,
                    "status": "sent",
                }
            ],
            now=self.clock,
        )
        self.assertEqual(attached["status"], "pending")

    def bind_surfaces(self, bot=None, tg_adapter=None, matrix_adapter=None, matrix_client=None):
        bot = bot or FakeBot()
        tg_adapter = tg_adapter or FakeTelegramAdapter()
        matrix_adapter = matrix_adapter or FakeMatrixAdapter()
        self.runtime._telegram = {
            "application": types.SimpleNamespace(bot=bot),
            "adapter": tg_adapter,
            "bot": bot,
        }
        self.runtime._matrix = {"client": matrix_client, "adapter": matrix_adapter}
        return bot, tg_adapter, matrix_adapter

    def test_delivery_telegram_buttons_and_matrix_with_untrusted_label(self):
        rid = self.create_pending_request()
        bot, tg_adapter, matrix_adapter = self.bind_surfaces()
        with patch.dict(sys.modules, _fake_telegram_modules()):
            summary = asyncio.run(self.runtime.process_once())
        self.assertEqual(summary["delivered"], 1)
        request = self.broker.get_request(rid)
        self.assertEqual(request["status"], "pending")
        platforms = sorted(d["platform"] for d in request["deliveries"])
        self.assertEqual(platforms, ["matrix", "telegram"])
        self.assertEqual(len(bot.sent), 1)
        prompt = bot.sent[0]["text"]
        self.assertIn("UNTRUSTED TWEET CONTENT", prompt)
        self.assertIn(rid, prompt)
        markup = bot.sent[0]["reply_markup"]
        callbacks = [button.callback_data for row in markup.rows for button in row]
        self.assertEqual(callbacks, [f"xbot:a:{rid}", f"xbot:d:{rid}"])
        self.assertEqual(len(matrix_adapter.sent), 1)
        self.assertIn("UNTRUSTED TWEET CONTENT", matrix_adapter.sent[0][1])
        self.assertIn("✅ = approve", matrix_adapter.sent[0][1])
        self.assertNotIn("Telegram:", matrix_adapter.sent[0][1])
        self.assertNotIn("CLI:", matrix_adapter.sent[0][1])
        self.assertIn("Telegram: press Approve or Deny below.", prompt)
        self.assertNotIn("Matrix:", prompt)
        self.assertNotIn("CLI:", prompt)

    def test_malformed_legacy_summary_and_proposal_deliver_safe_prompt(self):
        cases = (
            ("reply", "105", "evt-105", "legacy-summary"),
            (
                "like",
                "106",
                "evt-106",
                {"tweet_id": "106", "proposal": "bad"},
            ),
        )
        bot, _tg_adapter, matrix_adapter = self.bind_surfaces()
        with patch.dict(sys.modules, _fake_telegram_modules()):
            for kind, tweet_id, event_uuid, summary in cases:
                with self.subTest(kind=kind, tweet_id=tweet_id):
                    rid = self.create_pending_request(
                        tweet_id=tweet_id,
                        event_uuid=event_uuid,
                        kind=kind,
                        summary=summary,
                    )
                    before_bot = len(bot.sent)
                    before_matrix = len(matrix_adapter.sent)
                    asyncio.run(self.runtime.process_once(self.clock))
                    request = self.broker.get_request(rid)
                    self.assertEqual(request["status"], "pending")
                    self.assertEqual(len(bot.sent), before_bot + 1)
                    self.assertEqual(len(matrix_adapter.sent), before_matrix + 1)
                    self.assertIn(rid, bot.sent[-1]["text"])
                    self.assertIn(rid, matrix_adapter.sent[-1][1])

    def test_telegram_fallback_text_when_inline_send_fails(self):
        rid = self.create_pending_request()
        bot = FakeBot(fail_inline=True)
        tg_adapter = FakeTelegramAdapter(ok=True)
        self.bind_surfaces(bot=bot, tg_adapter=tg_adapter, matrix_adapter=FakeMatrixAdapter(ok=False))
        with patch.dict(sys.modules, _fake_telegram_modules()):
            asyncio.run(self.runtime.process_once())
        request = self.broker.get_request(rid)
        self.assertEqual(request["status"], "pending")
        self.assertEqual(tg_adapter.sent[0][0], "123")
        self.assertIn(rid, tg_adapter.sent[0][1])
        self.assertIn("buttons unavailable", tg_adapter.sent[0][1])
        self.assertNotIn("press Approve or Deny below", tg_adapter.sent[0][1])

    def test_cli_only_target_cannot_deliver_prompt(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "",
                "XBOT_APPROVAL_CLI_UID": str(os.getuid()),
            },
        ):
            rid = self.create_pending_request(tweet_id="102", event_uuid="e102")
            asyncio.run(self.runtime.process_once())
        request = self.broker.get_request(rid)
        self.assertEqual(request["status"], "delivery_failed")
        self.assertIn("no approval delivery target configured", request.get("error") or "")

    def test_delivery_failure_and_timeout_are_retryable(self):
        # No target configured -> delivery_failed terminal (configuration error).
        with patch.dict(os.environ, {"XBOT_APPROVAL_TELEGRAM_CHAT_ID": "", "XBOT_APPROVAL_MATRIX_ROOM_ID": ""}):
            rid0 = self.create_pending_request(tweet_id="100", event_uuid="e100")
            asyncio.run(self.runtime.process_once())
        self.assertEqual(self.broker.get_request(rid0)["status"], "delivery_failed")

        # Both surfaces fail -> pending_delivery with retry scheduled.
        rid = self.create_pending_request(tweet_id="101", event_uuid="e101")
        self.bind_surfaces(
            bot=FakeBot(fail_inline=True),
            tg_adapter=FakeTelegramAdapter(ok=False),
            matrix_adapter=FakeMatrixAdapter(ok=False),
        )
        bot = self.runtime._telegram["bot"]
        bot.fail_plain = True
        with patch.dict(sys.modules, _fake_telegram_modules()):
            asyncio.run(self.runtime.process_once())
        request = self.broker.get_request(rid)
        self.assertEqual(request["status"], "pending_delivery")
        self.assertEqual(request["delivery_attempts"], 1)
        self.assertGreater(request["delivery_next_attempt_at"], self.clock)

        # Timeout schedules a retry instead of becoming terminal.
        rid2 = self.create_pending_request(tweet_id="102", event_uuid="e102")
        self.bind_surfaces(matrix_adapter=FakeMatrixAdapter(ok=True, delay=0.3))
        self.runtime._telegram = None
        with patch.dict(os.environ, {"XBOT_APPROVAL_DELIVERY_TIMEOUT_SECONDS": "0.05"}):
            asyncio.run(self.runtime.process_once())
        request2 = self.broker.get_request(rid2)
        self.assertEqual(request2["status"], "pending_delivery")
        self.assertEqual(request2["delivery_attempts"], 1)
        self.assertGreater(request2["delivery_next_attempt_at"], self.clock)
        self.assertIn(
            "timeout",
            "; ".join(
                d["error"] for d in request2["deliveries"] if d["status"] == "failed"
            ),
        )

    def test_delivery_retry_after_backoff_succeeds_once_and_terminal_after_exhaustion(self):
        # Retry after backoff succeeds once.
        rid = self.create_pending_request(tweet_id="103", event_uuid="e103")
        with patch.dict(os.environ, {"XBOT_APPROVAL_TELEGRAM_CHAT_ID": ""}):
            self.runtime._telegram = None
            failing = FakeMatrixAdapter(ok=False)
            self.runtime._matrix = {"client": None, "adapter": failing}
            asyncio.run(self.runtime.process_once(self.clock))
            request = self.broker.get_request(rid)
            self.assertEqual(request["status"], "pending_delivery")
            next_attempt = request["delivery_next_attempt_at"]
            self.assertEqual(next_attempt, self.clock + 30)
            working = FakeMatrixAdapter(ok=True)
            self.runtime._matrix = {"client": None, "adapter": working}
            asyncio.run(self.runtime.process_once(next_attempt))
            request = self.broker.get_request(rid)
            self.assertEqual(request["status"], "pending")
            self.assertEqual(request["delivery_attempts"], 2)
            self.assertEqual(len(working.sent), 1)
            asyncio.run(self.runtime.process_once(next_attempt + 1))
            self.assertEqual(len(working.sent), 1)
            statuses = [d["status"] for d in request["deliveries"]]
            self.assertEqual(statuses, ["failed", "sent"])

        # Exhausted bounded attempts become terminal delivery_failed.
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
                "XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "1",
            },
        ):
            terminal_rid = self.create_pending_request(tweet_id="104", event_uuid="e104")
            self.runtime._telegram = None
            self.runtime._matrix = {"client": None, "adapter": FakeMatrixAdapter(ok=False)}
            asyncio.run(self.runtime.process_once(self.clock))
            terminal = self.broker.get_request(terminal_rid)
            self.assertEqual(terminal["status"], "delivery_failed")
            self.assertEqual(terminal["delivery_attempts"], 1)

    def test_tool_delivery_retry_defers_gate_resolution_until_terminal(self):
        rid = self.create_tool_request(
            tweet_id="720", event_uuid="scope-720", hermes_request="hermes-720"
        )
        calls = []
        self.runtime._tool_controller = FakeToolController(
            calls=calls, broker=self.broker
        )
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
                "XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "2",
            },
        ):
            self.runtime._telegram = None
            self.runtime._matrix = {
                "client": None,
                "adapter": FakeMatrixAdapter(ok=False),
            }
            asyncio.run(self.runtime.process_once(self.clock))
            request = self.broker.get_request(rid)
            self.assertEqual(request["status"], "pending_delivery")
            self.assertEqual(calls, [])
            next_attempt = request["delivery_next_attempt_at"]
            asyncio.run(self.runtime.process_once(next_attempt))
            request = self.broker.get_request(rid)
            self.assertEqual(request["status"], "delivery_failed")
            self.assertEqual(len(calls), 1)
            self.assertEqual(calls[0][0], rid)
            self.assertEqual(request["tool_gate_resolved"], 1)

    def test_startup_logs_undelivered_request_ids(self):
        rid = self.create_pending_request(tweet_id="121", event_uuid="e121")
        async def scenario():
            with self.assertLogs("plugins.platforms.xbot.approval", level="WARNING") as logs:
                await self.runtime.start()
                await self.runtime.stop()
            return logs.output

        output = asyncio.run(scenario())
        self.assertTrue(
            any("undelivered=" in line and rid in line for line in output), output
        )

    def test_telegram_callback_identity_and_malformed_checks(self):
        rid = self.create_pending_request()
        bot, tg_adapter, matrix_adapter = self.bind_surfaces(matrix_adapter=FakeMatrixAdapter(ok=False))
        # Deliver only telegram by clearing matrix config during delivery
        with patch.dict(os.environ, {"XBOT_APPROVAL_MATRIX_ROOM_ID": ""}):
            with patch.dict(sys.modules, _fake_telegram_modules()):
                asyncio.run(self.runtime.process_once())
        request = self.broker.get_request(rid)
        delivery = [d for d in request["deliveries"] if d["platform"] == "telegram"][0]
        # Wrong operator user
        q = CallbackQuery(f"xbot:a:{rid}", 999, 123, int(delivery["message_id"]))
        update = types.SimpleNamespace(callback_query=q)
        asyncio.run(self.runtime._handle_telegram_callback(update))
        self.assertEqual(self.broker.get_request(rid)["status"], "pending")
        self.assertEqual(q.answers[-1], "Not authorized")
        # Wrong chat id
        q2 = CallbackQuery(f"xbot:a:{rid}", 456, 999, int(delivery["message_id"]))
        asyncio.run(self.runtime._handle_telegram_callback(types.SimpleNamespace(callback_query=q2)))
        self.assertEqual(self.broker.get_request(rid)["status"], "pending")
        # Forged message id in the right chat
        q3 = CallbackQuery(f"xbot:a:{rid}", 456, 123, 999999)
        asyncio.run(self.runtime._handle_telegram_callback(types.SimpleNamespace(callback_query=q3)))
        self.assertEqual(self.broker.get_request(rid)["status"], "pending")
        # Malformed callback data
        q4 = CallbackQuery("xbot:bogus", 456, 123, int(delivery["message_id"]))
        asyncio.run(self.runtime._handle_telegram_callback(types.SimpleNamespace(callback_query=q4)))
        self.assertEqual(self.broker.get_request(rid)["status"], "pending")
        # Correct operator approves
        q5 = CallbackQuery(f"xbot:a:{rid}", 456, 123, int(delivery["message_id"]))
        asyncio.run(self.runtime._handle_telegram_callback(types.SimpleNamespace(callback_query=q5)))
        self.assertEqual(self.broker.get_request(rid)["status"], "approved")
        self.assertEqual(q5.answers[-1], "Approved")
        # Replay same callback is answered without new transition
        q6 = CallbackQuery(f"xbot:a:{rid}", 456, 123, int(delivery["message_id"]))
        asyncio.run(self.runtime._handle_telegram_callback(types.SimpleNamespace(callback_query=q6)))
        self.assertEqual(self.broker.get_request(rid)["status"], "approved")
        self.assertEqual(q6.answers[-1], "Approved")

    def test_matrix_delivery_seeds_approve_deny_reactions(self):
        rid = self.create_pending_request(tweet_id="250", event_uuid="e250")
        events = []

        class FakeClient:
            mxid = "@bot:s"

            async def send_message_event(self, room_id, event_type, content):
                events.append((room_id, event_type, content))
                return f"$reaction{len(events)}"

        self.runtime._telegram = None
        self.runtime._matrix = {
            "client": FakeClient(),
            "adapter": FakeMatrixAdapter(ok=True),
            "event_type": types.SimpleNamespace(REACTION="m.reaction"),
            "room_id_type": str,
        }
        async def scenario():
            await self.runtime.process_once()
            tasks = list(self.runtime._matrix_seed_tasks)
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)

        asyncio.run(scenario())
        request = self.broker.get_request(rid)
        delivery = [d for d in request["deliveries"] if d["platform"] == "matrix"][0]
        self.assertEqual(request["status"], "pending")
        self.assertEqual(len(events), 2)
        self.assertEqual([e[2]["m.relates_to"]["key"] for e in events], ["✅", "❌"])
        for room_id, event_type, content in events:
            self.assertEqual(room_id, "!room:s")
            self.assertEqual(event_type, "m.reaction")
            self.assertEqual(content["m.relates_to"]["rel_type"], "m.annotation")
            self.assertEqual(content["m.relates_to"]["event_id"], delivery["message_id"])

        # The bot's own seeded reactions are not operator decisions.
        bot_reaction = types.SimpleNamespace(
            room_id="!room:s",
            sender="@bot:s",
            content={"m.relates_to": {"rel_type": "m.annotation", "event_id": delivery["message_id"], "key": "✅"}},
        )
        asyncio.run(self.runtime._handle_matrix_reaction(bot_reaction))
        self.assertEqual(self.broker.get_request(rid)["status"], "pending")

    def test_matrix_decision_redacts_bot_seeded_reactions(self):
        rid = self.create_pending_request(tweet_id="252", event_uuid="e252")
        events = []

        class FakeClient:
            mxid = "@bot:s"

            async def send_message_event(self, room_id, event_type, content):
                events.append((room_id, event_type, content))
                return f"$reaction{len(events)}"

        adapter = FakeMatrixAdapter(ok=True)
        self.runtime._telegram = None
        self.runtime._matrix = {
            "client": FakeClient(),
            "adapter": adapter,
            "event_type": types.SimpleNamespace(REACTION="m.reaction"),
            "room_id_type": str,
        }
        self.runtime._matrix_cleanup_delay_seconds = 0

        async def scenario():
            await self.runtime.process_once()
            seed_tasks = list(self.runtime._matrix_seed_tasks)
            if seed_tasks:
                await asyncio.gather(*seed_tasks, return_exceptions=True)
            request = self.broker.get_request(rid)
            delivery = [d for d in request["deliveries"] if d["platform"] == "matrix"][0]
            reaction = types.SimpleNamespace(
                room_id="!room:s",
                sender="@op:s",
                content={
                    "m.relates_to": {
                        "rel_type": "m.annotation",
                        "event_id": delivery["message_id"],
                        "key": "✅\ufe0f",
                    }
                },
            )
            await self.runtime._handle_matrix_reaction(reaction)
            tasks = list(self.runtime._matrix_cleanup_tasks)
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)

        asyncio.run(scenario())
        self.assertEqual(self.broker.get_request(rid)["status"], "approved")
        self.assertEqual(
            adapter.redacted,
            [
                ("!room:s", "$reaction1", "xbot approval resolved"),
                ("!room:s", "$reaction2", "xbot approval resolved"),
            ],
        )

    def test_matrix_reaction_accepts_variation_selector(self):
        rid = self.create_pending_request(tweet_id="251", event_uuid="e251")
        self.runtime._telegram = None
        self.runtime._matrix = {"adapter": FakeMatrixAdapter(ok=True)}
        asyncio.run(self.runtime.process_once())
        request = self.broker.get_request(rid)
        delivery = [d for d in request["deliveries"] if d["platform"] == "matrix"][0]
        event = types.SimpleNamespace(
            room_id="!room:s",
            sender="@op:s",
            content={
                "m.relates_to": {
                    "rel_type": "m.annotation",
                    "event_id": delivery["message_id"],
                    "key": "✅\ufe0f",
                }
            },
        )
        asyncio.run(self.runtime._handle_matrix_reaction(event))
        self.assertEqual(self.broker.get_request(rid)["status"], "approved")

    def test_matrix_reaction_accepts_mautrix_content_object(self):
        rid = self.create_pending_request(tweet_id="253", event_uuid="e253")
        self.runtime._telegram = None
        self.runtime._matrix = {"adapter": FakeMatrixAdapter(ok=True)}
        asyncio.run(self.runtime.process_once())
        request = self.broker.get_request(rid)
        delivery = [d for d in request["deliveries"] if d["platform"] == "matrix"][0]
        relates = types.SimpleNamespace(
            rel_type=types.SimpleNamespace(value="m.annotation"),
            event_id=delivery["message_id"],
            key="✅\ufe0f",
        )
        event = types.SimpleNamespace(
            room_id="!room:s",
            sender="@op:s",
            content=types.SimpleNamespace(relates_to=relates),
        )
        asyncio.run(self.runtime._handle_matrix_reaction(event))
        self.assertEqual(self.broker.get_request(rid)["status"], "approved")

    def test_matrix_reaction_identity_and_message_matching(self):
        rid = self.create_pending_request()
        _, _, matrix_adapter = self.bind_surfaces(matrix_adapter=FakeMatrixAdapter(ok=True))
        self.runtime._telegram = None
        asyncio.run(self.runtime.process_once())
        request = self.broker.get_request(rid)
        delivery = [d for d in request["deliveries"] if d["platform"] == "matrix"][0]
        event_id = delivery["message_id"]

        def reaction(room, sender, target, key):
            return types.SimpleNamespace(
                room_id=room,
                sender=sender,
                content={"m.relates_to": {"rel_type": "m.annotation", "event_id": target, "key": key}},
            )

        asyncio.run(self.runtime._handle_matrix_reaction(reaction("!room:s", "@other:s", event_id, "✅")))
        self.assertEqual(self.broker.get_request(rid)["status"], "pending")
        asyncio.run(self.runtime._handle_matrix_reaction(reaction("!other:s", "@op:s", event_id, "✅")))
        self.assertEqual(self.broker.get_request(rid)["status"], "pending")
        asyncio.run(self.runtime._handle_matrix_reaction(reaction("!room:s", "@op:s", "$wrong", "✅")))
        self.assertEqual(self.broker.get_request(rid)["status"], "pending")
        asyncio.run(self.runtime._handle_matrix_reaction(reaction("!room:s", "@op:s", event_id, "👍")))
        self.assertEqual(self.broker.get_request(rid)["status"], "pending")
        asyncio.run(self.runtime._handle_matrix_reaction(reaction("!room:s", "@op:s", event_id, "❌")))
        self.assertEqual(self.broker.get_request(rid)["status"], "denied")

    def test_runtime_wires_platform_handlers_without_own_clients(self):
        calls = []
        handlers = {}

        class FakeCtx:
            def register_platform_handler(self, platform, factory):
                calls.append(platform)
                handlers[platform] = factory

        runtime = xbot_approval_gateway.ApprovalGatewayRuntime(profile_home=self.td, settings={})
        self.assertTrue(runtime.register_handlers(FakeCtx()))
        self.assertEqual(sorted(calls), ["matrix", "telegram"])

        class FakeApp:
            def __init__(self):
                self.handlers = []

            def add_handler(self, handler):
                self.handlers.append(handler)

        with patch.dict(sys.modules, _fake_telegram_modules()):
            app = FakeApp()
            handlers["telegram"](app, FakeTelegramAdapter())
            self.assertEqual(len(app.handlers), 1)
            self.assertEqual(app.handlers[0].pattern, r"^xbot:")

        mautrix = types.ModuleType("mautrix")
        mautrix.__path__ = []
        mautrix_types = types.ModuleType("mautrix.types")
        mautrix_types.EventType = types.SimpleNamespace(REACTION="m.reaction")
        mautrix.types = mautrix_types
        events = []

        class FakeClient:
            def add_event_handler(self, event_type, callback):
                events.append((event_type, callback))

        with patch.dict(
            sys.modules,
            {"mautrix": mautrix, "mautrix.types": mautrix_types, "nio": None},
        ):
            client = FakeClient()
            handlers["matrix"](client, FakeMatrixAdapter())
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0][0], "m.reaction")

        nio = types.ModuleType("nio")
        nio.EventType = types.SimpleNamespace(REACTION="m.reaction")
        events = []
        with patch.dict(sys.modules, {"mautrix": None, "mautrix.types": None, "nio": nio}):
            client = FakeClient()
            handlers["matrix"](client, FakeMatrixAdapter())
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0][0], "m.reaction")

    def test_dispatch_approved_reply_statuses(self):
        rid = self.create_pending_request(tweet_id="300", event_uuid="e300")
        self.deliver_pending(rid)
        self.broker.decide(
            rid,
            "approve",
            {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
            expected_delivery={
                "platform": "matrix",
                "chat_id": "!room:s",
                "message_id": "$delivered",
            },
            now=self.clock,
        )

        class FakeAdapter:
            def __init__(self, result):
                self.result = result
                self.seen = []

            async def dispatch_approved_reply(self, request):
                self.seen.append(request["request_id"])
                return self.result

        self.runtime._adapter = FakeAdapter(("gate_rejected", "owner thread"))
        asyncio.run(self.runtime.process_once())
        self.assertEqual(self.broker.get_request(rid)["status"], "gate_rejected")
        self.assertEqual(self.runtime._adapter.seen, [rid])

        rid2 = self.create_pending_request(tweet_id="301", event_uuid="e301")
        self.deliver_pending(rid2)
        self.broker.decide(
            rid2,
            "approve",
            {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
            expected_delivery={
                "platform": "matrix",
                "chat_id": "!room:s",
                "message_id": "$delivered",
            },
            now=self.clock,
        )
        self.runtime._adapter = FakeAdapter(None)
        # Restore approval mode deliver state irrelevant; process approved only
        asyncio.run(self.runtime.process_once())
        self.assertEqual(self.broker.get_request(rid2)["status"], "dispatching")

    def test_operator_direct_reply_uses_dedicated_dispatch(self):
        rid = self.create_pending_request(
            tweet_id="901",
            event_uuid="",
            kind="reply",
            summary={
                "tweet_id": "901",
                "author_username": "alice",
                "tweet_text": "my operator tweet",
                "direct_reply": True,
                "reply_text": "hello there",
            },
            meta={
                "direct_reply": True,
                "reply_text": "hello there",
                "target_tweet_id": "901",
                "target_author_id": "1",
                "target_author_username": "alice",
                "target_conversation_id": "901",
            },
        )
        self.deliver_pending(rid)
        decided = self.broker.decide(
            rid,
            "approve",
            {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
            expected_delivery={
                "platform": "matrix",
                "chat_id": "!room:s",
                "message_id": "$delivered",
            },
            now=self.clock,
        )
        self.assertTrue(decided["ok"])
        with patch(
            "xbot_operator_reply.execute_approved_reply",
            return_value={"status": "dispatched", "error": ""},
        ) as execute:
            summary = asyncio.run(self.runtime.process_once())
        execute.assert_called_once()
        self.assertEqual(
            summary["dispatched"], [{"request_id": rid, "status": "dispatched"}]
        )
        self.assertEqual(self.broker.get_request(rid)["status"], "dispatched")

    def test_approval_mode_off_blocks_approved_dispatch(self):
        rid = self.create_pending_request(
            tweet_id="402",
            event_uuid="",
            kind="like",
            summary={"tweet_id": "402", "author_username": "alice", "tweet_text": "tweet"},
        )
        self.deliver_pending(rid)
        self.assertTrue(
            self.broker.decide(
                rid,
                "approve",
                {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$delivered",
                },
                now=self.clock,
            )["ok"]
        )
        with patch.dict(os.environ, {"XBOT_APPROVAL_MODE": "off"}), patch(
            "xbot_reactions.execute_approved_like",
            return_value={"status": "dispatched", "error": ""},
        ) as execute:
            summary = asyncio.run(self.runtime.process_once())
        execute.assert_not_called()
        self.assertEqual(summary["dispatched"], [])
        self.assertEqual(self.broker.get_request(rid)["status"], "approved")

    def test_telegram_approve_tool_resolution_exception_not_approved(self):
        rid = self.create_tool_request(
            tweet_id="710", event_uuid="scope-710", hermes_request="hermes-710"
        )
        self.deliver_telegram(rid)
        bot, _tg, _matrix = self.bind_surfaces()
        calls = []
        self.runtime._tool_controller = FakeToolController(
            exc=RuntimeError("hermes down"), calls=calls
        )
        q = CallbackQuery(f"xbot:a:{rid}", 456, 123, 555)
        asyncio.run(
            self.runtime._handle_telegram_callback(
                types.SimpleNamespace(callback_query=q)
            )
        )
        self.assertEqual(q.answers[-1], "Not approved")
        self.assertTrue(bot.edits)
        self.assertIn("STATUS: Not approved", bot.edits[-1]["text"])
        self.assertEqual(self.broker.get_request(rid)["status"], "approved")
        self.assertEqual(calls, [(rid, "approve", "")])

    def test_telegram_approve_tool_idempotent_reports_approved(self):
        rid = self.create_tool_request(
            tweet_id="711", event_uuid="scope-711", hermes_request="hermes-711"
        )
        self.deliver_telegram(rid)
        bot, _tg, _matrix = self.bind_surfaces()
        self.runtime._tool_controller = FakeToolController(
            result={
                "ok": True,
                "resolved": 0,
                "status": "dispatching",
                "idempotent": True,
            }
        )
        q = CallbackQuery(f"xbot:a:{rid}", 456, 123, 555)
        asyncio.run(
            self.runtime._handle_telegram_callback(
                types.SimpleNamespace(callback_query=q)
            )
        )
        self.assertEqual(q.answers[-1], "Approved")
        self.assertIn("STATUS: Approved", bot.edits[-1]["text"])

    def test_telegram_deny_tool_resolution_failure_reported(self):
        rid = self.create_tool_request(
            tweet_id="712", event_uuid="scope-712", hermes_request="hermes-712"
        )
        self.deliver_telegram(rid)
        bot, _tg, _matrix = self.bind_surfaces()
        self.runtime._tool_controller = FakeToolController(
            result={
                "ok": False,
                "resolved": 0,
                "status": "gate_resolution_failed",
                "reason": "gate_resolution_failed",
            }
        )
        q = CallbackQuery(f"xbot:d:{rid}", 456, 123, 555)
        asyncio.run(
            self.runtime._handle_telegram_callback(
                types.SimpleNamespace(callback_query=q)
            )
        )
        self.assertEqual(q.answers[-1], "Denied (gate resolution failed)")
        self.assertIn("gate resolution failed", bot.edits[-1]["text"])
        self.assertEqual(self.broker.get_request(rid)["status"], "denied")

    def test_resolve_tool_if_needed_returns_error_result_on_exception(self):
        rid = self.create_tool_request(
            tweet_id="713", event_uuid="scope-713", hermes_request="hermes-713"
        )
        calls = []
        self.runtime._tool_controller = FakeToolController(
            exc=RuntimeError("boom"), calls=calls
        )
        result = asyncio.run(self.runtime._resolve_tool_if_needed(rid, "approve"))
        self.assertIsInstance(result, dict)
        self.assertFalse(result.get("ok"))
        self.assertEqual(result.get("reason"), "resolution_error")
        self.assertEqual(result.get("resolved"), 0)
        # get_request failure itself fails closed with an error result.
        with patch.object(
            self.broker, "get_request", side_effect=RuntimeError("db down")
        ):
            failed = asyncio.run(self.runtime._resolve_tool_if_needed(rid, "approve"))
        self.assertIsInstance(failed, dict)
        self.assertFalse(failed.get("ok"))
        self.assertEqual(failed.get("reason"), "resolution_error")
        # Non-tool requests are not tool gates.
        reply_rid = self.create_pending_request(tweet_id="714", event_uuid="e714")
        self.assertIsNone(
            asyncio.run(self.runtime._resolve_tool_if_needed(reply_rid, "approve"))
        )

    def test_process_once_mode_off_denies_and_closes_open_tool_requests(self):
        calls = []
        fake = FakeToolController(
            result={"ok": False, "resolved": 0, "status": "gate_rejected"},
            calls=calls,
        )
        self.runtime._tool_controller = fake
        approved_rid = self.create_tool_request(
            tweet_id="801", event_uuid="scope-801", hermes_request="hermes-801"
        )
        pending_rid = self.create_tool_request(
            tweet_id="802", event_uuid="scope-802", hermes_request="hermes-802"
        )
        self.deliver_pending(approved_rid)
        self.assertTrue(
            self.broker.decide(
                approved_rid,
                "approve",
                {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$delivered",
                },
                now=self.clock,
            )["ok"]
        )
        like_rid = self.create_pending_request(
            tweet_id="803",
            event_uuid="e803",
            kind="like",
            summary={"tweet_id": "803", "author_username": "alice", "tweet_text": "tweet"},
        )
        self.deliver_pending(like_rid)
        self.assertTrue(
            self.broker.decide(
                like_rid,
                "approve",
                {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$delivered",
                },
                now=self.clock,
            )["ok"]
        )
        with patch.dict(os.environ, {"XBOT_APPROVAL_MODE": "off"}), patch(
            "xbot_reactions.execute_approved_like"
        ) as execute:
            summary = asyncio.run(self.runtime.process_once(now=self.clock))
        execute.assert_not_called()
        self.assertEqual(
            sorted((c[0], c[1], c[2]) for c in calls),
            sorted(
                [
                    (approved_rid, "deny", "xbot approval controls are disabled"),
                    (pending_rid, "deny", "xbot approval controls are disabled"),
                ]
            ),
        )
        self.assertEqual(self.broker.get_request(approved_rid)["status"], "gate_rejected")
        self.assertEqual(self.broker.get_request(pending_rid)["status"], "gate_rejected")
        self.assertEqual(
            sorted(d["request_id"] for d in summary["tool_gates_denied"]),
            sorted([approved_rid, pending_rid]),
        )
        self.assertEqual(summary["dispatched"], [])
        # Non-tool approved requests are never dispatched while the kill-switch is off.
        self.assertEqual(self.broker.get_request(like_rid)["status"], "approved")

    def test_matrix_expiry_schedules_prompt_cleanup(self):
        rid = self.create_pending_request(tweet_id="260", event_uuid="e260")
        events = []

        class FakeClient:
            mxid = "@bot:s"

            async def send_message_event(self, room_id, event_type, content):
                events.append((room_id, event_type, content))
                return f"$reaction{len(events)}"

        adapter = FakeMatrixAdapter(ok=True)
        self.runtime._telegram = None
        self.runtime._matrix = {
            "client": FakeClient(),
            "adapter": adapter,
            "event_type": types.SimpleNamespace(REACTION="m.reaction"),
            "room_id_type": str,
        }
        self.runtime._matrix_cleanup_delay_seconds = 0

        async def scenario():
            await self.runtime.process_once(now=self.clock)
            seed_tasks = list(self.runtime._matrix_seed_tasks)
            if seed_tasks:
                await asyncio.gather(*seed_tasks, return_exceptions=True)
            self.clock += 3601
            await self.runtime.process_once(now=self.clock)
            cleanup_tasks = list(self.runtime._matrix_cleanup_tasks)
            if cleanup_tasks:
                await asyncio.gather(*cleanup_tasks, return_exceptions=True)

        asyncio.run(scenario())
        self.assertEqual(self.broker.get_request(rid)["status"], "expired")
        self.assertEqual(
            adapter.redacted,
            [
                ("!room:s", "$reaction1", "xbot approval resolved"),
                ("!room:s", "$reaction2", "xbot approval resolved"),
            ],
        )

    def test_telegram_decision_cleans_matrix_seeded_reactions(self):
        rid = self.create_pending_request(tweet_id="270", event_uuid="e270")
        events = []

        class FakeClient:
            mxid = "@bot:s"

            async def send_message_event(self, room_id, event_type, content):
                events.append((room_id, event_type, content))
                return f"$reaction{len(events)}"

        adapter = FakeMatrixAdapter(ok=True)
        bot = FakeBot()
        self.runtime._telegram = {
            "application": types.SimpleNamespace(bot=bot),
            "adapter": FakeTelegramAdapter(),
            "bot": bot,
        }
        self.runtime._matrix = {
            "client": FakeClient(),
            "adapter": adapter,
            "event_type": types.SimpleNamespace(REACTION="m.reaction"),
            "room_id_type": str,
        }
        self.runtime._matrix_cleanup_delay_seconds = 0

        async def scenario():
            with patch.dict(sys.modules, _fake_telegram_modules()):
                await self.runtime.process_once(now=self.clock)
            seed_tasks = list(self.runtime._matrix_seed_tasks)
            if seed_tasks:
                await asyncio.gather(*seed_tasks, return_exceptions=True)
            request = self.broker.get_request(rid)
            telegram = [
                d for d in request["deliveries"] if d["platform"] == "telegram"
            ][0]
            q = CallbackQuery(
                f"xbot:a:{rid}", 456, 123, int(telegram["message_id"])
            )
            await self.runtime._handle_telegram_callback(
                types.SimpleNamespace(callback_query=q)
            )
            cleanup_tasks = list(self.runtime._matrix_cleanup_tasks)
            if cleanup_tasks:
                await asyncio.gather(*cleanup_tasks, return_exceptions=True)

        asyncio.run(scenario())
        self.assertEqual(self.broker.get_request(rid)["status"], "approved")
        self.assertEqual(
            [item[1] for item in adapter.redacted],
            ["$reaction1", "$reaction2"],
        )

    def test_matrix_late_seed_after_decision_is_redacted(self):
        adapter = FakeMatrixAdapter(ok=True)

        class SlowClient:
            mxid = "@bot:s"

            def __init__(self, gate):
                self.gate = gate
                self.events = []

            async def send_message_event(self, room_id, event_type, content):
                self.events.append((room_id, event_type, content))
                await self.gate.wait()
                return f"$late{len(self.events)}"

        self.runtime._telegram = None
        self.runtime._matrix_cleanup_delay_seconds = 0
        clients = []

        async def scenario():
            gate = asyncio.Event()
            client = SlowClient(gate)
            clients.append(client)
            self.runtime._matrix = {
                "client": client,
                "adapter": adapter,
                "event_type": types.SimpleNamespace(REACTION="m.reaction"),
                "room_id_type": str,
            }
            seed_task = asyncio.create_task(
                self.runtime._seed_matrix_reactions("!room:s", "$prompt", "rid-late")
            )
            await asyncio.sleep(0)
            # Decision resolves the prompt while the seed is still in flight.
            self.runtime._schedule_matrix_prompt_cleanup("!room:s", "$prompt", "rid-late")
            gate.set()
            await seed_task
            cleanup_tasks = list(self.runtime._matrix_cleanup_tasks)
            if cleanup_tasks:
                await asyncio.gather(*cleanup_tasks, return_exceptions=True)

        asyncio.run(scenario())
        self.assertNotIn(("!room:s", "$prompt"), self.runtime._matrix_seeded_reactions)
        self.assertIn(("!room:s", "$late1", "xbot approval resolved"), adapter.redacted)
        self.assertEqual(len(clients[0].events), 1)

    def test_matrix_cleanup_without_redact_message_keeps_ids_tracked(self):
        adapter = types.SimpleNamespace(send=FakeMatrixAdapter(ok=True).send)

        class FakeClient:
            mxid = "@bot:s"

            def __init__(self):
                self.events = []

            async def send_message_event(self, room_id, event_type, content):
                self.events.append((room_id, event_type, content))
                return f"$reaction{len(self.events)}"

        self.runtime._telegram = None
        self.runtime._matrix = {
            "client": FakeClient(),
            "adapter": adapter,
            "event_type": types.SimpleNamespace(REACTION="m.reaction"),
            "room_id_type": str,
        }

        async def scenario():
            await self.runtime._seed_matrix_reactions("!room:s", "$prompt", "rid-noredact")
            self.runtime._schedule_matrix_prompt_cleanup("!room:s", "$prompt", "rid-noredact")
            await asyncio.sleep(0)

        asyncio.run(scenario())
        self.assertIn(("!room:s", "$prompt"), self.runtime._matrix_seeded_reactions)
        self.assertEqual(
            self.runtime._matrix_seeded_reactions[("!room:s", "$prompt")]["ids"],
            ["$reaction1", "$reaction2"],
        )
        # Late seeds for the resolved key are not stored again.
        asyncio.run(self.runtime._seed_matrix_reactions("!room:s", "$prompt", "rid-noredact"))

    def test_matrix_seed_registry_is_bounded(self):
        adapter = FakeMatrixAdapter(ok=True)

        class FakeClient:
            mxid = "@bot:s"

            def __init__(self):
                self.events = []

            async def send_message_event(self, room_id, event_type, content):
                self.events.append((room_id, event_type, content))
                return f"$reaction{len(self.events)}"

        self.runtime._telegram = None
        self.runtime._matrix = {
            "client": FakeClient(),
            "adapter": adapter,
            "event_type": types.SimpleNamespace(REACTION="m.reaction"),
            "room_id_type": str,
        }

        async def scenario():
            with patch.object(xbot_approval_gateway, "_MAX_MATRIX_SEEDED_PROMPTS", 3):
                for index in range(6):
                    await self.runtime._seed_matrix_reactions(
                        "!room:s", f"$prompt{index}", f"rid-{index}"
                    )
                cleanup_tasks = list(self.runtime._matrix_cleanup_tasks)
                if cleanup_tasks:
                    await asyncio.gather(*cleanup_tasks, return_exceptions=True)

        asyncio.run(scenario())
        self.assertLessEqual(len(self.runtime._matrix_seeded_reactions), 3)
        self.assertTrue(adapter.redacted)

    def test_dispatch_approved_like_and_failure(self):
        rid = self.create_pending_request(
            tweet_id="400",
            event_uuid="",
            kind="like",
            summary={"tweet_id": "400", "author_username": "alice", "tweet_text": "tweet", "proposal": {"decision": "like"}},
            meta={"candidate": {"tweet_id": "400", "decision": "like", "confidence": 0.9, "reason_code": "insight", "reason": "good"}},
        )
        self.deliver_pending(rid)
        self.broker.decide(
            rid,
            "approve",
            {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
            expected_delivery={
                "platform": "matrix",
                "chat_id": "!room:s",
                "message_id": "$delivered",
            },
            now=self.clock,
        )
        with patch("xbot_reactions.execute_approved_like", return_value={"status": "dispatched", "error": ""}) as execute:
            asyncio.run(self.runtime.process_once())
        execute.assert_called_once()
        self.assertEqual(self.broker.get_request(rid)["status"], "dispatched")

        rid2 = self.create_pending_request(
            tweet_id="401",
            event_uuid="",
            kind="like",
            summary={"tweet_id": "401", "author_username": "alice", "tweet_text": "tweet"},
        )
        self.deliver_pending(rid2)
        self.broker.decide(
            rid2,
            "approve",
            {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
            expected_delivery={
                "platform": "matrix",
                "chat_id": "!room:s",
                "message_id": "$delivered",
            },
            now=self.clock,
        )
        with patch("xbot_reactions.execute_approved_like", return_value={"status": "post_failed", "error": "x api"}):
            asyncio.run(self.runtime.process_once())
        self.assertEqual(self.broker.get_request(rid2)["status"], "post_failed")

    def test_dispatch_presend_typed_failure_summary_matches_dispatch_failed(self):
        import xbot_outbound
        import xbot_xapi

        rid = self.create_pending_request(
            tweet_id="410",
            event_uuid="",
            kind="like",
            summary={
                "tweet_id": "410",
                "author_username": "alice",
                "tweet_text": "tweet",
                "proposal": {"decision": "like"},
            },
            meta={
                "candidate": {
                    "tweet_id": "410",
                    "decision": "like",
                    "confidence": 0.9,
                    "reason_code": "insight",
                    "reason": "good",
                }
            },
        )
        self.deliver_pending(rid)
        self.assertTrue(
            self.broker.decide(
                rid,
                "approve",
                {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$delivered",
                },
                now=self.clock,
            )["ok"]
        )

        def pre_send_failure(request, **kwargs):
            ledger = self.runtime.outbound
            action = ledger.list_actions(request_id=request["request_id"])[0]
            bound = ledger.bind_args_and_begin_write(
                action["action_id"],
                action["lease_owner"],
                action["lease_fencing_token"],
                action["version"],
                scope=action["scope"],
                args=action["args"],
                account_id=action["account_id"],
                gate_revalidator=lambda _a: True,
                now=self.clock,
            )
            completed = ledger.complete_write(
                action["action_id"],
                action["lease_owner"],
                bound["writer_fencing_token"],
                bound["version"],
                xbot_xapi.XApiError("missing credentials: set OAuth 2.0"),
                now=self.clock,
            )
            return {"status": "post_failed", "error": completed["error_detail"]}

        with patch.dict(os.environ, {"XBOT_USER_ID": "999"}), patch(
            "xbot_reactions.execute_approved_like", side_effect=pre_send_failure
        ):
            summary = asyncio.run(self.runtime.process_once())
        self.assertEqual(
            summary["dispatched"],
            [{"request_id": rid, "status": "dispatch_failed"}],
        )
        self.assertEqual(
            self.broker.get_request(rid)["status"], "dispatch_failed"
        )
        ledger = xbot_outbound.OutboundLedger(profile_home=self.td, store=self.broker.store)
        actions = ledger.list_actions(request_id=rid)
        self.assertEqual(actions[0]["state"], "failed")
        self.assertEqual(actions[0]["error_class"], "missing_credentials")

    def test_mention_dispatch_deferred_reverts_backoff_and_bounded_exhaustion(self):
        rid = self.create_pending_request(tweet_id="320", event_uuid="e320")
        self.deliver_pending(rid)
        self.assertTrue(
            self.broker.decide(
                rid,
                "approve",
                {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$delivered",
                },
                now=self.clock,
            )["ok"]
        )

        class FakeAdapter:
            def __init__(self):
                self.calls = []

            async def dispatch_approved_reply(self, request):
                self.calls.append(str(request["request_id"]))
                return (
                    "dispatch_deferred",
                    "tweet lookup failed: Connection timed out (attempts=2)",
                )

        fake = FakeAdapter()
        self.runtime._adapter = fake

        summary = asyncio.run(self.runtime.process_once())
        self.assertEqual(
            summary["dispatched"],
            [{"request_id": rid, "status": "dispatch_deferred"}],
        )
        self.assertEqual(fake.calls, [rid])
        self.assertEqual(self.broker.get_request(rid)["status"], "approved")
        actions = self._request_audit_actions(rid)
        self.assertEqual(actions.count("pre_send_deferred"), 1)
        details = self._request_audit_details(rid, "pre_send_deferred")
        self.assertTrue(details)
        self.assertIn("attempts=1", details[0])
        self.assertIn("max=3", details[0])

        # Immediate re-poll respects the retry backoff and cannot re-claim.
        asyncio.run(self.runtime.process_once())
        self.assertEqual(fake.calls, [rid])
        self.assertEqual(self.broker.get_request(rid)["status"], "approved")
        self.assertIsNone(
            self.broker.claim_dispatch(rid, "other-owner", now=self.clock + 4)
        )

        self.clock += 5
        summary2 = asyncio.run(self.runtime.process_once())
        self.assertEqual(
            summary2["dispatched"],
            [{"request_id": rid, "status": "dispatch_deferred"}],
        )
        self.assertEqual(fake.calls, [rid, rid])
        self.assertEqual(self.broker.get_request(rid)["status"], "approved")
        self.assertEqual(self._request_audit_actions(rid).count("pre_send_deferred"), 2)

        self.clock += 10
        summary3 = asyncio.run(self.runtime.process_once())
        self.assertEqual(
            summary3["dispatched"],
            [{"request_id": rid, "status": "dispatch_failed"}],
        )
        self.assertEqual(fake.calls, [rid, rid, rid])
        self.assertEqual(self.broker.get_request(rid)["status"], "dispatch_failed")
        all_actions = self._request_audit_actions(rid)
        self.assertEqual(all_actions.count("pre_send_deferred"), 3)
        self.assertEqual(all_actions.count("dispatch_failed"), 1)
        final_details = self._request_audit_details(rid, "dispatch_failed")
        self.assertTrue(final_details)
        self.assertIn("pre-send transient retries exhausted", final_details[0])
        self.assertIn("attempts=3", final_details[0])

        self.clock += 600
        asyncio.run(self.runtime.process_once())
        self.assertEqual(fake.calls, [rid, rid, rid])
        self.assertEqual(self.broker.get_request(rid)["status"], "dispatch_failed")

    def test_send_path_deferral_none_result_summary_reports_dispatch_deferred(self):
        rid = self.create_pending_request(tweet_id="321", event_uuid="e321")
        self.deliver_pending(rid)
        self.assertTrue(
            self.broker.decide(
                rid,
                "approve",
                {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$delivered",
                },
                now=self.clock,
            )["ok"]
        )

        test_runtime = self.runtime
        test_clock = self.clock

        class SendDeferredAdapter:
            async def dispatch_approved_reply(self, request):
                outcome = test_runtime.broker.defer_dispatch(
                    request["request_id"],
                    request["dispatch_owner"],
                    request["dispatch_fencing_token"],
                    request["version"],
                    error="target lookup failed: Connection timed out",
                    now=test_clock,
                )
                if outcome != "deferred":
                    raise AssertionError(outcome)
                return None

        self.runtime._adapter = SendDeferredAdapter()
        summary = asyncio.run(self.runtime.process_once())
        self.assertEqual(
            summary["dispatched"],
            [{"request_id": rid, "status": "dispatch_deferred"}],
        )
        stored = self.broker.get_request(rid)
        self.assertEqual(stored["status"], "approved")
        self.assertEqual(int(stored["presend_attempts"]), 1)
        self.assertGreater(int(stored["presend_next_attempt_at"]), self.clock)

    def test_retry_gate_rejected_terminalizes_approved_deferred_action_and_request(self):
        import xbot_outbound

        rid = self.create_pending_request(tweet_id="322", event_uuid="e322")
        self.deliver_pending(rid)
        self.assertTrue(
            self.broker.decide(
                rid,
                "approve",
                {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$delivered",
                },
                now=self.clock,
            )["ok"]
        )
        request = self.broker.get_request(rid)
        ledger = self.runtime.outbound
        scope = {
            "kind": "outbound",
            "account_id": "999",
            "target_tweet_id": "322",
            "author_id": "42",
            "author_username": "stranger",
            "conversation_id": "322",
        }
        action, _created = ledger.ensure_action_for_request(
            request,
            action_kind="mention_reply",
            account_id="999",
            scope=scope,
            args={"text": "final reply", "tweet_id": "322"},
            now=self.clock,
        )
        self.assertIsNotNone(
            self.broker.claim_dispatch(rid, "gw-owner", now=self.clock)
        )
        claimed_action = ledger.claim_dispatch(
            action["action_id"], "gw-owner", now=self.clock
        )
        self.assertIsNotNone(claimed_action)
        store = xbot_outbound.OutboundLedger(
            profile_home=self.td, store=self.broker.store
        ).store
        ok, reason = store.ensure_send_claim(
            "322",
            author="stranger",
            author_id="42",
            max_day=20,
            max_user_day=5,
            event_uuid="",
            now=self.clock,
            allowlist_generation=store.get_allowlist_generation(),
        )
        self.assertTrue(ok, reason)
        deferred = ledger.defer_prewrite_dispatch(
            action["action_id"],
            "gw-owner",
            claimed_action["lease_fencing_token"],
            claimed_action["version"],
            error="Connection timed out",
            attempts=1,
            now=self.clock,
        )
        self.assertIsNotNone(deferred)
        self.assertEqual(deferred["state"], "approved")
        self.assertEqual(deferred["resolution_source"], "pre_send_deferred")
        self.clock += 5

        class GateRejectedAdapter:
            async def dispatch_approved_reply(self, request):
                return ("gate_rejected", "tweet lookup failed: HTTP 404 not found")

        self.runtime._adapter = GateRejectedAdapter()
        summary = asyncio.run(self.runtime.process_once(now=self.clock))
        self.assertEqual(
            summary["dispatched"],
            [{"request_id": rid, "status": "gate_rejected"}],
        )
        stored_request = self.broker.get_request(rid)
        self.assertEqual(stored_request["status"], "gate_rejected")
        stored_action = ledger.get_action(action["action_id"])
        self.assertEqual(stored_action["state"], "gate_rejected")
        self.assertEqual(stored_action["error_class"], "gate_rejected")
        self.assertEqual(stored_action["resolution_source"], "external_result")
        self.assertIsNone(stored_action["write_started_at"])
        claim = store.get_reply_claim("322")
        if claim is not None:
            self.assertEqual(claim["status"], "failed")
            self.assertEqual(int(claim["counted"]), 0)
            self.assertEqual(int(claim["send_started"]), 0)
        day = xbot_outbound.xbot_store.utc_day(self.clock)
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "42", day), 0)
        self.assertIsNone(
            self.broker.claim_dispatch(rid, "other", now=self.clock + 120)
        )
        self.assertIsNone(
            ledger.claim_dispatch(
                action["action_id"], "other", now=self.clock + 120
            )
        )

    def test_presend_attempt_cap_survives_audit_pruning(self):
        rid = self.create_pending_request(tweet_id="323", event_uuid="e323")
        self.deliver_pending(rid)
        self.assertTrue(
            self.broker.decide(
                rid,
                "approve",
                {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$delivered",
                },
                now=self.clock,
            )["ok"]
        )
        with patch.dict(os.environ, {"XBOT_APPROVAL_AUDIT_MAX": "1"}):
            for cycle in range(3):
                claimed = self.broker.claim_dispatch(
                    rid, "gw-owner", now=self.clock
                )
                self.assertIsNotNone(claimed, f"cycle {cycle}")
                outcome = self.broker.defer_dispatch(
                    rid,
                    claimed["dispatch_owner"],
                    claimed["dispatch_fencing_token"],
                    claimed["version"],
                    error="Connection timed out",
                    now=self.clock,
                )
                if cycle < 2:
                    self.assertEqual(outcome, "deferred")
                    self.clock += 5 * (2 ** cycle) + 1
                else:
                    self.assertEqual(outcome, "exhausted")
        stored = self.broker.get_request(rid)
        self.assertEqual(stored["status"], "dispatch_failed")
        self.assertEqual(int(stored["presend_attempts"]), 3)
        with self.broker.store.read() as conn:
            rows = conn.execute(
                "SELECT action FROM approval_audit"
                " WHERE profile_id=? AND request_id=?",
                (self.broker.store.profile_id, rid),
            ).fetchall()
        actions = [str(row["action"]) for row in rows]
        self.assertLessEqual(len(actions), 1)
        self.assertIn("dispatch_failed", actions)

    def test_presend_ttl_expiry_during_backoff_terminal_dispatch_failed(self):
        rid = self.create_pending_request(tweet_id="324", event_uuid="e324")
        self.deliver_pending(rid)
        self.assertTrue(
            self.broker.decide(
                rid,
                "approve",
                {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$delivered",
                },
                now=self.clock,
            )["ok"]
        )
        claimed = self.broker.claim_dispatch(rid, "gw-owner", now=self.clock)
        self.assertIsNotNone(claimed)
        outcome = self.broker.defer_dispatch(
            rid,
            claimed["dispatch_owner"],
            claimed["dispatch_fencing_token"],
            claimed["version"],
            error="Connection timed out",
            now=self.clock,
        )
        self.assertEqual(outcome, "deferred")
        self.clock += 301
        expired = self.broker.expire_due(now=self.clock)
        self.assertIn(rid, expired)
        stored = self.broker.get_request(rid)
        self.assertEqual(stored["status"], "dispatch_failed")
        self.assertIn("ttl_expired=true", stored["error"])
        self.assertEqual(int(stored["presend_attempts"]), 1)

    def test_like_notice_delivers_informational_cards_without_actions(self):
        matrix_adapter = FakeMatrixAdapter()
        bot = FakeBot()
        self.runtime._matrix = {"adapter": matrix_adapter, "client": None}
        self.runtime._telegram = {
            "application": types.SimpleNamespace(bot=bot),
            "adapter": FakeTelegramAdapter(),
            "bot": bot,
        }
        payload = {
            "tweet_id": "2133189906142830892",
            "author_username": "bebopsamm",
            "tweet_text": "@zero_two_bot share some sources",
            "proposal": {
                "decision": "like",
                "confidence": 0.78,
                "reason_code": "useful",
                "reason": "Asks for actual sources instead of chanting.",
            },
            "undo_deadline": self.clock + 86400,
            "trigger": "xbot_like",
        }
        self.runtime.notify_like_result(payload)
        asyncio.run(self.runtime._flush_like_notices())
        self.assertEqual(len(matrix_adapter.sent), 1)
        room, matrix_text = matrix_adapter.sent[0]
        self.assertEqual(room, "!room:s")
        self.assertIn("xbot auto-liked a tweet", matrix_text)
        self.assertIn("@bebopsamm", matrix_text)
        self.assertIn("2133189906142830892", matrix_text)
        self.assertIn("0.78", matrix_text)
        self.assertIn("useful", matrix_text)
        self.assertIn("Asks for actual sources", matrix_text)
        self.assertNotIn("New xbot approval request", matrix_text)
        self.assertNotIn("xbot approve", matrix_text)
        self.assertNotIn("xbot deny", matrix_text)
        self.assertNotIn("Expires:", matrix_text)
        self.assertEqual(len(bot.sent), 1)
        self.assertEqual(bot.sent[0]["chat_id"], 123)
        self.assertIsNone(bot.sent[0]["reply_markup"])
        self.assertIn("xbot auto-liked a tweet", bot.sent[0]["text"])
        self.assertNotIn("xbot approve", bot.sent[0]["text"])

    def test_like_notice_without_configured_target_is_skipped(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "",
                "XBOT_APPROVAL_MATRIX_USER_ID": "",
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
                "XBOT_APPROVAL_TELEGRAM_USER_ID": "",
            },
            clear=False,
        ):
            runtime = xbot_approval_gateway.ApprovalGatewayRuntime(
                profile_home=self.td, settings={}
            )
        runtime.notify_like_result(
            {
                "tweet_id": "1",
                "proposal": {
                    "decision": "like",
                    "confidence": 0.8,
                    "reason_code": "useful",
                    "reason": "ok",
                },
            }
        )
        asyncio.run(runtime._flush_like_notices())
        self.assertEqual(len(runtime._pending_like_notices), 0)

    def _request_audit_actions(self, request_id):
        with self.broker.store.read() as conn:
            rows = conn.execute(
                "SELECT action FROM approval_audit"
                " WHERE profile_id=? AND request_id=? ORDER BY id ASC",
                (self.broker.store.profile_id, request_id),
            ).fetchall()
        return [str(row["action"]) for row in rows]

    def _request_audit_details(self, request_id, action):
        with self.broker.store.read() as conn:
            rows = conn.execute(
                "SELECT detail FROM approval_audit"
                " WHERE profile_id=? AND request_id=? AND action=?"
                " ORDER BY id ASC",
                (self.broker.store.profile_id, request_id, action),
            ).fetchall()
        return [str(row["detail"]) for row in rows]


if __name__ == "__main__":
    unittest.main()
