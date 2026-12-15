"""Offline tests for approval gateway delivery, native handlers and dispatch."""
import asyncio
import os
import sys
import tempfile
import time
import types
import unittest
from unittest.mock import AsyncMock, patch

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

    def test_delivery_failure_and_timeout_are_terminal(self):
        # No target configured -> delivery_failed terminal.
        with patch.dict(os.environ, {"XBOT_APPROVAL_TELEGRAM_CHAT_ID": "", "XBOT_APPROVAL_MATRIX_ROOM_ID": ""}):
            rid0 = self.create_pending_request(tweet_id="100", event_uuid="e100")
            asyncio.run(self.runtime.process_once())
        self.assertEqual(self.broker.get_request(rid0)["status"], "delivery_failed")

        # Both surfaces fail -> terminal.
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
        self.assertEqual(self.broker.get_request(rid)["status"], "delivery_failed")

        # Timeout is terminal and never replayed.
        rid2 = self.create_pending_request(tweet_id="102", event_uuid="e102")
        self.bind_surfaces(matrix_adapter=FakeMatrixAdapter(ok=True, delay=0.3))
        self.runtime._telegram = None
        with patch.dict(os.environ, {"XBOT_APPROVAL_DELIVERY_TIMEOUT_SECONDS": "0.05"}):
            asyncio.run(self.runtime.process_once())
        self.assertEqual(self.broker.get_request(rid2)["status"], "delivery_failed")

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
            now=self.clock,
        )
        with patch("xbot_reactions.execute_approved_like", return_value={"status": "post_failed", "error": "x api"}):
            asyncio.run(self.runtime.process_once())
        self.assertEqual(self.broker.get_request(rid2)["status"], "post_failed")


if __name__ == "__main__":
    unittest.main()
