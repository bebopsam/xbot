"""Gateway-independent offline adapter hygiene tests using the shared stub.

These run under bare system Python without Hermes' gateway package installed,
using tests/gateway_stub.py (the same shared stub as adapter tests), so the
adapter sentinel/signature/weighted/dry-run guards execute in CI.
"""
import asyncio
import os
import sys
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)
TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
if TESTS_DIR not in sys.path:
    sys.path.insert(0, TESTS_DIR)

import gateway_stub  # noqa: E402

gateway_stub.ensure_gateway_stub()


def _mention_page(data):
    if isinstance(data, dict) and "meta" not in data:
        data = {**data, "meta": {"result_count": len(data.get("data") or [])}}
    return data


import adapter  # noqa: E402
import xbot_approval  # noqa: E402
import xbot_reply_length  # noqa: E402
import xbot_store  # noqa: E402


class _FakeRuntime:
    def __init__(self, broker, owner="gw-owner"):
        self.broker = broker
        self.owner = owner
        self.woken = 0

    def wake(self):
        self.woken += 1

    async def start(self, adapter=None):
        return None

    async def stop(self):
        return None


class AdapterOfflineHygieneTest(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self.cfg = {
            "allowlist": ["42"],
            "dry_run": False,
            "max_run": 3,
            "max_day": 20,
            "max_user_day": 5,
            "allow_urls": False,
            "reply_signature": "",
            "parent_depth": 3,
            "max_images": 4,
            "video_frames": 3,
        }
        self._env = patch.dict(
            os.environ,
            {
                "XBOT_STATE_DIR": self.td,
                "HERMES_HOME": self.td,
                "XBOT_ALLOWLIST": "42",
                "XBOT_DRY_RUN": "0",
                "XBOT_REPLY_SIGNATURE": "",
                "XBOT_USER_ID": "999",
                "XBOT_BOT_USERNAME": "testbot",
                "XBOT_APPROVAL_MODE": "on",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
                "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
            },
            clear=False,
        )
        self._env.start()
        # The plain send path runs the summon preflight; default target carries
        # a base mention of the test bot.
        self._fetch = patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            side_effect=lambda tid: (
                {
                    "id": str(tid),
                    "author_id": "42",
                    "conversation_id": str(tid),
                    "text": "@testbot hi",
                    "entities": {
                        "mentions": [{"id": "999", "username": "testbot"}]
                    },
                },
                "alice",
                {},
            ),
        )
        self._fetch.start()

    def tearDown(self):
        self._fetch.stop()
        self._env.stop()
        self._td.cleanup()

    def _store(self):
        return xbot_store.open_store(profile_home=self.td)

    def test_send_exact_sentinel_withholds_without_post_or_cap_charge(self):
        store = self._store()
        self.assertTrue(
            store.claim_mention("5", author="alice", event_uuid="evt-5").ok
        )
        instance = adapter.XbotAdapter(
            adapter.PlatformConfig(), profile_home=self.td, settings={}
        )
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            result = asyncio.run(instance.send("1", "  NO_REPLY\n", reply_to="5"))
        self.assertTrue(result.success)
        self.assertEqual(result.message_id, "abstained")
        post.assert_not_called()
        claim = store.get_reply_claim("5")
        self.assertIsNotNone(claim)
        self.assertEqual(claim["status"], "abstained")
        self.assertEqual(int(claim["counted"]), 0)
        self.assertEqual(store.reply_status("5"), "already_replied")
        self.assertTrue(store.has_event("evt-5"))
        day = xbot_store.utc_day(store.now())
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "42", day), 0)

    def test_send_sanitized_sentinel_withholds_and_terminalizes(self):
        for index, (content, extra_cfg) in enumerate(
            (
                ("@evil NO_REPLY", {"reply_signature": "🤖 automated reply"}),
                ("NO_REPLY https://example.com/x", {"allow_urls": False}),
                ("NO_REPLY @other", {}),
                ("NO_REPLY\u200b", {}),
                ("NO_REPLY\ufe0f", {}),
                ("NO\u200d_REPLY", {}),
                ("NO_REPLY\u034f", {}),
                (
                    "NO_REPLY\u200b 🤖 automated reply",
                    {"reply_signature": "🤖 automated reply"},
                ),
                (
                    "NO_REPLY 🤖 automated reply\u200b",
                    {"reply_signature": "🤖 automated reply"},
                ),
                (
                    "NO_REPLY 🤖 automated reply\ufe0f",
                    {"reply_signature": "🤖 automated reply"},
                ),
                (
                    "NO_REPLY 🤖 automated reply\u034f",
                    {"reply_signature": "🤖 automated reply"},
                ),
                (
                    "NO_REPLY ⚠︎ important\u200b",
                    {"reply_signature": "⚠️ important"},
                ),
            )
        ):
            target = str(5 + index)
            event_uuid = f"evt-{target}"
            with self.subTest(content=content):
                store = xbot_store.open_store(profile_home=self.td)
                self.assertTrue(
                    store.claim_mention(
                        target, author="alice", event_uuid=event_uuid
                    ).ok
                )
                instance = adapter.XbotAdapter(
                    adapter.PlatformConfig(), profile_home=self.td, settings={}
                )
                cfg = dict(self.cfg, **extra_cfg)
                with patch.object(
                    adapter.xbot_worker, "load_config", return_value=cfg
                ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
                    result = asyncio.run(
                        instance.send("1", content, reply_to=target)
                    )
                self.assertTrue(result.success)
                self.assertEqual(result.message_id, "abstained")
                post.assert_not_called()
                claim = store.get_reply_claim(target)
                self.assertIsNotNone(claim)
                self.assertEqual(claim["status"], "abstained")
                self.assertEqual(int(claim["counted"]), 0)
                self.assertEqual(store.reply_status(target), "already_replied")
                self.assertTrue(store.has_event(event_uuid))
                day = xbot_store.utc_day(store.now())
                self.assertEqual(store.usage_count("reply", "", day), 0)
                self.assertEqual(store.usage_count("reply", "alice", day), 0)

    def test_dry_run_send_does_not_create_optout_ledger(self):
        instance = adapter.XbotAdapter(
            adapter.PlatformConfig(), profile_home=self.td, settings={}
        )
        instance._remember_direct_mention(
            "5",
            text="please stop",
            author="alice",
            author_id="42",
            conversation_id="5",
        )
        cfg = dict(self.cfg, dry_run=True)
        with patch.dict(
            os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop"}, clear=False
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=cfg
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            result = asyncio.run(instance.send("1", "reply text", reply_to="5"))
        self.assertFalse(result.success)
        self.assertIn("opt-out keyword matched", result.error)
        post.assert_not_called()
        self.assertFalse(os.path.exists(os.path.join(self.td, "optout.sqlite3")))

    def test_send_sentinel_refuses_already_attempted_claim(self):
        for index, content in enumerate(("NO_REPLY", "@evil NO_REPLY")):
            target = str(8 + index)
            event_uuid = f"evt-{target}"
            with self.subTest(content=content):
                store = xbot_store.open_store(profile_home=self.td)
                self.assertTrue(
                    store.claim_mention(
                        target, author="alice", event_uuid=event_uuid
                    ).ok
                )
                self.assertTrue(store.mark_send_started(target).ok)
                day = xbot_store.utc_day(store.now())
                global_before = store.usage_count("reply", "", day)
                alice_before = store.usage_count("reply", "alice", day)
                before = store.get_reply_claim(target)
                instance = adapter.XbotAdapter(
                    adapter.PlatformConfig(), profile_home=self.td, settings={}
                )
                cfg = dict(
                    self.cfg,
                    reply_signature="🤖 automated reply",
                )
                with patch.object(
                    adapter.xbot_worker, "load_config", return_value=cfg
                ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
                    result = asyncio.run(
                        instance.send("1", content, reply_to=target)
                    )
                self.assertFalse(result.success)
                self.assertIn("already attempted", result.error)
                post.assert_not_called()
                self.assertEqual(store.get_reply_claim(target), before)
                self.assertEqual(
                    store.usage_count("reply", "", day), global_before
                )
                self.assertEqual(
                    store.usage_count("reply", "alice", day), alice_before
                )

    def test_custom_profile_signature_budget_agrees_hint_hook_and_post(self):
        signature = "🤖 custom profile reply"
        with open(os.path.join(self.td, ".env"), "w", encoding="utf-8") as fh:
            fh.write(f"XBOT_REPLY_SIGNATURE={signature}\n")
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("XBOT_REPLY_SIGNATURE", None)
            budget = xbot_reply_length.reply_body_budget(
                profile_home=self.td
            )
            hint = adapter.public_hint(profile_home=self.td)
            self.assertIn(
                f"at most {budget} weighted characters", hint
            )
            trimmed = xbot_reply_length.transform_llm_output(
                "word " * 100, platform="x", profile_home=self.td
            )
            self.assertIsNotNone(trimmed)
            self.assertLessEqual(
                xbot_reply_length.weighted_length(trimmed), budget
            )
            cfg = adapter.xbot_worker.load_config(profile_home=self.td)
            self.assertEqual(cfg.get("reply_signature"), signature)
            instance = adapter.XbotAdapter(
                adapter.PlatformConfig(), profile_home=self.td, settings={}
            )
            instance._remember_direct_mention(
                "9",
                text="word " * 100,
                author="alice",
                author_id="42",
                conversation_id="9",
            )
            with patch.object(
                adapter.xbot_worker, "load_config", return_value=cfg
            ), patch.object(
                adapter.xbot_xapi,
                "post_tweet",
                return_value={"data": {"id": "r1"}},
            ) as post:
                result = asyncio.run(
                    instance.send("1", "word " * 100, reply_to="9")
                )
            self.assertTrue(result.success, getattr(result, "error", ""))
            posted = post.call_args.args[0]
            self.assertTrue(posted.endswith(" " + signature))
            self.assertLessEqual(
                xbot_reply_length.weighted_length(posted), 280
            )
            core = posted[: -(len(signature) + 1)]
            self.assertLessEqual(
                xbot_reply_length.weighted_length(core), budget
            )

    def test_dry_run_poll_does_not_create_optout_ledger(self):
        instance = adapter.XbotAdapter(
            adapter.PlatformConfig(), profile_home=self.td, settings={}
        )
        data = {
            "data": [
                {
                    "id": "400",
                    "author_id": "42",
                    "conversation_id": "400",
                    "text": "please stop",
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                }
            ],
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }
        dry_cfg = dict(self.cfg, dry_run=True)
        with patch.dict(
            os.environ,
            {"XBOT_OPTOUT_KEYWORDS": "stop"},
            clear=False,
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=dry_cfg
        ), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(
            adapter.xbot_xapi, "get_mentions", return_value=data
        ):
            events = instance._poll_once()
        self.assertEqual(events, [])
        self.assertFalse(os.path.exists(os.path.join(self.td, "optout.sqlite3")))

    def test_send_substring_sentinel_posts_normally(self):
        store = self._store()
        instance = adapter.XbotAdapter(
            adapter.PlatformConfig(), profile_home=self.td, settings={}
        )
        instance._remember_direct_mention(
            "5", author="alice", author_id="42", conversation_id="5"
        )
        text = "NO_REPLY is just ordinary text"
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_xapi, "post_tweet", return_value={"data": {"id": "r1"}}
        ) as post:
            result = asyncio.run(instance.send("1", text, reply_to="5"))
        self.assertTrue(result.success)
        post.assert_called_once_with(text, reply_to="5")
        self.assertEqual(store.reply_status("5"), "already_replied")
        day = xbot_store.utc_day(store.now())
        self.assertEqual(store.usage_count("reply", "", day), 1)

    def test_send_signature_once_and_weighted_url_backstop(self):
        cfg = dict(self.cfg, allow_urls=True, reply_signature="🤖 automated reply")
        instance = adapter.XbotAdapter(
            adapter.PlatformConfig(), profile_home=self.td, settings={}
        )
        instance._remember_direct_mention(
            "5", author="alice", author_id="42", conversation_id="5"
        )
        url = "https://example.com/" + "a" * 400
        text = "see " + url + " " + ("word " * 100)
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=cfg
        ), patch.object(
            adapter.xbot_xapi, "post_tweet", return_value={"data": {"id": "r1"}}
        ) as post:
            result = asyncio.run(instance.send("1", text, reply_to="5"))
        self.assertTrue(result.success)
        posted = post.call_args.args[0]
        self.assertIn(url, posted)
        self.assertTrue(posted.endswith(" 🤖 automated reply"))
        self.assertEqual(posted.count("🤖 automated reply"), 1)
        self.assertLessEqual(xbot_reply_length.weighted_length(posted), 280)

    def test_send_dry_run_sentinel_terminalizes_inflight_approval_but_writes_no_state(self):
        broker = xbot_approval.ApprovalBroker(profile_home=self.td)
        created = broker.create_request(
            "reply",
            "114",
            event_uuid="evt-114",
            author_id="42",
            author_username="alice",
            conversation_id="114",
            trigger="poll",
            summary={"tweet_id": "114", "author_username": "alice", "tweet_text": "hi"},
        )
        rid = created["request"]["request_id"]
        self.assertIsNotNone(broker.claim_delivery(rid, "test"))
        broker.attach_deliveries(
            rid,
            [{"platform": "matrix", "chat_id": "!room:s", "message_id": "$m", "status": "sent"}],
        )
        self.assertTrue(
            broker.decide(
                rid,
                "approve",
                {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$m",
                },
            )["ok"]
        )
        self.assertIsNotNone(broker.claim_dispatch(rid, "gw-owner"))
        runtime = _FakeRuntime(broker, owner="gw-owner")
        instance = adapter.XbotAdapter(
            adapter.PlatformConfig(),
            approval_runtime=runtime,
            profile_home=self.td,
            settings={},
        )
        store = self._store()
        cfg = dict(self.cfg, dry_run=True)
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=cfg
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            result = asyncio.run(instance.send("114", " NO_REPLY ", reply_to="114"))
        self.assertTrue(result.success)
        post.assert_not_called()
        self.assertEqual(broker.get_request(rid)["status"], "gate_rejected")
        self.assertIsNone(store.get_reply_claim("114"))
        day = xbot_store.utc_day(store.now())
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "42", day), 0)

    def test_poll_dry_run_is_state_neutral_and_live_poll_dispatches(self):
        instance = adapter.XbotAdapter(
            adapter.PlatformConfig(), profile_home=self.td, settings={}
        )
        data = {
            "data": [
                {
                    "id": "300",
                    "author_id": "42",
                    "conversation_id": "300",
                    "text": "@bot hi",
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                }
            ],
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }
        store = self._store()
        dry_cfg = dict(self.cfg, dry_run=True)
        like_env = {
            "XBOT_LIKE_MODE": "propose",
            "XBOT_LIKE_ON_MENTION": "1",
        }
        with patch.dict(
            os.environ,
            {
                "XBOT_USER_ID": "999",
                "XBOT_BOT_USERNAME": "testbot",
                "XBOT_APPROVAL_MODE": "on",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
                "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
            },
            clear=False,
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=dry_cfg
        ), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(
            adapter.xbot_xapi, "get_mentions", return_value=_mention_page(data)
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.dict(os.environ, like_env, clear=False):
            import xbot_reactions

            with patch.object(
                xbot_reactions, "handle_tool_request", return_value={"status": "proposed"}
            ) as propose:
                events = instance._poll_once()
        self.assertEqual(events, [])
        propose.assert_not_called()
        self.assertEqual(instance._like_proposal_seen, set())
        self.assertIsNone(store.get_since_id())
        self.assertIsNone(store.get_reply_claim("300"))
        day = xbot_store.utc_day(store.now())
        self.assertEqual(store.usage_count("reply", "", day), 0)
        # A subsequent live poll sees and dispatches the same mention.
        live_cfg = dict(self.cfg, dry_run=False)
        with patch.dict(
            os.environ,
            {
                "XBOT_USER_ID": "999",
                "XBOT_BOT_USERNAME": "testbot",
                "XBOT_APPROVAL_MODE": "on",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
                "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
            },
            clear=False,
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=live_cfg
        ), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(
            adapter.xbot_xapi, "get_mentions", return_value=_mention_page(data)
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.dict(os.environ, like_env, clear=False):
            import xbot_reactions

            with patch.object(
                xbot_reactions, "handle_tool_request", return_value={"status": "proposed"}
            ) as propose_live:
                events = instance._poll_once()
        self.assertEqual([event.message_id for event in events], ["300"])
        self.assertEqual(len(instance._like_proposal_seen), 1)
        self.assertIn("300", instance._like_proposal_seen)
        propose_live.assert_called_once()
        self.assertEqual(str(store.get_since_id()), "300")

    def test_dispatch_approved_sentinel_is_terminal_without_cap_charge(self):
        clock = int(time.time())
        broker = xbot_approval.ApprovalBroker(profile_home=self.td)
        created = broker.create_request(
            "reply",
            "115",
            event_uuid="evt-115",
            author_id="42",
            author_username="stranger",
            conversation_id="115",
            trigger="poll",
            summary={"tweet_id": "115", "author_username": "stranger", "tweet_text": "hi"},
        )
        rid = created["request"]["request_id"]
        broker.claim_delivery(rid, "test")
        broker.attach_deliveries(
            rid,
            [{"platform": "matrix", "chat_id": "!room:s", "message_id": "$m", "status": "sent"}],
        )
        self.assertTrue(
            broker.decide(
                rid,
                "approve",
                {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$m",
                },
            )["ok"]
        )
        claimed = broker.claim_dispatch(rid, "gw-owner")
        runtime = _FakeRuntime(broker, owner="gw-owner")
        instance = adapter.XbotAdapter(
            adapter.PlatformConfig(),
            approval_runtime=runtime,
            profile_home=self.td,
            settings={},
        )
        tweet = {"id": "115", "author_id": "42", "conversation_id": "115", "text": "hi", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}

        async def abstain(event):
            return await instance.send("115", " NO_REPLY ", reply_to=event.message_id)

        instance.handle_message = AsyncMock(side_effect=abstain)
        cfg = dict(self.cfg, max_user_day=5)
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=cfg
        ), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            result = asyncio.run(instance.dispatch_approved_reply(claimed))
        self.assertIsNone(result)
        post.assert_not_called()
        self.assertEqual(broker.get_request(rid)["status"], "gate_rejected")
        store = self._store()
        claim = store.get_reply_claim("115")
        self.assertIsNotNone(claim)
        self.assertEqual(claim["status"], "abstained")
        self.assertEqual(int(claim["counted"]), 0)
        self.assertEqual(store.reply_status("115"), "already_replied")
        day = xbot_store.utc_day(store.now())
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "42", day), 0)


if __name__ == "__main__":
    unittest.main()
