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


import adapter  # noqa: E402
import xbot_approval  # noqa: E402
import xbot_reply_length  # noqa: E402
import xbot_state  # noqa: E402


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
            "allowlist": ["alice"],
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
                "XBOT_ALLOWLIST": "alice",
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

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def _seed_state(self, **overrides):
        state = {
            "since_id": None,
            "day": time.strftime("%Y-%m-%d", time.gmtime()),
            "replied_ids": [],
            "seen_event_uuids": [],
            "claims": {},
            "per_user_day": {},
            "counts": {},
            "originals": {
                "last_post_at": 0,
                "day": None,
                "day_count": 0,
                "recent": [],
            },
        }
        state.update(overrides)
        xbot_state.save(state, profile_home=self.td)
        return state

    def test_send_exact_sentinel_withholds_without_post_or_cap_charge(self):
        self._seed_state(
            claims={"5": {"author": "alice", "event_uuid": "evt-5", "send_started": False}},
            per_user_day={"alice": 1},
            counts={"replies": 1},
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
        state = xbot_state.load(profile_home=self.td)
        self.assertNotIn("5", state["claims"])
        self.assertIn("5", state["replied_ids"])
        self.assertEqual(state["counts"]["replies"], 0)
        self.assertEqual(state["per_user_day"]["alice"], 0)

    def test_send_substring_sentinel_posts_normally(self):
        self._seed_state()
        instance = adapter.XbotAdapter(
            adapter.PlatformConfig(), profile_home=self.td, settings={}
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
        self.assertEqual(xbot_state.load(profile_home=self.td)["counts"]["replies"], 1)

    def test_send_signature_once_and_weighted_url_backstop(self):
        self._seed_state()
        cfg = dict(self.cfg, allow_urls=True, reply_signature="🤖 automated reply")
        instance = adapter.XbotAdapter(
            adapter.PlatformConfig(), profile_home=self.td, settings={}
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
        self._seed_state()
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
        before = xbot_state.load(profile_home=self.td)
        cfg = dict(self.cfg, dry_run=True)
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=cfg
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            result = asyncio.run(instance.send("114", " NO_REPLY ", reply_to="114"))
        self.assertTrue(result.success)
        post.assert_not_called()
        self.assertEqual(broker.get_request(rid)["status"], "gate_rejected")
        self.assertEqual(xbot_state.load(profile_home=self.td), before)

    def test_poll_dry_run_is_state_neutral_and_live_poll_dispatches(self):
        self._seed_state()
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
                }
            ],
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }
        before = xbot_state.load(profile_home=self.td)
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
            adapter.xbot_xapi, "get_mentions", return_value=data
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
        after_dry = xbot_state.load(profile_home=self.td)
        self.assertIsNone(after_dry.get("since_id"))
        self.assertEqual(after_dry.get("replied_ids"), [])
        self.assertEqual(after_dry.get("claims"), {})
        self.assertEqual(after_dry.get("counts"), before.get("counts"))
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
            adapter.xbot_xapi, "get_mentions", return_value=data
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
        after_live = xbot_state.load(profile_home=self.td)
        self.assertEqual(str(after_live.get("since_id")), "300")

    def test_dispatch_approved_sentinel_is_terminal_without_cap_charge(self):
        self._seed_state()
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
        tweet = {"id": "115", "author_id": "42", "conversation_id": "115", "text": "hi"}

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
        state = xbot_state.load(profile_home=self.td)
        self.assertNotIn("115", state["claims"])
        self.assertIn("115", state["replied_ids"])
        self.assertEqual(state["counts"]["replies"], 0)
        self.assertEqual(state["per_user_day"].get("stranger", 0), 0)


if __name__ == "__main__":
    unittest.main()
