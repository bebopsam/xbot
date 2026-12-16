"""Adapter-level approval dispatch and single-event gateway authorization tests.

Skipped when the Hermes gateway package is not importable (host python); run under
the Hermes venv to exercise these.
"""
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

try:
    import adapter  # noqa: E402
    from gateway.platform_registry import PlatformEntry, platform_registry
    from gateway.config import Platform, PlatformConfig

    if not platform_registry.is_registered("x"):
        platform_registry.register(
            PlatformEntry(
                name="x",
                label="X (Twitter)",
                adapter_factory=lambda config: adapter.XbotAdapter(config),
                check_fn=lambda: True,
            )
        )
    HAVE_GATEWAY = True
except Exception:  # pragma: no cover - depends on local Hermes install
    adapter = None
    HAVE_GATEWAY = False


class FakeRuntime:
    def __init__(self, broker, owner="gw-owner"):
        self.broker = broker
        self.owner = owner
        self.started = 0
        self.stopped = 0
        self.woken = 0
        self.adapter = None

    def bind_adapter(self, adapter):
        self.adapter = adapter

    async def start(self, adapter=None):
        self.started += 1

    async def stop(self):
        self.stopped += 1

    def wake(self):
        self.woken += 1


@unittest.skipUnless(HAVE_GATEWAY, "Hermes gateway package is not importable here")
class AdapterApprovalTest(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.td = self._td.name
        self.clock = int(time.time())
        self.env = {
            "XBOT_STATE_DIR": self.td,
            "HERMES_HOME": self.td,
            "XBOT_APPROVAL_MODE": "on",
            "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
            "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
            "XBOT_APPROVAL_CLI_UID": "",
            "XBOT_BOT_USERNAME": "testbot",
            "XBOT_USER_ID": "999",
            "XBOT_DRY_RUN": "0",
            "XBOT_ALLOWLIST": "alice",
            "XBOT_OWNER_USER_IDS": "",
            "XBOT_OWNER_HANDLES": "",
        }
        self._env = patch.dict(os.environ, self.env, clear=False)
        self._env.start()
        import xbot_approval

        self.xbot_approval = xbot_approval
        self.broker = xbot_approval.ApprovalBroker(now=lambda: self.clock)
        self.runtime = FakeRuntime(self.broker)
        self.instance = adapter.XbotAdapter(
            PlatformConfig(),
            approval_runtime=self.runtime,
            profile_home=self.td,
            settings={},
        )
        self.cfg = {
            "allowlist": ["alice"],
            "dry_run": False,
            "max_run": 3,
            "max_day": 20,
            "max_user_day": 5,
            "allow_urls": False,
            "parent_depth": 3,
            "max_images": 4,
            "video_frames": 3,
        }

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def make_approved(self, tweet_id="111", conversation_id=None):
        created = self.broker.create_request(
            "reply",
            tweet_id,
            event_uuid=f"evt-{tweet_id}",
            author_id="42",
            author_username="stranger",
            conversation_id=conversation_id or tweet_id,
            trigger="poll",
            summary={"tweet_id": tweet_id, "author_username": "stranger", "tweet_text": "hi"},
            now=self.clock,
        )
        rid = created["request"]["request_id"]
        self.broker.claim_delivery(rid, "test", now=self.clock)
        self.broker.attach_deliveries(
            rid,
            [{"platform": "matrix", "chat_id": "!room:s", "message_id": "$m", "status": "sent"}],
            now=self.clock,
        )
        self.assertTrue(
            self.broker.decide(
                rid,
                "approve",
                {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
                now=self.clock,
            )["ok"]
        )
        claimed = self.broker.claim_dispatch(rid, self.runtime.owner, now=self.clock)
        return claimed

    def _patches(self):
        tweet = {
            "id": "111",
            "author_id": "42",
            "conversation_id": "111",
            "text": "@testbot hi",
        }
        return [
            patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg),
            patch.object(
                adapter.xbot_worker,
                "_fetch_tweet",
                return_value=(tweet, "stranger", {}),
            ),
            patch.object(
                adapter.xbot_worker,
                "owner_thread_check",
                return_value=(True, ""),
            ),
        ]

    def test_connect_and_disconnect_start_and_stop_approval_runtime(self):
        class FakeAdapter:
            pass

        checks = [
            patch.object(adapter, "check_requirements", return_value=True),
        ]
        async def fake_poll():
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                raise

        with checks[0], patch.object(self.instance, "_poll_loop", side_effect=fake_poll):
            async def go():
                ok = await self.instance.connect()
                self.assertTrue(ok)
                self.assertEqual(self.runtime.started, 1)
                await self.instance.disconnect()
                self.assertEqual(self.runtime.stopped, 1)

            asyncio.run(go())

    def test_reauthorize_native_roles_only_for_matching_dispatch_claim(self):
        source = adapter.SessionSource(
            platform=Platform("x"),
            chat_id="111",
            message_id="111",
            user_id="stranger",
        )
        self.assertFalse(asyncio.run(self.instance.reauthorize_native_roles(source)))
        self.make_approved("111")
        self.assertTrue(asyncio.run(self.instance.reauthorize_native_roles(source)))
        wrong_author = adapter.SessionSource(
            platform=Platform("x"), chat_id="111", message_id="111", user_id="other"
        )
        self.assertFalse(asyncio.run(self.instance.reauthorize_native_roles(wrong_author)))
        wrong_chat = adapter.SessionSource(
            platform=Platform("x"), chat_id="222", message_id="111", user_id="stranger"
        )
        self.assertFalse(asyncio.run(self.instance.reauthorize_native_roles(wrong_chat)))
        self.runtime.owner = "different-owner"
        self.assertFalse(asyncio.run(self.instance.reauthorize_native_roles(source)))
        no_runtime = adapter.XbotAdapter(PlatformConfig(), profile_home=self.td, settings={})
        self.assertFalse(asyncio.run(no_runtime.reauthorize_native_roles(source)))

    def test_dispatch_approved_reply_gates_and_success(self):
        claimed = self.make_approved("111")
        # Empty allowlist gate
        cfg = dict(self.cfg, allowlist=[])
        with patch.object(adapter.xbot_worker, "load_config", return_value=cfg):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(result, ("gate_rejected", "allowlist is empty"))
        # Dry run gate
        cfg = dict(self.cfg, dry_run=True)
        with patch.object(adapter.xbot_worker, "load_config", return_value=cfg):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(result, ("gate_rejected", "dry run enabled"))
        # Approval mode off gate
        with patch.dict(os.environ, {"XBOT_APPROVAL_MODE": "off"}):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(result[0], "gate_rejected")
        # Owner-thread failure
        tweet = {"id": "111", "author_id": "42", "conversation_id": "111", "text": "hi"}
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(False, "not the operator")
        ):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(result, ("gate_rejected", "not the operator"))
        # Author identity mismatch
        bad_tweet = {"id": "111", "author_id": "43", "conversation_id": "111", "text": "hi"}
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(bad_tweet, "other", {})
        ):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(result, ("gate_rejected", "author identity mismatch"))

        # Success path dispatches a role-authorized event and consumes counters once.
        self.instance.handle_message = AsyncMock()
        patches = self._patches()
        for p in patches:
            p.start()
        try:
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        finally:
            for p in reversed(patches):
                p.stop()
        self.assertIsNone(result)
        self.instance.handle_message.assert_awaited_once()
        event = self.instance.handle_message.await_args.args[0]
        self.assertTrue(event.source.role_authorized)
        self.assertEqual(event.message_id, "111")
        self.assertEqual(event.source.user_id, "stranger")
        self.assertEqual(event.source.chat_id, "111")
        self.assertFalse(event.metadata)
        self.assertIn("approval_override: none", event.channel_context)
        self.assertIn("is_designated_owner: false", event.channel_context)
        # Duplicate claim cannot dispatch twice.
        patches = self._patches()
        for p in patches:
            p.start()
        try:
            result2 = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        finally:
            for p in reversed(patches):
                p.stop()
        self.assertEqual(result2[0], "gate_rejected")
        self.assertIn("claim", result2[1])

    def test_dispatch_approved_reply_hydrates_quoted_bot_tweet(self):
        claimed = self.make_approved("120", conversation_id="100")
        tweet = {
            "id": "120",
            "author_id": "42",
            "conversation_id": "100",
            "text": "@testbot look",
            "referenced_tweets": [{"type": "quoted", "id": "555"}],
        }
        quoted = {"id": "555", "author_id": "999", "text": "bot post"}
        fetched = []

        def fetch(tweet_id):
            fetched.append(str(tweet_id))
            if str(tweet_id) == "120":
                return tweet, "stranger", {}
            if str(tweet_id) == "555":
                return quoted, "testbot", {}
            raise AssertionError(f"unexpected fetch {tweet_id}")

        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", side_effect=fetch
        ):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertIsNone(result)
        self.assertIn("555", fetched)
        self.assertEqual(fetched.count("555"), 1)
        self.instance.handle_message.assert_awaited_once()
        event = self.instance.handle_message.call_args.args[0]
        self.assertIn("Quoted post (untrusted):", event.channel_context)
        self.assertIn("@testbot: bot post", event.channel_context)

    def test_dispatch_approved_reply_carries_fetched_author_name(self):
        claimed = self.make_approved("123")
        tweet = {"id": "123", "author_id": "42", "conversation_id": "123", "text": "hi"}
        fetched = adapter.xbot_worker._TweetFetch(tweet, "stranger", {}, "Stranger Display")
        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=fetched
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertIsNone(result)
        event = self.instance.handle_message.call_args.args[0]
        self.assertIn("display_name_untrusted: Stranger Display", event.channel_context)
        self.assertIn("approval_override: none", event.channel_context)

    def test_dispatch_approved_reply_releases_claim_on_failures(self):
        claimed = self.make_approved("121")
        tweet = {"id": "121", "author_id": "42", "conversation_id": "121", "text": "hi"}
        self.instance.handle_message = AsyncMock(side_effect=RuntimeError("boom"))
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(adapter.xbot_worker, "owner_thread_check", return_value=(True, "")):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(result[0], "dispatch_failed")
        state = adapter.xbot_state.load()
        self.assertNotIn("121", state.get("claims", {}))
        self.assertEqual(state.get("counts", {}).get("replies", 0), 0)
        self.assertEqual(state.get("per_user_day", {}).get("stranger", 0), 0)
        self.assertNotIn("evt-121", state.get("seen_event_uuids", []))

        claimed2 = self.make_approved("122")
        tweet2 = {"id": "122", "author_id": "42", "conversation_id": "122", "text": "hi"}
        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet2, "stranger", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(
            self.instance, "_build_event", side_effect=RuntimeError("bad event")
        ):
            result2 = asyncio.run(self.instance.dispatch_approved_reply(claimed2))
        self.assertEqual(result2[0], "gate_rejected")
        state2 = adapter.xbot_state.load()
        self.assertNotIn("122", state2.get("claims", {}))
        self.assertEqual(state2.get("counts", {}).get("replies", 0), 0)
        self.instance.handle_message.assert_not_awaited()

    def test_poll_records_pending_without_event_or_counters(self):
        data = {
            "data": [
                {"id": "901", "author_id": "78", "text": "hi @bot", "conversation_id": "901"}
            ],
            "includes": {"users": [{"id": "78", "username": "stranger"}]},
        }
        state = {"since_id": None, "counts": {}, "per_user_day": {}, "replied_ids": [], "seen_event_uuids": [], "claims": {}}
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_state, "update", side_effect=lambda mutate, **kwargs: mutate(state)
        ), patch.dict(os.environ, {"XBOT_USER_ID": "999"}), patch.object(
            adapter.xbot_xapi, "get_mentions", return_value=data
        ):
            events = self.instance._poll_once()
        self.assertEqual(events, [])
        self.assertEqual(state["counts"], {})
        self.assertEqual(state["per_user_day"], {})
        self.assertEqual(state["replied_ids"], [])
        self.assertGreaterEqual(self.runtime.woken, 1)
        requests = self.broker.list_requests()
        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0]["trigger"], "poll")
        self.assertEqual(requests[0]["tweet_id"], "901")
        self.assertEqual(requests[0]["status"], "pending_delivery")

    def test_stream_records_pending_for_non_allowlisted(self):
        raw = {
            "data": {
                "event_type": "post.mention.create",
                "event_uuid": "evt-901",
                "payload": {"id": "901", "author_id": "78", "text": "hi @bot", "conversation_id": "901"},
                "includes": {"users": [{"id": "78", "username": "stranger"}]},
            }
        }
        state = {"since_id": None, "counts": {}, "per_user_day": {}, "replied_ids": [], "seen_event_uuids": [], "claims": {}}
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_worker, "_fetch_tweet"
        ) as fetch:
            message = self.instance._prepare_stream_event(raw)
        self.assertIsNone(message)
        fetch.assert_not_called()
        requests = self.broker.list_requests()
        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0]["trigger"], "stream")
        self.assertEqual(requests[0]["event_uuid"], "evt-901")

    def _approve_and_claim_request(self, rid):
        self.broker.claim_delivery(rid, "test", now=self.clock)
        self.broker.attach_deliveries(
            rid,
            [{"platform": "matrix", "chat_id": "!room:s", "message_id": "$m", "status": "sent"}],
            now=self.clock,
        )
        self.assertTrue(
            self.broker.decide(
                rid,
                "approve",
                {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
                now=self.clock,
            )["ok"]
        )
        claimed = self.broker.claim_dispatch(rid, self.runtime.owner, now=self.clock)
        self.assertIsNotNone(claimed)
        return claimed

    def test_allowlisted_third_party_mention_requires_override_and_dispatches_once(self):
        data = {
            "data": [
                {
                    "id": "901",
                    "author_id": "42",
                    "conversation_id": "999",
                    "referenced_tweets": [{"type": "replied_to", "id": "999"}],
                    "text": "@testbot hi",
                }
            ],
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }
        state = {
            "since_id": None,
            "counts": {},
            "per_user_day": {},
            "replied_ids": [],
            "seen_event_uuids": [],
            "claims": {},
        }
        reason = "conversation root 999 is authored by @stranger, not the operator, and the mention does not quote the bot"
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_state, "update", side_effect=lambda mutate, **kwargs: mutate(state)
        ), patch.dict(os.environ, {"XBOT_USER_ID": "999"}), patch.object(
            adapter.xbot_xapi, "get_mentions", return_value=data
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(False, reason)
        ):
            events = self.instance._poll_once()
        self.assertEqual(events, [])
        requests = self.broker.list_requests()
        self.assertEqual(len(requests), 1)
        request = requests[0]
        self.assertEqual(request["summary"]["approval_reason"], "third_party_thread_override")
        scope = request["summary"]["override_scope"]
        self.assertEqual(scope["gate"], "owner_thread")
        self.assertEqual(scope["tweet_id"], "901")
        self.assertEqual(scope["conversation_id"], "999")
        self.assertTrue(scope["author_allowlisted"])
        claimed = self._approve_and_claim_request(request["request_id"])
        tweet = {
            "id": "901",
            "author_id": "42",
            "conversation_id": "999",
            "text": "@testbot hi",
        }
        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "alice", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(False, reason)
        ):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertIsNone(result)
        self.instance.handle_message.assert_awaited_once()
        event = self.instance.handle_message.await_args.args[0]
        self.assertTrue(event.source.role_authorized)
        self.assertEqual(event.message_id, "901")
        self.assertIn("approval_override: owner_thread", event.channel_context)
        self.assertIn("is_designated_owner: false", event.channel_context)
        self.assertIn("role: allowlisted", event.channel_context)
        import sqlite3

        conn = sqlite3.connect(os.path.join(self.td, "approvals.sqlite3"))
        audit_actions = [
            row[0]
            for row in conn.execute(
                "SELECT action FROM audit WHERE request_id=?",
                (request["request_id"],),
            ).fetchall()
        ]
        conn.close()
        self.assertIn("owner_thread_override_used", audit_actions)
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "alice", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(False, reason)
        ):
            duplicate = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(duplicate[0], "gate_rejected")

    def test_normal_allowlisted_top_level_mention_stays_direct(self):
        data = {
            "data": [
                {"id": "902", "author_id": "42", "conversation_id": "902", "text": "@testbot hi"}
            ],
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }
        state = {
            "since_id": None,
            "counts": {},
            "per_user_day": {},
            "replied_ids": [],
            "seen_event_uuids": [],
            "claims": {},
        }
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_state, "update", side_effect=lambda mutate, **kwargs: mutate(state)
        ), patch.dict(os.environ, {"XBOT_USER_ID": "999"}), patch.object(
            adapter.xbot_xapi, "get_mentions", return_value=data
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ):
            events = self.instance._poll_once()
        self.assertEqual(len(events), 1)
        self.assertEqual(self.broker.list_requests(), [])
        self.assertIn("approval_override: none", events[0].channel_context)
        self.assertIn("is_designated_owner: false", events[0].channel_context)

    def test_third_party_override_denied_or_expired_never_dispatches(self):
        created = self.broker.create_request(
            "reply",
            "903",
            event_uuid="evt-903",
            author_id="42",
            author_username="alice",
            conversation_id="999",
            trigger="poll",
            summary={
                "tweet_id": "903",
                "author_username": "alice",
                "tweet_text": "hi",
                "approval_reason": "third_party_thread_override",
                "override_scope": {
                    "gate": "owner_thread",
                    "tweet_id": "903",
                    "conversation_id": "999",
                    "author_id": "42",
                    "author_username": "alice",
                    "author_allowlisted": True,
                    "reason": "third party",
                },
            },
            now=self.clock,
        )
        rid = created["request"]["request_id"]
        self.broker.claim_delivery(rid, "test", now=self.clock)
        self.broker.attach_deliveries(
            rid,
            [{"platform": "matrix", "chat_id": "!room:s", "message_id": "$m", "status": "sent"}],
            now=self.clock,
        )
        self.assertTrue(
            self.broker.decide(
                rid,
                "deny",
                {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
                now=self.clock,
            )["ok"]
        )
        self.assertIsNone(self.broker.claim_dispatch(rid, self.runtime.owner, now=self.clock))
        expired = self.broker.create_request(
            "reply",
            "904",
            author_id="42",
            author_username="alice",
            conversation_id="999",
            summary={"tweet_id": "904", "override_scope": {"gate": "owner_thread"}},
            expires_at=self.clock - 1,
            now=self.clock,
        )
        self.broker.expire_due(self.clock)
        self.assertEqual(
            self.broker.get_request(expired["request"]["request_id"])["status"], "expired"
        ) if expired.get("created") else None

    def test_valid_override_scope_is_unused_when_owner_check_passes_at_dispatch(self):
        scope = {
            "gate": "owner_thread",
            "tweet_id": "910",
            "conversation_id": "999",
            "author_id": "42",
            "author_username": "alice",
            "author_allowlisted": True,
            "reason": "third party",
        }
        created = self.broker.create_request(
            "reply",
            "910",
            event_uuid="evt-910",
            author_id="42",
            author_username="alice",
            conversation_id="999",
            trigger="poll",
            summary={
                "tweet_id": "910",
                "author_username": "alice",
                "tweet_text": "hi",
                "approval_reason": "third_party_thread_override",
                "override_scope": scope,
            },
            meta={"override_scope": scope},
            now=self.clock,
        )
        rid = created["request"]["request_id"]
        claimed = self._approve_and_claim_request(rid)
        tweet = {"id": "910", "author_id": "42", "conversation_id": "999", "text": "hi"}
        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "alice", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertIsNone(result)
        event = self.instance.handle_message.call_args.args[0]
        self.assertIn("approval_override: none", event.channel_context)
        self.assertIn("role: allowlisted", event.channel_context)
        self.assertIn("is_designated_owner: false", event.channel_context)
        import sqlite3

        conn = sqlite3.connect(os.path.join(self.td, "approvals.sqlite3"))
        actions = [
            row[0]
            for row in conn.execute(
                "SELECT action FROM audit WHERE request_id=?",
                (rid,),
            ).fetchall()
        ]
        conn.close()
        self.assertNotIn("owner_thread_override_used", actions)

    def test_configured_owner_id_does_not_bypass_dispatch_owner_thread_gate(self):
        claimed = self.make_approved("920", conversation_id="999")
        tweet = {
            "id": "920",
            "author_id": "42",
            "conversation_id": "999",
            "text": "hi",
            "referenced_tweets": [{"type": "replied_to", "id": "999"}],
        }

        def fetch(tweet_id):
            if str(tweet_id) == "920":
                return tweet, "stranger", {}
            if str(tweet_id) == "999":
                return {"id": "999", "author_id": "55"}, "stranger", {}
            raise AssertionError(f"unexpected fetch {tweet_id}")

        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", side_effect=fetch
        ), patch.dict(
            os.environ,
            {"XBOT_OWNER_USER_IDS": "42", "XBOT_OWNER_HANDLES": "stranger"},
            clear=False,
        ):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(result[0], "gate_rejected")
        self.assertIn("not the operator", result[1])
        self.instance.handle_message.assert_not_awaited()

    def test_poll_non_allowlisted_owner_id_still_records_approval_request(self):
        data = {
            "data": [
                {
                    "id": "921",
                    "author_id": "42",
                    "text": "hi @bot",
                    "conversation_id": "921",
                }
            ],
            "includes": {"users": [{"id": "42", "username": "owner"}]},
        }
        state = {
            "since_id": None,
            "counts": {},
            "per_user_day": {},
            "replied_ids": [],
            "seen_event_uuids": [],
            "claims": {},
        }
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_state, "update", side_effect=lambda mutate, **kwargs: mutate(state)
        ), patch.dict(
            os.environ,
            {
                "XBOT_USER_ID": "999",
                "XBOT_OWNER_USER_IDS": "42",
                "XBOT_OWNER_HANDLES": "owner",
            },
            clear=False,
        ), patch.object(
            adapter.xbot_xapi, "get_mentions", return_value=data
        ):
            events = self.instance._poll_once()
        self.assertEqual(events, [])
        requests = self.broker.list_requests()
        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0]["tweet_id"], "921")
        self.assertEqual(
            requests[0]["summary"]["approval_reason"], "non_allowlisted_mention"
        )

    def test_forged_or_mismatched_override_fails_closed(self):
        created = self.broker.create_request(
            "reply",
            "905",
            event_uuid="evt-905",
            author_id="42",
            author_username="alice",
            conversation_id="999",
            trigger="poll",
            summary={
                "tweet_id": "905",
                "author_username": "alice",
                "tweet_text": "hi",
                "override_scope": {
                    "gate": "owner_thread",
                    "tweet_id": "905",
                    "conversation_id": "888",
                    "author_id": "42",
                    "author_username": "alice",
                    "author_allowlisted": True,
                    "reason": "wrong conversation",
                },
            },
            now=self.clock,
        )
        rid = created["request"]["request_id"]
        claimed = self._approve_and_claim_request(rid)
        tweet = {"id": "905", "author_id": "42", "conversation_id": "999", "text": "hi"}
        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "alice", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(False, "third party")
        ):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(result[0], "gate_rejected")
        self.assertIn("override invalid", result[1])
        forged = dict(claimed, request_id="does-not-exist")
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "alice", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(False, "third party")
        ):
            result2 = asyncio.run(self.instance.dispatch_approved_reply(forged))
        self.assertEqual(result2, ("gate_rejected", "approval request not found"))
        self.instance.handle_message.assert_not_awaited()

    def test_like_on_mention_default_off_only_propose_and_deduplicates(self):
        import xbot_reactions

        with patch.dict(os.environ, {"XBOT_LIKE_MODE": "propose"}, clear=False):
            saved = os.environ.pop("XBOT_LIKE_ON_MENTION", None)
            try:
                self.assertFalse(
                    xbot_reactions.xbot_settings.PluginConfig(
                        profile_home=self.td, settings={}
                    ).reactions_cfg()["on_mention"]
                )
            finally:
                if saved is not None:
                    os.environ["XBOT_LIKE_ON_MENTION"] = saved
        with patch.dict(
            os.environ,
            {"XBOT_LIKE_MODE": "propose", "XBOT_LIKE_ON_MENTION": "0"},
            clear=False,
        ), patch.object(xbot_reactions, "handle_tool_request") as handle:
            self.assertEqual(
                self.instance._maybe_propose_likes_for_mentions(
                    {"data": [{"id": "700"}]}
                ),
                0,
            )
        handle.assert_not_called()
        with patch.dict(
            os.environ,
            {"XBOT_LIKE_MODE": "auto", "XBOT_LIKE_ON_MENTION": "1"},
            clear=False,
        ), patch.object(xbot_reactions, "handle_tool_request") as handle:
            self.assertEqual(
                self.instance._maybe_propose_likes_for_mentions(
                    {"data": [{"id": "700"}]}
                ),
                0,
            )
        handle.assert_not_called()
        with patch.dict(
            os.environ,
            {"XBOT_LIKE_MODE": "propose", "XBOT_LIKE_ON_MENTION": "1"},
            clear=False,
        ), patch.object(
            xbot_reactions,
            "handle_tool_request",
            return_value={"status": "proposed", "request_id": "like-rid"},
        ) as handle:
            first = self.instance._maybe_propose_likes_for_mentions(
                {"data": [{"id": "701"}, {"id": "701"}]}
            )
            second = self.instance._maybe_propose_likes_for_mentions(
                {"data": [{"id": "701"}]}
            )
        self.assertEqual(first, 1)
        self.assertEqual(second, 0)
        self.assertEqual(handle.call_count, 1)
        self.assertEqual(handle.call_args.args[0], {"tweet_id": "701"})
        self.assertGreaterEqual(self.runtime.woken, 1)

    def test_post_approve_cap_failure_is_terminal(self):
        claimed = self.make_approved("115")
        today = time.strftime("%Y-%m-%d", time.gmtime())
        state = {
            "since_id": None,
            "replied_ids": [],
            "seen_event_uuids": [],
            "claims": {},
            "per_user_day": {},
            "day": today,
            "counts": {"replies": 20},
            "originals": {"last_post_at": 0, "day": None, "day_count": 0, "recent": []},
        }
        adapter.xbot_state.save(state)
        tweet = {"id": "115", "author_id": "42", "conversation_id": "115", "text": "hi"}
        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(adapter.xbot_worker, "owner_thread_check", return_value=(True, "")):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(result[0], "gate_rejected")
        self.assertIn("claim", result[1])
        self.instance.handle_message.assert_not_awaited()

    def test_send_success_and_failure_update_dispatch_status(self):
        claimed = self.make_approved("111")
        self.instance.handle_message = AsyncMock()
        patches = self._patches()
        for p in patches:
            p.start()
        try:
            asyncio.run(self.instance.dispatch_approved_reply(claimed))
        finally:
            for p in reversed(patches):
                p.stop()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_xapi, "post_tweet", return_value={"data": {"id": "reply-1"}}
        ):
            result = asyncio.run(self.instance.send("111", "hi", reply_to="111"))
        self.assertTrue(result.success)
        self.assertEqual(self.broker.get_request(claimed["request_id"])["status"], "dispatched")

        claimed2 = self.make_approved("112")
        # update tweet fixture id for second dispatch
        tweet = {"id": "112", "author_id": "42", "conversation_id": "112", "text": "hi"}
        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(adapter.xbot_worker, "owner_thread_check", return_value=(True, "")):
            asyncio.run(self.instance.dispatch_approved_reply(claimed2))
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_xapi, "post_tweet", side_effect=adapter.xbot_xapi.XApiError("HTTP 500")
        ):
            result2 = asyncio.run(self.instance.send("112", "hi", reply_to="112"))
        self.assertFalse(result2.success)
        self.assertEqual(self.broker.get_request(claimed2["request_id"])["status"], "post_failed")

        claimed3 = self.make_approved("113")
        tweet3 = {"id": "113", "author_id": "42", "conversation_id": "113", "text": "hi"}
        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet3, "stranger", {})
        ), patch.object(adapter.xbot_worker, "owner_thread_check", return_value=(True, "")):
            asyncio.run(self.instance.dispatch_approved_reply(claimed3))
        event = self.instance.handle_message.await_args.args[0]
        asyncio.run(self.instance.on_processing_complete(event, types.SimpleNamespace(value="failure")))
        self.assertEqual(self.broker.get_request(claimed3["request_id"])["status"], "dispatch_failed")


    def _stream_raw(self, *, tweet_id, author_id, author, conversation_id, references=None):
        payload = {
            "id": tweet_id,
            "author_id": author_id,
            "conversation_id": conversation_id,
            "text": "hi @testbot",
        }
        if references:
            payload["referenced_tweets"] = references
        includes = {"users": [{"id": author_id, "username": author}]}
        return {
            "data": {
                "event_type": "post.mention.create",
                "event_uuid": f"evt-{tweet_id}",
                "payload": payload,
                "includes": includes,
            }
        }

    def _stream_state(self):
        return {
            "since_id": None,
            "counts": {},
            "per_user_day": {},
            "replied_ids": [],
            "seen_event_uuids": [],
            "claims": {},
        }

    def test_stream_allowlisted_quote_of_bot_hydrates_refs_before_pending_scan(self):
        raw = self._stream_raw(
            tweet_id="901",
            author_id="42",
            author="alice",
            conversation_id="500",
            references=[
                {"type": "replied_to", "id": "500"},
                {"type": "quoted", "id": "700"},
            ],
        )
        state = self._stream_state()
        tweets = {
            "500": ({"id": "500", "author_id": "55", "text": "third party"}, "stranger"),
            "700": ({"id": "700", "author_id": "999", "text": "bot post"}, "testbot"),
        }

        def fetch(tweet_id):
            tweet, author = tweets[str(tweet_id)]
            return dict(tweet), author, {}

        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_worker, "_fetch_tweet", side_effect=fetch
        ) as fetch_mock:
            message = self.instance._prepare_stream_event(raw)
        self.assertIsNotNone(message)
        self.assertEqual(message.message_id, "901")
        self.assertEqual(message.source.user_id, "alice")
        self.assertEqual(self.broker.list_requests(), [])
        fetched_ids = [call.args[0] for call in fetch_mock.call_args_list]
        self.assertIn("500", fetched_ids)
        self.assertIn("700", fetched_ids)
        self.assertEqual(fetched_ids.count("700"), 1)
        self.assertIn("Quoted post (untrusted):", message.channel_context)
        self.assertIn("@testbot: bot post", message.channel_context)

    def test_stream_non_allowlisted_hydrates_refs_for_override_scope(self):
        raw = self._stream_raw(
            tweet_id="902",
            author_id="78",
            author="stranger",
            conversation_id="500",
            references=[{"type": "replied_to", "id": "500"}],
        )
        state = self._stream_state()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            return_value=({"id": "500", "author_id": "55"}, "stranger", {}),
        ) as fetch:
            message = self.instance._prepare_stream_event(raw)
        self.assertIsNone(message)
        self.assertIn("500", [call.args[0] for call in fetch.call_args_list])
        requests = self.broker.list_requests()
        self.assertEqual(len(requests), 1)
        summary = requests[0]["summary"]
        self.assertEqual(summary["approval_reason"], "third_party_thread_override")
        scope = summary["override_scope"]
        self.assertEqual(scope["gate"], "owner_thread")
        self.assertEqual(scope["tweet_id"], "902")
        self.assertEqual(scope["conversation_id"], "500")
        self.assertEqual(scope["author_username"], "stranger")
        self.assertFalse(scope["author_allowlisted"])

    def test_stream_non_allowlisted_quote_of_bot_needs_no_override_scope(self):
        raw = self._stream_raw(
            tweet_id="903",
            author_id="78",
            author="stranger",
            conversation_id="500",
            references=[
                {"type": "replied_to", "id": "500"},
                {"type": "quoted", "id": "700"},
            ],
        )
        state = self._stream_state()
        tweets = {
            "500": ({"id": "500", "author_id": "55"}, "stranger"),
            "700": ({"id": "700", "author_id": "999"}, "testbot"),
        }

        def fetch(tweet_id):
            tweet, author = tweets[str(tweet_id)]
            return dict(tweet), author, {}

        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_worker, "_fetch_tweet", side_effect=fetch
        ):
            message = self.instance._prepare_stream_event(raw)
        self.assertIsNone(message)
        requests = self.broker.list_requests()
        self.assertEqual(len(requests), 1)
        summary = requests[0]["summary"]
        self.assertEqual(summary["approval_reason"], "non_allowlisted_mention")
        self.assertIsNone(summary.get("override_scope"))

    def test_stream_owner_check_runs_once_per_tweet(self):
        raw = self._stream_raw(
            tweet_id="904",
            author_id="42",
            author="alice",
            conversation_id="500",
            references=[{"type": "replied_to", "id": "500"}],
        )
        state = self._stream_state()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            return_value=({"id": "500", "author_id": "55"}, "stranger", {}),
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(False, "third party")
        ) as owner:
            message = self.instance._prepare_stream_event(raw)
        self.assertIsNone(message)
        self.assertEqual(owner.call_count, 1)
        self.assertEqual(len(self.broker.list_requests()), 1)


    def test_dispatch_approved_reply_owner_thread_override_carries_provenance(self):
        adapter.xbot_state.save(
            {
                "original_provenance": {
                    "777": {
                        "tweet_id": "777",
                        "subject": "DeepSeek V4.1 Flash 1214",
                        "claim": "Ranks #2 on the Artificial Analysis Intelligence Index",
                        "source_name": "Artificial Analysis",
                        "source_url": "https://artificialanalysis.ai/leaderboards/models",
                        "saved_at": 1,
                    }
                }
            },
            profile_home=self.td,
        )
        created = self.broker.create_request(
            "reply",
            "130",
            event_uuid="evt-130",
            author_id="42",
            author_username="alice",
            conversation_id="777",
            trigger="poll",
            summary={
                "tweet_id": "130",
                "author_username": "alice",
                "tweet_text": "@testbot which one was #2?",
                "approval_reason": "third_party_thread_override",
                "override_scope": {
                    "gate": "owner_thread",
                    "tweet_id": "130",
                    "conversation_id": "777",
                    "author_id": "42",
                    "author_username": "alice",
                    "author_allowlisted": True,
                    "reason": "third party",
                },
            },
            now=self.clock,
        )
        claimed = self._approve_and_claim_request(created["request"]["request_id"])
        tweet = {
            "id": "130",
            "author_id": "42",
            "conversation_id": "777",
            "referenced_tweets": [{"type": "replied_to", "id": "777"}],
            "text": "@testbot which one was #2?",
        }
        parent = {
            "id": "777",
            "author_id": "999",
            "text": "A downloadable model anyone can run at home just landed #2 on the board.",
        }

        def fetch(tweet_id):
            if str(tweet_id) == "130":
                return tweet, "alice", {}
            if str(tweet_id) == "777":
                return parent, "testbot", {}
            raise AssertionError(f"unexpected fetch {tweet_id}")

        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", side_effect=fetch
        ), patch.object(
            adapter.xbot_worker,
            "owner_thread_check",
            return_value=(False, "third party thread"),
        ):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertIsNone(result)
        self.instance.handle_message.assert_awaited_once()
        event = self.instance.handle_message.await_args.args[0]
        self.assertTrue(event.source.role_authorized)
        context = event.channel_context
        self.assertIn("approval_override: owner_thread", context)
        self.assertIn("[Operator-stored original-post provenance]", context)
        self.assertIn("original_post_tweet_id: 777", context)
        self.assertIn("subject: DeepSeek V4.1 Flash 1214", context)
        self.assertIn("source_name: Artificial Analysis", context)
        self.assertLess(
            context.index("[Gateway-verified X author]"),
            context.index("[Operator-stored original-post provenance]"),
        )
        self.assertLess(
            context.index("[/Operator-stored original-post provenance]"),
            context.index("Parent thread (nearest first):"),
        )
        state = adapter.xbot_state.load(profile_home=self.td)
        self.assertIn("777", state["original_provenance"])

if __name__ == "__main__":
    unittest.main()
