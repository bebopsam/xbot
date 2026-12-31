"""Adapter-level approval dispatch and single-event gateway authorization tests.

Uses the offline gateway stub when the Hermes gateway package is not importable,
so the adapter approval, opt-out, and quoted-context gates run in CI under plain Python.
"""
import asyncio
import json
import os
import sys
import tempfile
import threading
import time
import types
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


class _LegacyStateShim:
    """Test-only compatibility shim for obsolete xbot_state patch targets."""

    def __init__(self):
        self._saved_provenance = {}

    def load(self, **kwargs):
        return {"original_provenance": dict(self._saved_provenance)}

    def update(self, mutate, **kwargs):
        return None

    def save(self, state, **kwargs):
        import xbot_store

        profile_home = kwargs.get("profile_home")
        store = xbot_store.open_store(profile_home=profile_home)
        for tweet_id, entry in (state.get("original_provenance") or {}).items():
            payload = dict(entry)
            payload.pop("tweet_id", None)
            saved_at = payload.pop("saved_at", None)
            try:
                store.remember_provenance(
                    str(tweet_id), payload, now=int(saved_at or 1)
                )
            except Exception:
                pass
        self._saved_provenance.update(state.get("original_provenance") or {})


if HAVE_GATEWAY:
    adapter.xbot_state = _LegacyStateShim()


class FakeRuntime:
    def __init__(self, broker, owner="gw-owner"):
        self.broker = broker
        self.owner = owner
        self.started = 0
        self.stopped = 0
        self.woken = 0
        self.adapter = None
        self.like_notices = []

    def notify_like_result(self, payload):
        self.like_notices.append(dict(payload))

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
            "XBOT_ALLOWLIST": "42",
            "XBOT_OWNER_USER_IDS": "",
            "XBOT_OWNER_HANDLES": "",
            "XBOT_OPTOUT_KEYWORDS": "",
        }
        environ = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith("XBOT_")
        }
        environ.update(self.env)
        self._env = patch.dict(os.environ, environ, clear=True)
        self._env.start()
        import xbot_approval
        import xbot_store

        self.xbot_approval = xbot_approval
        self.xbot_store = xbot_store
        self.broker = xbot_approval.ApprovalBroker(now=lambda: self.clock)
        self.runtime = FakeRuntime(self.broker)
        self.instance = adapter.XbotAdapter(
            PlatformConfig(),
            approval_runtime=self.runtime,
            profile_home=self.td,
            settings={},
        )
        self.cfg = {
            "allowlist": ["42"],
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

    def _store(self):
        return self.broker.store

    def _set_usage(self, scope, subject, count):
        store = self._store()
        day = self.xbot_store.utc_day(self.clock)
        with store.transaction() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO usage_counters"
                "(profile_id, scope, day, subject, count) VALUES(?,?,?,?,?)",
                (store.profile_id, scope, day, subject or "", int(count)),
            )

    def make_approved(
        self,
        tweet_id="111",
        conversation_id=None,
        author_id="42",
        author_username="stranger",
        allowlist_generation=None,
    ):
        if allowlist_generation is None:
            store = self._store()
            allowlist_generation = int(store.get_allowlist_generation())
            if allowlist_generation <= 0:
                adapter.xbot_worker.load_config(profile_home=self.td)
                allowlist_generation = int(
                    self._store().get_allowlist_generation()
                )
        created = self.broker.create_request(
            "reply",
            tweet_id,
            event_uuid=f"evt-{tweet_id}",
            author_id=author_id,
            author_username=author_username,
            conversation_id=conversation_id or tweet_id,
            trigger="poll",
            summary={
                "tweet_id": tweet_id,
                "author_username": author_username,
                "tweet_text": "hi",
            },
            now=self.clock,
            allowlist_generation=allowlist_generation,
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
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$m",
                },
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
            "entities": {
                "mentions": [{"id": "999", "username": "testbot"}]
            },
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
            user_id_alt="42",
        )
        self.assertFalse(asyncio.run(self.instance.reauthorize_native_roles(source)))
        self.make_approved("111")
        self.assertTrue(asyncio.run(self.instance.reauthorize_native_roles(source)))
        numeric_source = adapter.SessionSource(
            platform=Platform("x"),
            chat_id="111",
            message_id="111",
            user_id="42",
        )
        self.assertTrue(asyncio.run(self.instance.reauthorize_native_roles(numeric_source)))
        renamed = adapter.SessionSource(
            platform=Platform("x"),
            chat_id="111",
            message_id="111",
            user_id="renamed_handle",
            user_id_alt="42",
        )
        self.assertTrue(asyncio.run(self.instance.reauthorize_native_roles(renamed)))
        missing_handle = adapter.SessionSource(
            platform=Platform("x"),
            chat_id="111",
            message_id="111",
            user_id="",
            user_id_alt="42",
        )
        self.assertTrue(asyncio.run(self.instance.reauthorize_native_roles(missing_handle)))
        wrong_author = adapter.SessionSource(
            platform=Platform("x"),
            chat_id="111",
            message_id="111",
            user_id="stranger",
            user_id_alt="43",
        )
        self.assertFalse(asyncio.run(self.instance.reauthorize_native_roles(wrong_author)))
        wrong_chat = adapter.SessionSource(
            platform=Platform("x"),
            chat_id="222",
            message_id="111",
            user_id="stranger",
            user_id_alt="42",
        )
        self.assertFalse(asyncio.run(self.instance.reauthorize_native_roles(wrong_chat)))
        self.runtime.owner = "different-owner"
        self.assertFalse(asyncio.run(self.instance.reauthorize_native_roles(source)))
        no_runtime = adapter.XbotAdapter(PlatformConfig(), profile_home=self.td, settings={})
        self.assertFalse(asyncio.run(no_runtime.reauthorize_native_roles(source)))

    def test_dispatch_approved_reply_allows_handle_rename_or_missing_username(self):
        for index, fetched_author in enumerate(("renamed_handle", "")):
            tweet_id = str(1500 + index)
            claimed = self.make_approved(tweet_id)
            tweet = {
                "id": tweet_id,
                "author_id": "42",
                "conversation_id": tweet_id,
                "text": "@testbot hi",
                "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
            }
            self.instance.handle_message = AsyncMock()
            with patch.object(
                adapter.xbot_worker, "load_config", return_value=self.cfg
            ), patch.object(
                adapter.xbot_worker,
                "_fetch_tweet",
                return_value=(tweet, fetched_author, {}),
            ), patch.object(
                adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
            ):
                result = asyncio.run(
                    self.instance.dispatch_approved_reply(claimed)
                )
            self.assertIsNone(result)
            self.instance.handle_message.assert_awaited_once()

    def test_dispatch_and_send_allow_verified_non_allowlisted_approval(self):
        store = self._store()
        gen = store.publish_allowlist_snapshot(
            ["42"], ["alice"], [], source="test", now=self.clock
        )["generation"]
        cfg = dict(
            self.cfg,
            allowlist=["42"],
            allowlist_ids=["42"],
            allowlist_generation=gen,
        )
        claimed = self.make_approved(
            "1500", author_id="78", allowlist_generation=gen
        )
        tweet = {
            "id": "1500",
            "author_id": "78",
            "conversation_id": "1500",
            "text": "@testbot hi",
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        self.instance.handle_message = AsyncMock()
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=cfg
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            return_value=(tweet, "stranger", {}),
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ):
            self.assertIsNone(
                asyncio.run(self.instance.dispatch_approved_reply(claimed))
            )
        claim = store.get_reply_claim("1500")
        self.assertIsNotNone(claim)
        self.assertEqual(claim["author_id"], "78")
        self.assertEqual(claim["status"], "claimed")
        self.assertEqual(
            claim.get("request_id"), claimed.get("request_id")
        )
        with patch.dict(os.environ, {"XBOT_REPLY_OUTCOME_NOTICE": "on"}), patch.object(
            adapter.xbot_worker, "load_config", return_value=cfg
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            return_value=(tweet, "stranger", {}),
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(
            adapter.xbot_outbound, "resolve_account_id", return_value="999"
        ), patch.object(
            adapter.xbot_xapi,
            "post_tweet",
            return_value={"data": {"id": "2500"}},
        ) as post:
            result = asyncio.run(
                self.instance.send("1", "final reply", reply_to="1500")
            )
        self.assertTrue(result.success, result.error)
        post.assert_called_once_with("final reply", reply_to="1500")
        recorded = store.get_reply_claim("1500")
        self.assertEqual(recorded["status"], "replied")
        self.assertEqual(recorded["reply_id"], "2500")
        with store.read() as conn:
            notice = conn.execute(
                "SELECT source_tweet_id, status, request_ref FROM reply_outcome_notices"
                " WHERE reply_id='2500'"
            ).fetchone()
        self.assertEqual(notice["source_tweet_id"], "1500")
        self.assertTrue(notice["request_ref"])
        self.assertNotEqual(notice["request_ref"], claimed["request_id"])
        actions = adapter.xbot_outbound.OutboundLedger(
            profile_home=self.td
        ).list_actions(request_id=claimed["request_id"])
        self.assertEqual(actions[0]["state"], "posted")

        # Unapproved/mismatched non-allowlisted author remains fail-closed.
        self.instance._remember_direct_mention(
            "1599", author="stranger", author_id="78", conversation_id="1599"
        )
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=cfg
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post2:
            denied = asyncio.run(self.instance.send("1", "no", reply_to="1599"))
        self.assertFalse(denied.success)
        self.assertIn("author not allowlisted", denied.error)
        post2.assert_not_called()

    def test_send_post_bind_generation_fence_terminalizes_outbound(self):
        store = self._store()
        gen = store.publish_allowlist_snapshot(
            ["42"], ["alice"], [], source="test", now=self.clock
        )["generation"]
        cfg = dict(
            self.cfg,
            allowlist=["42"],
            allowlist_ids=["42"],
            allowlist_generation=gen,
        )
        claimed = self.make_approved("1501", allowlist_generation=gen)
        tweet = {
            "id": "1501",
            "author_id": "42",
            "conversation_id": "1501",
            "text": "@testbot hi",
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        with patch.object(
            self.xbot_store.SqliteStore,
            "get_allowlist_generation",
            side_effect=[gen, gen, gen + 1],
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=cfg
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            return_value=(tweet, "alice", {}),
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(
            adapter.xbot_outbound, "resolve_account_id", return_value="999"
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            result = asyncio.run(
                self.instance.send("1", "final reply", reply_to="1501")
            )
        self.assertFalse(result.success)
        self.assertIn("allowlist changed", result.error)
        post.assert_not_called()
        action = adapter.xbot_outbound.OutboundLedger(
            profile_home=self.td
        ).list_actions(request_id=claimed["request_id"])[0]
        self.assertEqual(action["state"], "gate_rejected")
        self.assertIsNone(action.get("write_started_at"))
        self.assertEqual(
            self.broker.get_request(claimed["request_id"])["status"],
            "gate_rejected",
        )

    def test_dispatch_approved_reply_blank_env_rejects_self_mention_by_resolved_account(self):
        claimed = self.make_approved("111", author_id="999")
        tweet = {
            "id": "111",
            "author_id": "999",
            "conversation_id": "111",
            "text": "@testbot hi",
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        with patch.dict(
            os.environ,
            {"XBOT_USER_ID": "", "XBOT_BOT_USERNAME": ""},
            clear=False,
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            return_value=(tweet, "stranger", {}),
        ), patch.object(
            adapter.xbot_outbound,
            "resolve_account_id",
            return_value="999",
        ):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(result, ("gate_rejected", "self-mention"))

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
        tweet = {"id": "111", "author_id": "42", "conversation_id": "111", "text": "hi", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(False, "not the operator")
        ):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(result, ("gate_rejected", "not the operator"))
        # Author identity mismatch
        bad_tweet = {"id": "111", "author_id": "43", "conversation_id": "111", "text": "hi", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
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
        self.assertEqual(event.source.user_id, "42")
        self.assertEqual(event.source.user_name, "stranger")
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

    def test_dispatch_approved_reply_rejects_quoted_bot_handle_conflict(self):
        claimed = self.make_approved("123", conversation_id="100")
        tweet = {
            "id": "123",
            "author_id": "42",
            "conversation_id": "100",
            "text": "@testbot look",
            "referenced_tweets": [{"type": "quoted", "id": "555"}],
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        quoted = {"id": "555", "author_id": "999", "text": "bot post", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}

        def fetch(tweet_id):
            if str(tweet_id) == "123":
                return tweet, "stranger", {}
            if str(tweet_id) == "555":
                return quoted, "impostor", {}
            raise AssertionError(f"unexpected fetch {tweet_id}")

        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", side_effect=fetch
        ):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(result[0], "gate_rejected")
        self.assertIn("identity mismatch", result[1])
        self.instance.handle_message.assert_not_awaited()

    def test_dispatch_approved_reply_hydrates_quoted_bot_tweet(self):
        claimed = self.make_approved("120", conversation_id="100")
        tweet = {
            "id": "120",
            "author_id": "42",
            "conversation_id": "100",
            "text": "@testbot look",
            "referenced_tweets": [{"type": "quoted", "id": "555"}],
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        quoted = {"id": "555", "author_id": "999", "text": "bot post", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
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
        tweet = {"id": "123", "author_id": "42", "conversation_id": "123", "text": "hi", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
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
        tweet = {"id": "121", "author_id": "42", "conversation_id": "121", "text": "hi", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
        self.instance.handle_message = AsyncMock(side_effect=RuntimeError("boom"))
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(adapter.xbot_worker, "owner_thread_check", return_value=(True, "")):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(result[0], "dispatch_failed")
        store = self._store()
        day = self.xbot_store.utc_day(store.now())
        self.assertTrue(store.is_taken("121") is False)
        self.assertFalse(store.is_replied("121"))
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "42", day), 0)
        self.assertFalse(store.has_event("evt-121"))

        claimed2 = self.make_approved("122")
        tweet2 = {"id": "122", "author_id": "42", "conversation_id": "122", "text": "hi", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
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
        store2 = self._store()
        self.assertFalse(store2.is_taken("122"))
        self.assertEqual(store2.usage_count("reply", "", day), 0)
        self.instance.handle_message.assert_not_awaited()

    def test_poll_records_pending_without_event_or_counters(self):
        data = {
            "data": [
                {"id": "901", "author_id": "78", "text": "hi @bot", "conversation_id": "901", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
            ],
            "includes": {"users": [{"id": "78", "username": "stranger"}]},
        }
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.dict(os.environ, {"XBOT_USER_ID": "999"}), patch.object(
            adapter.xbot_xapi, "get_mentions", return_value=_mention_page(data)
        ):
            events = self.instance._poll_once()
        self.assertEqual(events, [])
        store = self._store()
        with store.read() as conn:
            self.assertEqual(
                conn.execute(
                    "SELECT COUNT(*) FROM reply_claims WHERE profile_id=?",
                    (store.profile_id,),
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                conn.execute(
                    "SELECT COUNT(*) FROM usage_counters WHERE profile_id=?",
                    (store.profile_id,),
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                conn.execute(
                    "SELECT COUNT(*) FROM event_dedupe WHERE profile_id=?",
                    (store.profile_id,),
                ).fetchone()[0],
                0,
            )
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
                "payload": {"id": "901", "author_id": "78", "text": "hi @bot", "conversation_id": "901", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}},
                "includes": {"users": [{"id": "78", "username": "stranger"}]},
            }
        }
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(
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
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$m",
                },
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
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                }
            ],
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }
        reason = "conversation root 999 is authored by @stranger, not the operator, and the mention does not quote the bot"
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.dict(os.environ, {"XBOT_USER_ID": "999"}), patch.object(
            adapter.xbot_xapi, "get_mentions", return_value=_mention_page(data)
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
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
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

        conn = sqlite3.connect(os.path.join(self.td, "xbot.sqlite3"))
        audit_actions = [
            row[0]
            for row in conn.execute(
                "SELECT action FROM approval_audit WHERE request_id=?",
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
                {"id": "902", "author_id": "42", "conversation_id": "902", "text": "@testbot hi", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
            ],
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.dict(os.environ, {"XBOT_USER_ID": "999"}), patch.object(
            adapter.xbot_xapi, "get_mentions", return_value=_mention_page(data)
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
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$m",
                },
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
        tweet = {"id": "910", "author_id": "42", "conversation_id": "999", "text": "hi", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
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

        actions = self._audit_actions(rid)
        self.assertNotIn("owner_thread_override_used", actions)

    def test_configured_owner_id_does_not_bypass_dispatch_owner_thread_gate(self):
        claimed = self.make_approved("920", conversation_id="999")
        tweet = {
            "id": "920",
            "author_id": "42",
            "conversation_id": "999",
            "text": "hi",
            "referenced_tweets": [{"type": "replied_to", "id": "999"}],
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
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
                    "author_id": "77",
                    "text": "hi @bot",
                    "conversation_id": "921",
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                }
            ],
            "includes": {"users": [{"id": "77", "username": "owner"}]},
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
            adapter.xbot_xapi, "get_mentions", return_value=_mention_page(data)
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
        tweet = {"id": "905", "author_id": "42", "conversation_id": "999", "text": "hi", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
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

    def test_like_on_mention_default_off_propose_auto_and_deduplicates(self):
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
                self.instance._maybe_evaluate_likes_for_mentions(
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
                self.instance._maybe_evaluate_likes_for_mentions(
                    {"data": [{"id": "703"}]}, dry_run=True
                ),
                0,
            )
        handle.assert_not_called()
        with patch.dict(
            os.environ,
            {
                "XBOT_LIKE_MODE": "auto",
                "XBOT_LIKE_ON_MENTION": "1",
                "XBOT_ALLOW_LIKES": "1",
                "XBOT_APPROVAL_MODE": "off",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "",
                "XBOT_APPROVAL_MATRIX_USER_ID": "",
            },
            clear=False,
        ), patch.object(
            xbot_reactions,
            "handle_tool_request",
            return_value={
                "status": "liked",
                "decision": "like",
                "confidence": 0.82,
                "reason_code": "useful",
                "proposal": {
                    "decision": "like",
                    "confidence": 0.82,
                    "reason_code": "useful",
                    "reason": "Evidence-backed reply.",
                },
                "undo_deadline": self.clock + 86400,
            },
        ) as handle:
            woke_before = self.runtime.woken
            notices_before = len(self.runtime.like_notices)
            auto_count = self.instance._maybe_evaluate_likes_for_mentions(
                {
                    "data": [
                        {
                            "id": "700",
                            "author_id": "42",
                            "text": "Evidence over panic",
                            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                        }
                    ],
                    "includes": {
                        "users": [{"id": "42", "username": "alice"}]
                    },
                }
            )
        self.assertEqual(auto_count, 1)
        self.assertEqual(handle.call_count, 1)
        self.assertEqual(handle.call_args.args[0], {"tweet_id": "700"})
        self.assertEqual(self.runtime.woken, woke_before)
        self.assertEqual(len(self.runtime.like_notices), notices_before + 1)
        notice = self.runtime.like_notices[-1]
        self.assertEqual(notice["tweet_id"], "700")
        self.assertEqual(notice["author_username"], "alice")
        self.assertEqual(notice["tweet_text"], "Evidence over panic")
        self.assertEqual(notice["proposal"]["confidence"], 0.82)
        self.assertEqual(notice["proposal"]["reason_code"], "useful")
        with patch.dict(
            os.environ,
            {"XBOT_LIKE_MODE": "propose", "XBOT_LIKE_ON_MENTION": "1"},
            clear=False,
        ), patch.object(
            xbot_reactions,
            "handle_tool_request",
            return_value={"status": "proposed", "request_id": "like-rid"},
        ) as handle:
            first = self.instance._maybe_evaluate_likes_for_mentions(
                {"data": [{"id": "701"}, {"id": "701"}]}
            )
            second = self.instance._maybe_evaluate_likes_for_mentions(
                {"data": [{"id": "701"}]}
            )
        self.assertEqual(first, 1)
        self.assertEqual(second, 0)
        self.assertEqual(handle.call_count, 1)
        self.assertEqual(handle.call_args.args[0], {"tweet_id": "701"})
        self.assertGreaterEqual(self.runtime.woken, 1)
        self.assertEqual(len(self.runtime.like_notices), notices_before + 1)

    def test_like_on_mention_auto_rejection_does_not_count_or_wake(self):
        import xbot_reactions

        with patch.dict(
            os.environ,
            {"XBOT_LIKE_MODE": "auto", "XBOT_LIKE_ON_MENTION": "1"},
            clear=False,
        ), patch.object(
            xbot_reactions,
            "handle_tool_request",
            return_value={"status": "rejected", "reason": "allow_likes_disabled"},
        ) as handle:
            woke_before = self.runtime.woken
            notices_before = len(self.runtime.like_notices)
            count = self.instance._maybe_evaluate_likes_for_mentions(
                {"data": [{"id": "702"}]}
            )
        self.assertEqual(count, 0)
        self.assertEqual(handle.call_count, 1)
        self.assertEqual(self.runtime.woken, woke_before)
        self.assertEqual(len(self.runtime.like_notices), notices_before)


    def test_post_approve_cap_failure_is_terminal(self):
        claimed = self.make_approved("115")
        self._set_usage("reply", "", 20)
        tweet = {"id": "115", "author_id": "42", "conversation_id": "115", "text": "hi", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(adapter.xbot_worker, "owner_thread_check", return_value=(True, "")):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(result[0], "gate_rejected")
        self.assertIn("claim", result[1])
        self.instance.handle_message.assert_not_awaited()

    def test_dispatch_abstain_is_terminal_without_cap_charge(self):
        claimed = self.make_approved("114")
        tweet = {"id": "114", "author_id": "42", "conversation_id": "114", "text": "hi", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}

        async def abstain(event):
            return await self.instance.send("114", "  NO_REPLY ", reply_to=event.message_id)

        self.instance.handle_message = AsyncMock(side_effect=abstain)
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertIsNone(result)
        post.assert_not_called()
        request = self.broker.get_request(claimed["request_id"])
        self.assertEqual(request["status"], "gate_rejected")
        self.assertNotIn("dispatching", str(request["status"]))
        store = self._store()
        claim = store.get_reply_claim("114")
        self.assertIsNotNone(claim)
        self.assertEqual(claim["status"], "abstained")
        self.assertEqual(int(claim["counted"]), 0)
        self.assertEqual(store.reply_status("114"), "already_replied")
        day = self.xbot_store.utc_day(self.clock)
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "42", day), 0)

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
        tweet = {"id": "112", "author_id": "42", "conversation_id": "112", "text": "hi", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(adapter.xbot_worker, "owner_thread_check", return_value=(True, "")):
            asyncio.run(self.instance.dispatch_approved_reply(claimed2))
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_xapi,
            "post_tweet",
            side_effect=adapter.xbot_xapi.XApiError("HTTP 500", status=500),
        ):
            result2 = asyncio.run(self.instance.send("112", "hi", reply_to="112"))
        self.assertFalse(result2.success)
        self.assertEqual(self.broker.get_request(claimed2["request_id"])["status"], "unknown")

        claimed3 = self.make_approved("113")
        tweet3 = {"id": "113", "author_id": "42", "conversation_id": "113", "text": "hi", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet3, "stranger", {})
        ), patch.object(adapter.xbot_worker, "owner_thread_check", return_value=(True, "")):
            asyncio.run(self.instance.dispatch_approved_reply(claimed3))
        event = self.instance.handle_message.await_args.args[0]
        asyncio.run(self.instance.on_processing_complete(event, types.SimpleNamespace(value="failure")))
        self.assertEqual(self.broker.get_request(claimed3["request_id"])["status"], "dispatch_failed")


    def test_dispatch_approved_reply_optout_config_error_and_keyword(self):
        claimed = self.make_approved("111")
        with patch.dict(
            os.environ, {"XBOT_OPTOUT_KEYWORDS": "###"}, clear=False
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            side_effect=AssertionError("no fetch on config error"),
        ):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(result[0], "gate_rejected")
        self.assertIn("opt-out configuration error", result[1])

        claimed2 = self.make_approved("112")
        tweet = {
            "id": "112",
            "author_id": "42",
            "conversation_id": "112",
            "text": "please stop",
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        self.instance.handle_message = AsyncMock()
        with patch.dict(
            os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop"}, clear=False
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(
            adapter.xbot_worker,
            "owner_thread_check",
            side_effect=AssertionError("owner check should not run"),
        ):
            result2 = asyncio.run(
                self.instance.dispatch_approved_reply(claimed2)
            )
        self.assertEqual(result2[0], "gate_rejected")
        self.assertIn("opt-out keyword matched", result2[1])
        self.instance.handle_message.assert_not_awaited()
        ledger = adapter.xbot_optout.OptOutLedger(profile_home=self.td)
        self.assertTrue(ledger.is_author_suppressed("stranger", "42"))

    def test_send_update_dispatch_status_gate_rejected_on_optout(self):
        claimed = self.make_approved("113")
        self.instance.handle_message = AsyncMock()
        tweet = {
            "id": "113",
            "author_id": "42",
            "conversation_id": "113",
            "text": "hello",
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ):
            asyncio.run(self.instance.dispatch_approved_reply(claimed))
        with open(os.path.join(self.td, "optout.sqlite3"), "wb") as fh:
            fh.write(b"not a sqlite database")
        with patch.dict(
            os.environ, {"XBOT_OPTOUT_KEYWORDS": ""}, clear=False
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            result = asyncio.run(self.instance.send("113", "hi", reply_to="113"))
        self.assertFalse(result.success)
        self.assertIn("opt-out ledger unavailable", result.error)
        post.assert_not_called()
        self.assertEqual(
            self.broker.get_request(claimed["request_id"])["status"],
            "gate_rejected",
        )

    def test_dispatch_approved_reply_rechecks_optout_after_owner_check(self):
        claimed = self.make_approved("114")
        self.instance.handle_message = AsyncMock()
        tweet = {
            "id": "114",
            "author_id": "42",
            "conversation_id": "114",
            "text": "hello",
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        ledger = adapter.xbot_optout.OptOutLedger(profile_home=self.td)

        def owner_check_then_suppress(*args, **kwargs):
            ledger.record_suppression(
                author_key="stranger",
                author_id="42",
                author_username="stranger",
                tweet_id="114",
                conversation_id="114",
                source_keyword="stop",
            )
            return True, ""

        with patch.dict(
            os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop"}, clear=False
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(
            adapter.xbot_worker,
            "owner_thread_check",
            side_effect=owner_check_then_suppress,
        ), patch.object(
            self.instance,
            "_claim_message",
            side_effect=AssertionError("claim should not run"),
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            result = asyncio.run(
                self.instance.dispatch_approved_reply(claimed)
            )
        self.assertEqual(result[0], "gate_rejected")
        self.assertIn("opted out", result[1])
        self.instance.handle_message.assert_not_awaited()
        post.assert_not_called()
        self.assertTrue(ledger.is_author_suppressed("stranger", "42"))

    def test_outbound_send_blank_account_resolves_and_records_action(self):
        import xbot_outbound

        claimed = self.make_approved("114")
        tweet = {"id": "114", "author_id": "42", "conversation_id": "114", "text": "hi", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ):
            self.assertIsNone(asyncio.run(self.instance.dispatch_approved_reply(claimed)))
        with patch.dict(os.environ, {"XBOT_USER_ID": ""}), patch.object(
            adapter.xbot_xapi, "whoami", return_value={"data": {"id": "999"}}
        ), patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_xapi,
            "post_tweet",
            return_value={"data": {"id": "reply-114"}},
        ) as post:
            result = asyncio.run(self.instance.send("114", "hi", reply_to="114"))
        self.assertTrue(result.success, result)
        post.assert_called_once_with("hi", reply_to="114")
        self.assertEqual(
            self.broker.get_request(claimed["request_id"])["status"], "dispatched"
        )
        ledger = xbot_outbound.OutboundLedger(profile_home=self.td)
        actions = ledger.list_actions(request_id=claimed["request_id"])
        self.assertEqual(len(actions), 1)
        self.assertEqual(actions[0]["state"], "posted")
        self.assertEqual(actions[0]["account_id"], "999")
        self.assertEqual(actions[0]["args"]["text"], "hi")

    def test_outbound_send_prewrite_gate_change_rejects_zero_writes(self):
        import xbot_outbound

        claimed = self.make_approved("115")
        tweet = {"id": "115", "author_id": "42", "conversation_id": "115", "text": "hi", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ):
            self.assertIsNone(asyncio.run(self.instance.dispatch_approved_reply(claimed)))
        changed_cfg = dict(self.cfg, allowlist=[])
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=changed_cfg
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            result = asyncio.run(self.instance.send("115", "hi", reply_to="115"))
        self.assertFalse(result.success)
        post.assert_not_called()
        self.assertEqual(
            self.broker.get_request(claimed["request_id"])["status"], "gate_rejected"
        )
        ledger = xbot_outbound.OutboundLedger(profile_home=self.td)
        actions = ledger.list_actions(request_id=claimed["request_id"])
        self.assertEqual(actions[0]["state"], "gate_rejected")
        self.assertIsNone(actions[0].get("write_started_at"))
        store = self._store()
        claim = store.get_reply_claim("115")
        self.assertEqual(claim["status"], "failed")
        self.assertEqual(int(claim["counted"]), 0)
        self.assertEqual(int(claim["send_started"]), 0)
        self.assertIsNotNone(claim.get("failed_at"))
        day = str(claim["day"] or self.xbot_store._utc_day(self.clock))
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "42", day), 0)
        self.assertFalse(store.has_event("evt-115"))

    def test_send_approval_lookup_failure_fails_closed_without_write(self):
        import xbot_outbound

        claimed = self.make_approved("116")
        original_lookup = self.instance._approval_broker.find_dispatching_reply
        calls = []

        def flaky_lookup(tweet_id, owner=None):
            calls.append(str(tweet_id))
            if len(calls) == 1:
                raise RuntimeError("broker store unavailable")
            return original_lookup(tweet_id, owner)

        with patch.object(
            self.instance._approval_broker,
            "find_dispatching_reply",
            side_effect=flaky_lookup,
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            result = asyncio.run(self.instance.send("116", "hi", reply_to="116"))
        self.assertFalse(result.success)
        self.assertIn("lookup failed", result.error)
        post.assert_not_called()
        self.assertEqual(
            self.broker.get_request(claimed["request_id"])["status"], "gate_rejected"
        )
        ledger = xbot_outbound.OutboundLedger(profile_home=self.td)
        self.assertEqual(
            ledger.list_actions(request_id=claimed["request_id"]), []
        )

    def test_send_outbound_ledger_failure_tombstones_prewrite_claim(self):
        import xbot_outbound

        claimed = self.make_approved("118")
        tweet = {"id": "118", "author_id": "42", "conversation_id": "118", "text": "hi", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ):
            self.assertIsNone(
                asyncio.run(self.instance.dispatch_approved_reply(claimed))
            )
        store = self._store()
        before = store.get_reply_claim("118")
        self.assertEqual(before["status"], "claimed")
        day = str(before["day"])
        self.assertEqual(store.usage_count("reply", "", day), 1)
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_outbound,
            "OutboundLedger",
            side_effect=RuntimeError("ledger store unavailable"),
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            result = asyncio.run(self.instance.send("118", "hi", reply_to="118"))
        self.assertFalse(result.success)
        self.assertIn("ledger unavailable", result.error)
        post.assert_not_called()
        self.assertEqual(
            self.broker.get_request(claimed["request_id"])["status"], "gate_rejected"
        )
        claim = store.get_reply_claim("118")
        self.assertEqual(claim["status"], "failed")
        self.assertEqual(int(claim["counted"]), 0)
        self.assertEqual(int(claim["send_started"]), 0)
        self.assertIsNotNone(claim.get("failed_at"))
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "42", day), 0)
        self.assertFalse(store.has_event("evt-118"))

    def test_send_without_dispatching_reply_records_id_with_notices_off(self):
        self.instance._remember_direct_mention(
            "119", text="hi", author="stranger", author_id="42", conversation_id="119"
        )
        tweet = {
            "id": "119",
            "author_id": "42",
            "conversation_id": "119",
            "text": "hi @testbot",
            "entities": {
                "mentions": [{"id": "999", "username": "testbot"}]
            },
        }
        with patch.dict(os.environ, {"XBOT_REPLY_OUTCOME_NOTICE": "off"}), patch.object(
            self.broker, "find_dispatching_reply", return_value=None
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            return_value=(tweet, "stranger", {}),
        ), patch.object(
            adapter.xbot_xapi,
            "post_tweet",
            return_value={"data": {"id": "219"}},
        ) as post:
            result = asyncio.run(self.instance.send("119", "hi", reply_to="119"))
        self.assertTrue(result.success, result.error)
        self.assertEqual(result.message_id, "219")
        post.assert_called_once_with("hi", reply_to="119")
        store = self._store()
        claim = store.get_reply_claim("119")
        self.assertEqual(claim["status"], "replied")
        self.assertEqual(claim["reply_id"], "219")
        self.assertEqual(store.status()["counts"]["reply_outcome_notices"], 0)

    def test_reply_notice_store_failure_does_not_change_adapter_send_result(self):
        target = "125"
        tweet = {
            "id": target, "author_id": "42", "conversation_id": target,
            "text": "hi @testbot", "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        self.instance._remember_direct_mention(
            target, text=tweet["text"], author="alice", author_id="42", conversation_id=target
        )
        store = self._store()
        with patch.dict(os.environ, {"XBOT_REPLY_OUTCOME_NOTICE": "on"}), patch.object(
            self.instance, "_state_store", return_value=store
        ), patch.object(
            store, "enqueue_reply_notice", side_effect=self.xbot_store.StoreError("opaque storage detail")
        ), patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "alice", {})
        ), patch.object(adapter.xbot_xapi, "post_tweet", return_value={"data": {"id": "225"}}) as post:
            with self.assertLogs("xbot_reply_notice", "WARNING") as logged:
                posted = asyncio.run(self.instance.send(target, "final", reply_to=target))
            asyncio.run(self.instance.send(target, "final", reply_to=target))
        post.assert_called_once_with("final", reply_to=target)
        self.assertTrue(posted.success)
        self.assertEqual(posted.message_id, "225")
        self.assertNotIn("opaque storage detail", "".join(logged.output))
        self.assertEqual(store.get_reply_claim(target)["status"], "replied")
        self.assertEqual(store.get_reply_claim(target)["reply_id"], "225")
        self.assertEqual(store.status()["counts"]["reply_outcome_notices"], 0)

    def test_reply_notice_never_queues_for_suppression_dry_run_or_bad_response(self):
        target = "120"
        self.instance._remember_direct_mention(
            target, text="hi", author="alice", author_id="42", conversation_id=target
        )
        tweet = {
            "id": target, "author_id": "42", "conversation_id": target,
            "text": "hi @testbot", "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }

        async def send_early_paths():
            for md in ({"_interim_send": True}, {"is_approval_prompt": True}):
                result = await self.instance.send(target, "draft", reply_to=target, metadata=md)
                self.assertEqual(result.message_id, "suppressed-interim")
            result = await self.instance.send(target, "⚠️ Hermes notice", reply_to=target)
            self.assertEqual(result.message_id, "suppressed")
            await self.instance.send(target, "dry run", reply_to=target)

        with patch.dict(os.environ, {"XBOT_REPLY_OUTCOME_NOTICE": "on"}), patch.object(
            adapter.xbot_xapi, "post_tweet", return_value={"data": {"id": "not-an-id"}}
        ) as post, patch.object(adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "alice", {})):
            with patch.object(adapter.xbot_worker, "load_config", return_value=dict(self.cfg, dry_run=True)):
                asyncio.run(send_early_paths())
            post.assert_not_called()
            with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg):
                asyncio.run(self.instance.send(target, "final", reply_to=target))
            post.assert_called_once()
        self.assertEqual(self._store().status()["counts"]["reply_outcome_notices"], 0)

    def test_send_missing_author_id_fails_closed_before_claim(self):
        with patch.object(
            self.broker, "find_dispatching_reply", return_value=None
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            result = asyncio.run(self.instance.send("120", "hi", reply_to="120"))
        self.assertFalse(result.success)
        self.assertIn("author id unavailable", result.error)
        post.assert_not_called()
        self.assertIsNone(self._store().get_reply_claim("120"))

    def test_remember_mention_persists_numeric_author_id(self):
        import types
        event = types.SimpleNamespace(
            message_id="121",
            user_id="renamed_handle",
            author_id="42",
            text="hi",
            source=types.SimpleNamespace(chat_id="121"),
        )
        self.instance._remember_mention(event)
        self.assertEqual(self.instance._mention_author_ids.get("121"), "42")
        self.assertEqual(self.instance._authors.get("121"), "renamed_handle")

    def test_pending_send_counted_before_slow_approval_context_lookup(self):
        claimed = self.make_approved("117")
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_outbound, "resolve_account_id", return_value="999"
        ):
            outbound_context, request = self.instance._approval_outbound_context(
                "117"
            )
            self.assertIsNotNone(outbound_context)
            self.assertTrue(
                self.instance._claim_message(
                    "117",
                    "stranger",
                    author_id=str(request.get("author_id") or "42"),
                )
            )
        ledger = outbound_context["ledger"]
        scope = {
            "kind": "outbound",
            "account_id": "999",
            "target_tweet_id": "117",
            "author_id": str(request.get("author_id") or ""),
            "author_username": str(request.get("author_username") or "")
            .strip()
            .lower()
            .lstrip("@"),
            "conversation_id": str(request.get("conversation_id") or "117"),
        }
        action, created = ledger.ensure_action_for_request(
            request,
            action_kind="mention_reply",
            account_id="999",
            scope=scope,
            args={"text": "clean reply", "tweet_id": "117"},
            allow_dispatching=True,
            now=ledger.now(),
        )
        self.assertTrue(created)
        self.assertEqual(action["state"], "approved")

        slow_started = threading.Event()
        release_slow = threading.Event()
        calls = {"n": 0}
        calls_lock = threading.Lock()

        def fake_context(target):
            with calls_lock:
                calls["n"] += 1
                call_number = calls["n"]
            if call_number == 1:
                slow_started.set()
                release_slow.wait(2)
            return outbound_context, dict(request)

        with patch.dict(
            os.environ,
            {
                "XBOT_MODERATION_MODE": "local",
                "XBOT_MODERATION_BLOCKLIST": "forbidden",
            },
            clear=False,
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_xapi,
            "post_tweet",
            return_value={"data": {"id": "reply-117"}},
        ) as post, patch.object(
            self.instance,
            "_approval_outbound_context",
            side_effect=fake_context,
        ):
            async def go():
                clean = asyncio.create_task(
                    self.instance.send("1", "clean reply", reply_to="117")
                )
                try:
                    await asyncio.to_thread(slow_started.wait, 2)
                    blocked = asyncio.create_task(
                        self.instance.send("1", "forbidden reply", reply_to="117")
                    )
                    blocked_result = await asyncio.wait_for(blocked, 5)
                    store = self._store()
                    claim_mid = store.get_reply_claim("117")
                    request_mid = self.broker.get_request(claimed["request_id"])
                    actions_mid = ledger.list_actions(
                        request_id=claimed["request_id"]
                    )
                    release_slow.set()
                    clean_result = await asyncio.wait_for(clean, 5)
                    return (
                        blocked_result,
                        clean_result,
                        claim_mid,
                        request_mid,
                        actions_mid,
                    )
                finally:
                    release_slow.set()

            (
                blocked_result,
                clean_result,
                claim_mid,
                request_mid,
                actions_mid,
            ) = asyncio.run(go())

        self.assertFalse(blocked_result.success)
        self.assertIn("moderation blocked", blocked_result.error)
        self.assertIsNotNone(claim_mid)
        self.assertEqual(claim_mid["status"], "claimed")
        self.assertEqual(int(claim_mid["send_started"]), 0)
        self.assertEqual(request_mid["status"], "dispatching")
        self.assertEqual(len(actions_mid), 1)
        self.assertEqual(actions_mid[0]["state"], "approved")
        self.assertTrue(clean_result.success, clean_result.error)
        post.assert_called_once_with("clean reply", reply_to="117")
        self.assertEqual(
            self.broker.get_request(claimed["request_id"])["status"],
            "dispatched",
        )
        final_claim = self._store().get_reply_claim("117")
        self.assertEqual(final_claim["status"], "replied")
        final_actions = ledger.list_actions(request_id=claimed["request_id"])
        self.assertEqual(len(final_actions), 1)
        self.assertEqual(final_actions[0]["state"], "posted")

    def _stream_raw(self, *, tweet_id, author_id, author, conversation_id, references=None):
        payload = {
            "id": tweet_id,
            "author_id": author_id,
            "conversation_id": conversation_id,
            "text": "hi @testbot",
            "entities": {
                "mentions": [{"id": "999", "username": "testbot"}]
            },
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

    def _bot_rooted_fetch(self, tweet_id, author_id, author, conversation_id, root_id="500"):
        tweet = {
            "id": tweet_id,
            "author_id": author_id,
            "conversation_id": conversation_id,
            "text": "hi @testbot",
            "entities": {
                "mentions": [{"id": "999", "username": "testbot"}]
            },
            "referenced_tweets": [{"type": "replied_to", "id": root_id}],
        }
        root = {"id": root_id, "author_id": "999", "text": "bot post", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
        root_id = str(root_id)

        def fetch(fetch_id):
            fetch_id = str(fetch_id)
            if fetch_id == str(tweet_id):
                return dict(tweet), author, {}
            if fetch_id == root_id:
                return dict(root), "testbot", {}
            raise AssertionError(f"unexpected fetch {fetch_id}")

        return fetch

    def _poll_data(self, tweet_id, author_id, author, conversation_id, root_id="500"):
        return {
            "data": [
                {
                    "id": tweet_id,
                    "author_id": author_id,
                    "conversation_id": conversation_id,
                    "referenced_tweets": [{"type": "replied_to", "id": root_id}],
                    "text": "hi @testbot",
                    "entities": {
                        "mentions": [{"id": "999", "username": "testbot"}]
                    },
                }
            ],
            "includes": {"users": [{"id": author_id, "username": author}]},
        }

    def _audit_actions(self, request_id):
        store = self.broker.store
        with store.transaction() as conn:
            rows = conn.execute(
                "SELECT action FROM approval_audit"
                " WHERE profile_id=? AND request_id=?",
                (store.profile_id, request_id),
            ).fetchall()
        return [row["action"] for row in rows]

    def _audit_details(self, request_id, action):
        store = self.broker.store
        with store.transaction() as conn:
            rows = conn.execute(
                "SELECT detail FROM approval_audit"
                " WHERE profile_id=? AND request_id=? AND action=?",
                (store.profile_id, request_id, action),
            ).fetchall()
        return [row["detail"] for row in rows]

    def _reset_adapter_state(self):
        store = self.broker.store
        with store.transaction() as conn:
            conn.execute(
                "DELETE FROM reply_claims WHERE profile_id=?",
                (store.profile_id,),
            )
            conn.execute(
                "DELETE FROM usage_counters WHERE profile_id=?",
                (store.profile_id,),
            )
            conn.execute(
                "DELETE FROM event_dedupe WHERE profile_id=?",
                (store.profile_id,),
            )

    def _seed_adapter_extra(self, extra):
        store = self.broker.store
        for tweet_id in extra.get("replied_ids") or []:
            store.record_reply(
                str(tweet_id), author="alice", reply_id="prior", now=self.clock
            )
        for tweet_id, entry in (extra.get("claims") or {}).items():
            store.claim_mention(
                str(tweet_id),
                author=str((entry or {}).get("author") or ""),
                now=self.clock,
            )
        for author, count in (extra.get("per_user_day") or {}).items():
            self._set_usage("reply", author, count)
        counts = extra.get("counts") or {}
        if "replies" in counts:
            self._set_usage("reply", "", counts["replies"])

    def test_stream_allowlisted_bot_rooted_reply_is_direct_without_skip_logs(self):
        raw = self._stream_raw(
            tweet_id="910",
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
            side_effect=self._bot_rooted_fetch("910", "42", "alice", "500"),
        ), self.assertLogs("plugins.platforms.xbot", level="INFO") as logs:
            message = self.instance._prepare_stream_event(raw)
        self.assertIsNotNone(message)
        self.assertEqual(message.message_id, "910")
        self.assertEqual(message.source.user_id, "42")
        self.assertEqual(message.source.user_name, "alice")
        self.assertEqual(self.broker.list_requests(), [])
        joined = "\n".join(logs.output)
        self.assertIn("bot_rooted_owner_thread=true", joined)
        self.assertNotIn("xbot skip", joined)
        self.assertNotIn("third-party", joined.lower())
        self.assertNotIn("override", joined.lower())

    def test_poll_allowlisted_bot_rooted_reply_is_direct_without_skip_logs(self):
        data = self._poll_data("911", "42", "alice", "500")
        state = self._stream_state()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_state, "update", side_effect=lambda mutate, **kwargs: mutate(state)
        ), patch.object(
            adapter.xbot_xapi, "get_mentions", return_value=_mention_page(data)
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            side_effect=self._bot_rooted_fetch("911", "42", "alice", "500"),
        ), self.assertLogs("plugins.platforms.xbot", level="INFO") as logs:
            events = self.instance._poll_once()
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].message_id, "911")
        self.assertEqual(self.broker.list_requests(), [])
        joined = "\n".join(logs.output)
        self.assertIn("bot_rooted_owner_thread=true", joined)
        self.assertNotIn("xbot skip", joined)
        self.assertNotIn("third-party", joined.lower())

    def test_stream_non_allowlisted_bot_rooted_mention_single_pending_log(self):
        raw = self._stream_raw(
            tweet_id="912",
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
            side_effect=self._bot_rooted_fetch("912", "78", "stranger", "500"),
        ), self.assertLogs("plugins.platforms.xbot", level="INFO") as logs:
            message = self.instance._prepare_stream_event(raw)
        self.assertIsNone(message)
        requests = self.broker.list_requests()
        self.assertEqual(len(requests), 1)
        request = requests[0]
        self.assertEqual(request["summary"]["approval_reason"], "non_allowlisted_mention")
        self.assertIsNone(request["summary"].get("override_scope"))
        prompt = self.xbot_approval.format_prompt(
            request, now=self.clock, platform="matrix"
        )
        self.assertIn("X mention reply", prompt)
        self.assertNotIn("third-party", prompt.lower())
        joined = "\n".join(logs.output)
        self.assertIn("xbot approval pending 912", joined)
        self.assertIn("reason=non_allowlisted_mention", joined)
        self.assertIn("override=none", joined)
        self.assertNotIn("xbot skip", joined)
        self.assertNotIn("third-party", joined.lower())

    def test_poll_non_allowlisted_bot_rooted_mention_single_pending_log(self):
        data = self._poll_data("913", "78", "stranger", "500")
        state = self._stream_state()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_state, "update", side_effect=lambda mutate, **kwargs: mutate(state)
        ), patch.object(
            adapter.xbot_xapi, "get_mentions", return_value=_mention_page(data)
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            side_effect=self._bot_rooted_fetch("913", "78", "stranger", "500"),
        ), self.assertLogs("plugins.platforms.xbot", level="INFO") as logs:
            events = self.instance._poll_once()
        self.assertEqual(events, [])
        requests = self.broker.list_requests()
        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0]["summary"]["approval_reason"], "non_allowlisted_mention")
        self.assertIsNone(requests[0]["summary"].get("override_scope"))
        joined = "\n".join(logs.output)
        self.assertIn("xbot approval pending 913", joined)
        self.assertNotIn("xbot skip", joined)
        self.assertNotIn("third-party", joined.lower())

    def test_stream_third_party_override_has_no_skip_log(self):
        raw = self._stream_raw(
            tweet_id="914",
            author_id="42",
            author="alice",
            conversation_id="999",
            references=[{"type": "replied_to", "id": "999"}],
        )
        state = self._stream_state()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            return_value=({"id": "999", "author_id": "55"}, "stranger", {}),
        ), self.assertLogs("plugins.platforms.xbot", level="INFO") as logs:
            message = self.instance._prepare_stream_event(raw)
        self.assertIsNone(message)
        requests = self.broker.list_requests()
        self.assertEqual(len(requests), 1)
        request = requests[0]
        self.assertEqual(
            request["summary"]["approval_reason"], "third_party_thread_override"
        )
        self.assertEqual(request["summary"]["override_scope"]["gate"], "owner_thread")
        prompt = self.xbot_approval.format_prompt(
            request, now=self.clock, platform="matrix"
        )
        self.assertIn("third-party thread override", prompt.lower())
        joined = "\n".join(logs.output)
        self.assertIn("xbot approval pending 914", joined)
        self.assertIn("reason=third_party_thread_override", joined)
        self.assertNotIn("xbot skip", joined)

    def test_terminal_skips_still_log_when_approval_not_created(self):
        raw = self._stream_raw(
            tweet_id="915",
            author_id="78",
            author="stranger",
            conversation_id="500",
            references=[{"type": "replied_to", "id": "500"}],
        )
        with patch.dict(os.environ, {"XBOT_APPROVAL_MODE": "off"}):
            state = self._stream_state()
            with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
                adapter, "check_requirements", return_value=True
            ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
                adapter.xbot_worker,
                "_fetch_tweet",
                side_effect=self._bot_rooted_fetch("915", "78", "stranger", "500"),
            ), self.assertLogs("plugins.platforms.xbot", level="INFO") as logs:
                message = self.instance._prepare_stream_event(raw)
        self.assertIsNone(message)
        joined = "\n".join(logs.output)
        self.assertIn("xbot skip 915", joined)
        self.assertIn("author not allowlisted", joined)
        self.assertNotIn("xbot approval pending", joined)
        raw2 = self._stream_raw(
            tweet_id="916",
            author_id="42",
            author="alice",
            conversation_id="999",
            references=[{"type": "replied_to", "id": "999"}],
        )
        with patch.dict(os.environ, {"XBOT_APPROVAL_MAX_PENDING": "0"}):
            state2 = self._stream_state()
            with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
                adapter, "check_requirements", return_value=True
            ), patch.object(adapter.xbot_state, "load", return_value=state2), patch.object(
                adapter.xbot_worker,
                "_fetch_tweet",
                return_value=({"id": "999", "author_id": "55"}, "stranger", {}),
            ), self.assertLogs("plugins.platforms.xbot", level="INFO") as logs2:
                message2 = self.instance._prepare_stream_event(raw2)
        self.assertIsNone(message2)
        joined2 = "\n".join(logs2.output)
        self.assertIn("xbot skip 916", joined2)
        self.assertNotIn("xbot approval pending", joined2)

    def test_stream_self_bot_mention_is_skipped_before_owner_gate(self):
        raw = self._stream_raw(
            tweet_id="917",
            author_id="999",
            author="testbot",
            conversation_id="917",
        )
        state = self._stream_state()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            side_effect=AssertionError("self-mention must not fetch"),
        ), self.assertLogs("plugins.platforms.xbot", level="INFO") as logs:
            message = self.instance._prepare_stream_event(raw)
        self.assertIsNone(message)
        joined = "\n".join(logs.output)
        self.assertIn("self-mention", joined)
        self.assertNotIn("xbot approval pending", joined)
        self.assertEqual(self.broker.list_requests(), [])

    def test_poll_bot_rooted_owner_loop_protections_skip_and_no_dispatch(self):
        for extra, expected in (
            ({"replied_ids": ["918"]}, "already replied"),
            ({"claims": {"918": {"author": "alice"}}}, "already in flight"),
        ):
            with self.subTest(expected=expected):
                data = self._poll_data("918", "42", "alice", "500")
                state = {**self._stream_state(), **extra}
                self._reset_adapter_state()
                self._seed_adapter_extra(extra)
                with patch.object(
                    adapter.xbot_worker, "load_config", return_value=self.cfg
                ), patch.object(
                    adapter, "check_requirements", return_value=True
                ), patch.object(
                    adapter.xbot_state, "load", return_value=state
                ), patch.object(
                    adapter.xbot_state,
                    "update",
                    side_effect=lambda mutate, **kwargs: mutate(state),
                ), patch.object(
                    adapter.xbot_xapi, "get_mentions", return_value=_mention_page(data)
                ), patch.object(
                    adapter.xbot_worker,
                    "_fetch_tweet",
                    side_effect=AssertionError("owner check must not run"),
                ), self.assertLogs(
                    "plugins.platforms.xbot", level="INFO"
                ) as logs:
                    events = self.instance._poll_once()
                self.assertEqual(events, [])
                self.assertEqual(self.broker.list_requests(), [])
                joined = "\n".join(logs.output)
                self.assertIn("xbot skip 918", joined)
                self.assertIn(expected, joined)
                self.assertNotIn("xbot approval pending", joined)

        for extra, expected in (
            ({"per_user_day": {"42": 5}}, "per-user daily cap"),
            ({"counts": {"replies": 20}}, "daily reply cap"),
        ):
            with self.subTest(expected=expected):
                data = self._poll_data("918", "42", "alice", "500")
                state = {**self._stream_state(), **extra}
                self._reset_adapter_state()
                self._seed_adapter_extra(extra)
                with patch.object(
                    adapter.xbot_worker, "load_config", return_value=self.cfg
                ), patch.object(
                    adapter, "check_requirements", return_value=True
                ), patch.object(
                    adapter.xbot_state, "load", return_value=state
                ), patch.object(
                    adapter.xbot_state,
                    "update",
                    side_effect=lambda mutate, **kwargs: mutate(state),
                ), patch.object(
                    adapter.xbot_xapi, "get_mentions", return_value=_mention_page(data)
                ), patch.object(
                    adapter.xbot_worker,
                    "_fetch_tweet",
                    return_value=(
                        {"id": "500", "author_id": "999", "text": "bot post", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}},
                        "testbot",
                        {},
                    ),
                ), self.assertLogs(
                    "plugins.platforms.xbot", level="INFO"
                ) as logs:
                    events = self.instance._poll_once()
                self.assertEqual(events, [])
                self.assertEqual(self.broker.list_requests(), [])
                joined = "\n".join(logs.output)
                self.assertIn("xbot skip 918", joined)
                self.assertIn(expected, joined)
                self.assertNotIn("xbot approval pending", joined)

    def test_poll_id_only_bot_self_mention_skipped_before_owner_fetch(self):
        data = self._poll_data("919", "999", "renamed_bot", "919")
        state = self._stream_state()
        with patch.dict(
            os.environ, {"XBOT_USER_ID": "999", "XBOT_BOT_USERNAME": ""}
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(
            adapter.xbot_state, "load", return_value=state
        ), patch.object(
            adapter.xbot_state,
            "update",
            side_effect=lambda mutate, **kwargs: mutate(state),
        ), patch.object(
            adapter.xbot_xapi, "get_mentions", return_value=_mention_page(data)
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            side_effect=AssertionError("self-mention must not fetch"),
        ), self.assertLogs("plugins.platforms.xbot", level="INFO") as logs:
            events = self.instance._poll_once()
        self.assertEqual(events, [])
        self.assertEqual(self.broker.list_requests(), [])
        joined = "\n".join(logs.output)
        self.assertIn("xbot skip 919", joined)
        self.assertIn("self-mention", joined)
        self.assertNotIn("xbot approval pending", joined)

    def test_stream_id_only_bot_self_mention_skipped_without_fetch_or_approval(self):
        raw = self._stream_raw(
            tweet_id="935",
            author_id="999",
            author="renamed_bot",
            conversation_id="500",
        )
        state = self._stream_state()
        with patch.dict(
            os.environ, {"XBOT_USER_ID": "999", "XBOT_BOT_USERNAME": ""}
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(
            adapter.xbot_state, "load", return_value=state
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            side_effect=AssertionError("self-mention must not fetch"),
        ), self.assertLogs("plugins.platforms.xbot", level="INFO") as logs:
            message = self.instance._prepare_stream_event(raw)
        self.assertIsNone(message)
        joined = "\n".join(logs.output)
        self.assertIn("self-mention", joined)
        self.assertNotIn("xbot approval pending", joined)
        self.assertEqual(self.broker.list_requests(), [])

    def test_stream_hydrated_id_only_bot_self_mention_skipped_before_owner_fetch(self):
        raw = self._stream_raw(
            tweet_id="936",
            author_id="42",
            author="renamed_bot",
            conversation_id="500",
        )
        del raw["data"]["payload"]["author_id"]
        raw["data"]["includes"]["users"] = []
        state = self._stream_state()

        def fetch(tweet_id):
            if str(tweet_id) == "936":
                return (
                    {
                        "id": "936",
                        "author_id": "999",
                        "conversation_id": "500",
                        "text": "self mention",
                        "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                    },
                    "renamed_bot",
                    {},
                )
            raise AssertionError(f"owner/ref fetch must not run: {tweet_id}")

        with patch.dict(
            os.environ, {"XBOT_USER_ID": "999", "XBOT_BOT_USERNAME": ""}
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(
            adapter.xbot_state, "load", return_value=state
        ), patch.object(
            adapter.xbot_worker, "_fetch_tweet", side_effect=fetch
        ), self.assertLogs("plugins.platforms.xbot", level="INFO") as logs:
            message = self.instance._prepare_stream_event(raw)
        self.assertIsNone(message)
        joined = "\n".join(logs.output)
        self.assertIn("self-mention", joined)
        self.assertNotIn("xbot approval pending", joined)
        self.assertEqual(self.broker.list_requests(), [])

    def test_stream_pending_duplicate_suppresses_skip_and_new_pending_log(self):
        created = self.broker.create_request(
            "reply",
            "937",
            event_uuid="evt-937",
            author_id="78",
            author_username="stranger",
            conversation_id="500",
            trigger="stream",
            summary={
                "tweet_id": "937",
                "author_username": "stranger",
                "tweet_text": "hi @testbot",
                "approval_reason": "non_allowlisted_mention",
            },
            now=self.clock,
        )
        self.assertTrue(created.get("created"))
        self.assertTrue(self.instance._has_pending_reply_request("937"))
        raw = self._stream_raw(
            tweet_id="937",
            author_id="78",
            author="stranger",
            conversation_id="500",
            references=[{"type": "replied_to", "id": "500"}],
        )
        state = self._stream_state()
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(
            adapter.xbot_state, "load", return_value=state
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            side_effect=self._bot_rooted_fetch("937", "78", "stranger", "500"),
        ), self.assertLogs("plugins.platforms.xbot", level="INFO") as logs:
            message = self.instance._prepare_stream_event(raw)
        self.assertIsNone(message)
        joined = "\n".join(logs.output)
        self.assertNotIn("xbot skip", joined)
        self.assertNotIn("xbot approval pending", joined)
        requests = self.broker.list_requests()
        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0]["status"], "pending_delivery")

    def test_poll_pending_duplicate_suppresses_skip_and_new_pending_log(self):
        created = self.broker.create_request(
            "reply",
            "938",
            event_uuid="evt-938",
            author_id="78",
            author_username="stranger",
            conversation_id="500",
            trigger="poll",
            summary={
                "tweet_id": "938",
                "author_username": "stranger",
                "tweet_text": "hi @testbot",
                "approval_reason": "non_allowlisted_mention",
            },
            now=self.clock,
        )
        self.assertTrue(created.get("created"))
        data = self._poll_data("938", "78", "stranger", "500")
        state = self._stream_state()
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(
            adapter.xbot_state, "load", return_value=state
        ), patch.object(
            adapter.xbot_state,
            "update",
            side_effect=lambda mutate, **kwargs: mutate(state),
        ), patch.object(
            adapter.xbot_xapi, "get_mentions", return_value=_mention_page(data)
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            side_effect=self._bot_rooted_fetch("938", "78", "stranger", "500"),
        ), self.assertLogs("plugins.platforms.xbot", level="INFO") as logs:
            events = self.instance._poll_once()
        self.assertEqual(events, [])
        joined = "\n".join(logs.output)
        self.assertNotIn("xbot skip", joined)
        self.assertNotIn("xbot approval pending", joined)
        requests = self.broker.list_requests()
        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0]["status"], "pending_delivery")

    def test_stream_approved_request_duplicate_suppresses_skip_log(self):
        created = self.broker.create_request(
            "reply",
            "939",
            event_uuid="evt-939",
            author_id="78",
            author_username="stranger",
            conversation_id="500",
            trigger="stream",
            summary={
                "tweet_id": "939",
                "author_username": "stranger",
                "tweet_text": "hi @testbot",
                "approval_reason": "non_allowlisted_mention",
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
                "approve",
                {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$m",
                },
                now=self.clock,
            )["ok"]
        )
        self.assertEqual(self.broker.get_request(rid)["status"], "approved")
        self.assertTrue(self.instance._has_pending_reply_request("939"))
        raw = self._stream_raw(
            tweet_id="939",
            author_id="78",
            author="stranger",
            conversation_id="500",
            references=[{"type": "replied_to", "id": "500"}],
        )
        state = self._stream_state()
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(
            adapter.xbot_state, "load", return_value=state
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            side_effect=self._bot_rooted_fetch("939", "78", "stranger", "500"),
        ), self.assertLogs("plugins.platforms.xbot", level="INFO") as logs:
            message = self.instance._prepare_stream_event(raw)
        self.assertIsNone(message)
        joined = "\n".join(logs.output)
        self.assertNotIn("xbot skip", joined)
        self.assertNotIn("xbot approval pending", joined)
        requests = self.broker.list_requests()
        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0]["status"], "approved")

    def test_stream_bot_identity_mismatch_escalates_to_third_party_override(self):
        cases = [
            ("940", "999", {"id": "500", "author_id": "123"}, "testbot", "identity mismatch"),
            ("941", "", {"id": "500", "author_id": "123"}, "testbot", "unverified"),
            ("942", "999", {"id": "500", "author_id": "999"}, "otherbot", "identity mismatch"),
        ]
        for tweet_id, bot_user_id, root_tweet, root_handle, expected in cases:
            raw = self._stream_raw(
                tweet_id=tweet_id,
                author_id="42",
                author="alice",
                conversation_id="500",
                references=[{"type": "replied_to", "id": "500"}],
            )
            state = self._stream_state()
            with patch.dict(
                os.environ,
                {"XBOT_USER_ID": bot_user_id, "XBOT_BOT_USERNAME": "testbot"},
            ), patch.object(
                adapter.xbot_worker, "load_config", return_value=self.cfg
            ), patch.object(
                adapter, "check_requirements", return_value=True
            ), patch.object(
                adapter.xbot_state, "load", return_value=state
            ), patch.object(
                adapter.xbot_worker,
                "_fetch_tweet",
                return_value=(root_tweet, root_handle, {}),
            ), self.assertLogs(
                "plugins.platforms.xbot", level="INFO"
            ) as logs:
                with self.subTest(tweet_id=tweet_id):
                    message = self.instance._prepare_stream_event(raw)
            self.assertIsNone(message)
            requests = [
                req
                for req in self.broker.list_requests()
                if str(req.get("tweet_id")) == tweet_id
            ]
            if not bot_user_id:
                # Handle-only / blank numeric identity fails the summon
                # preflight closed: no approval request is created at all.
                self.assertEqual(requests, [])
                self.assertIn("xbot skip", "\n".join(logs.output))
                continue
            self.assertEqual(len(requests), 1)
            request = requests[0]
            self.assertEqual(
                request["summary"]["approval_reason"],
                "third_party_thread_override",
            )
            scope = request["summary"]["override_scope"]
            self.assertEqual(scope["gate"], "owner_thread")
            self.assertEqual(scope["conversation_id"], "500")
            self.assertTrue(scope["author_allowlisted"])
            self.assertIn(expected, scope["reason"])
            prompt = self.xbot_approval.format_prompt(
                request, now=self.clock, platform="matrix"
            )
            self.assertIn("third-party thread override", prompt.lower())
            joined = "\n".join(logs.output)
            self.assertIn("xbot approval pending", joined)
            self.assertIn("reason=third_party_thread_override", joined)
            self.assertNotIn("xbot skip", joined)

    def test_poll_bot_identity_mismatch_escalates_to_third_party_override(self):
        cases = [
            ("943", "999", {"id": "500", "author_id": "999"}, "otherbot", "identity mismatch"),
            ("944", "", {"id": "500", "author_id": "123"}, "testbot", "unverified"),
        ]
        for tweet_id, bot_user_id, root_tweet, root_handle, expected in cases:
            data = self._poll_data(tweet_id, "42", "alice", "500")
            state = self._stream_state()
            with self.subTest(tweet_id=tweet_id), patch.dict(
                os.environ,
                {"XBOT_USER_ID": bot_user_id, "XBOT_BOT_USERNAME": "testbot"},
            ), patch.object(
                adapter.xbot_worker, "load_config", return_value=self.cfg
            ), patch.object(
                adapter, "check_requirements", return_value=True
            ), patch.object(
                adapter.xbot_state, "load", return_value=state
            ), patch.object(
                adapter.xbot_state,
                "update",
                side_effect=lambda mutate, **kwargs: mutate(state),
            ), patch.object(
                adapter.xbot_xapi, "get_mentions", return_value=_mention_page(data)
            ), patch.object(
                adapter.xbot_xapi,
                "whoami",
                return_value={"data": {"id": "999"}},
            ), patch.object(
                adapter.xbot_worker,
                "_fetch_tweet",
                return_value=(root_tweet, root_handle, {}),
            ) as fetch:
                events = self.instance._poll_once()
            self.assertEqual(events, [])
            requests = [
                req
                for req in self.broker.list_requests()
                if str(req.get("tweet_id")) == tweet_id
            ]
            self.assertEqual(
                {str(call.args[0]) for call in fetch.call_args_list}, {"500"}
            )
            self.assertEqual(len(requests), 1)
            request = requests[0]
            self.assertEqual(
                request["summary"]["approval_reason"],
                "third_party_thread_override",
            )
            scope = request["summary"]["override_scope"]
            self.assertEqual(scope["gate"], "owner_thread")
            self.assertIn(expected, scope["reason"])
            prompt = self.xbot_approval.format_prompt(
                request, now=self.clock, platform="matrix"
            )
            self.assertIn("third-party thread override", prompt.lower())

    def test_pending_duplicate_beyond_500_newer_rows_suppresses_skip_and_pending_log(self):
        import sqlite3

        created = self.broker.create_request(
            "reply",
            "945",
            event_uuid="evt-945",
            author_id="78",
            author_username="stranger",
            conversation_id="500",
            trigger="stream",
            summary={
                "tweet_id": "945",
                "author_username": "stranger",
                "tweet_text": "hi @testbot",
                "approval_reason": "non_allowlisted_mention",
            },
            now=self.clock,
        )
        rid = created["request"]["request_id"]
        store = self.broker.store
        with store.transaction() as conn:
            for index in range(520):
                kind = ("like", "tool", "reply", "reply")[index % 4]
                status = (
                    "denied",
                    "dispatched",
                    "pending",
                    "pending_delivery",
                    "approved",
                    "gate_rejected",
                    "expired",
                    "dispatch_failed",
                )[index % 8]
                conn.execute(
                    "INSERT INTO approval_requests"
                    "(profile_id, id, request_id, kind, status, tweet_id,"
                    " created_at, expires_at)"
                    " VALUES(?,?,?,?,?,?,?,?)",
                    (
                        store.profile_id,
                        10000 + index,
                        f"bulk-{index}",
                        kind,
                        status,
                        f"other-{index}",
                        self.clock,
                        self.clock + 3600,
                    ),
                )
        self.assertTrue(self.instance._has_pending_reply_request("945"))
        self.assertNotIn(
            rid,
            [req["request_id"] for req in self.broker.list_requests(limit=500)],
        )
        raw = self._stream_raw(
            tweet_id="945",
            author_id="78",
            author="stranger",
            conversation_id="500",
            references=[{"type": "replied_to", "id": "500"}],
        )
        state = self._stream_state()
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(
            adapter.xbot_state, "load", return_value=state
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            side_effect=self._bot_rooted_fetch("945", "78", "stranger", "500"),
        ), self.assertLogs("plugins.platforms.xbot", level="INFO") as logs:
            message = self.instance._prepare_stream_event(raw)
        self.assertIsNone(message)
        joined = "\n".join(logs.output)
        self.assertNotIn("xbot skip", joined)
        self.assertNotIn("xbot approval pending", joined)
        self.assertEqual(self.broker.get_request(rid)["status"], "pending_delivery")

    def _make_terminal_reply_request(self, tweet_id, status):
        created = self.broker.create_request(
            "reply",
            tweet_id,
            event_uuid=f"evt-{tweet_id}",
            author_id="78",
            author_username="stranger",
            conversation_id="500",
            trigger="stream",
            summary={
                "tweet_id": tweet_id,
                "author_username": "stranger",
                "tweet_text": "hi @testbot",
                "approval_reason": "non_allowlisted_mention",
            },
            now=self.clock,
        )
        self.assertTrue(created.get("created"), created)
        rid = created["request"]["request_id"]
        self.broker.claim_delivery(rid, "test", now=self.clock)
        self.broker.attach_deliveries(
            rid,
            [{"platform": "matrix", "chat_id": "!room:s", "message_id": "$m", "status": "sent"}],
            now=self.clock,
        )
        if status == "denied":
            self.assertTrue(
                self.broker.decide(
                    rid,
                    "deny",
                    {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
                    expected_delivery={
                        "platform": "matrix",
                        "chat_id": "!room:s",
                        "message_id": "$m",
                    },
                    now=self.clock,
                )["ok"]
            )
        else:
            self.assertTrue(
                self.broker.decide(
                    rid,
                    "approve",
                    {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
                    expected_delivery={
                        "platform": "matrix",
                        "chat_id": "!room:s",
                        "message_id": "$m",
                    },
                    now=self.clock,
                )["ok"]
            )
            claimed = self.broker.claim_dispatch(
                rid, self.runtime.owner, now=self.clock
            )
            self.assertTrue(claimed)
            self.assertTrue(
                self.broker.complete_dispatch(
                    rid,
                    "dispatched",
                    "",
                    now=self.clock,
                    owner=claimed["dispatch_owner"],
                    fencing_token=claimed["dispatch_fencing_token"],
                    version=claimed["version"],
                )["updated"]
            )
        self.assertEqual(self.broker.get_request(rid)["status"], status)
        return rid

    def test_stream_terminal_duplicate_reply_request_emits_skip_without_new_request(self):
        for status, tweet_id in (("denied", "960"), ("dispatched", "961")):
            with self.subTest(status=status):
                rid = self._make_terminal_reply_request(tweet_id, status)
                raw = self._stream_raw(
                    tweet_id=tweet_id,
                    author_id="78",
                    author="stranger",
                    conversation_id="500",
                    references=[{"type": "replied_to", "id": "500"}],
                )
                state = self._stream_state()
                with patch.object(
                    adapter.xbot_worker, "load_config", return_value=self.cfg
                ), patch.object(
                    adapter, "check_requirements", return_value=True
                ), patch.object(
                    adapter.xbot_state, "load", return_value=state
                ), patch.object(
                    adapter.xbot_worker,
                    "_fetch_tweet",
                    side_effect=self._bot_rooted_fetch(
                        tweet_id, "78", "stranger", "500"
                    ),
                ), self.assertLogs(
                    "plugins.platforms.xbot", level="INFO"
                ) as logs:
                    message = self.instance._prepare_stream_event(raw)
                self.assertIsNone(message)
                joined = "\n".join(logs.output)
                self.assertIn(f"xbot skip {tweet_id}", joined)
                self.assertNotIn("xbot approval pending", joined)
                requests = [
                    req
                    for req in self.broker.list_requests()
                    if str(req.get("tweet_id")) == tweet_id
                ]
                self.assertEqual(len(requests), 1)
                self.assertEqual(requests[0]["request_id"], rid)
                self.assertEqual(requests[0]["status"], status)

    def test_poll_terminal_duplicate_reply_request_emits_skip_without_new_request(self):
        for status, tweet_id in (("denied", "962"), ("dispatched", "963")):
            with self.subTest(status=status):
                rid = self._make_terminal_reply_request(tweet_id, status)
                data = self._poll_data(tweet_id, "78", "stranger", "500")
                state = self._stream_state()
                with patch.object(
                    adapter.xbot_worker, "load_config", return_value=self.cfg
                ), patch.object(
                    adapter, "check_requirements", return_value=True
                ), patch.object(
                    adapter.xbot_state, "load", return_value=state
                ), patch.object(
                    adapter.xbot_state,
                    "update",
                    side_effect=lambda mutate, **kwargs: mutate(state),
                ), patch.object(
                    adapter.xbot_xapi, "get_mentions", return_value=_mention_page(data)
                ), patch.object(
                    adapter.xbot_worker,
                    "_fetch_tweet",
                    side_effect=self._bot_rooted_fetch(
                        tweet_id, "78", "stranger", "500"
                    ),
                ), self.assertLogs(
                    "plugins.platforms.xbot", level="INFO"
                ) as logs:
                    events = self.instance._poll_once()
                self.assertEqual(events, [])
                joined = "\n".join(logs.output)
                self.assertIn(f"xbot skip {tweet_id}", joined)
                self.assertNotIn("xbot approval pending", joined)
                requests = [
                    req
                    for req in self.broker.list_requests()
                    if str(req.get("tweet_id")) == tweet_id
                ]
                self.assertEqual(len(requests), 1)
                self.assertEqual(requests[0]["request_id"], rid)
                self.assertEqual(requests[0]["status"], status)

    def test_has_pending_reply_request_conservative_on_query_error(self):
        with patch.object(
            self.instance._approval_broker,
            "active_reply_request_id",
            side_effect=RuntimeError("query failed"),
        ), self.assertLogs("plugins.platforms.xbot.adapter", level="WARNING") as logs:
            self.assertTrue(self.instance._has_pending_reply_request("946"))
        self.assertIn("active reply lookup failed", "\n".join(logs.output))

    def test_dispatch_rejects_malformed_legacy_summary_or_meta(self):
        cases = (
            ("947", "legacy-summary", {}),
            ("948", {"tweet_id": "948"}, ["legacy", "list"]),
        )
        for tweet_id, summary, meta in cases:
            with self.subTest(tweet_id=tweet_id):
                created = self.broker.create_request(
                    "reply",
                    tweet_id,
                    event_uuid=f"evt-{tweet_id}",
                    author_id="42",
                    author_username="stranger",
                    conversation_id="500",
                    trigger="stream",
                    summary=summary,
                    meta=meta,
                    now=self.clock,
                )
                claimed = self._approve_and_claim_request(
                    created["request"]["request_id"]
                )
                tweet = {
                    "id": tweet_id,
                    "author_id": "42",
                    "conversation_id": "500",
                    "text": "hi",
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                }
                self.instance.handle_message = AsyncMock()
                with patch.object(
                    adapter.xbot_worker, "load_config", return_value=self.cfg
                ), patch.object(
                    adapter.xbot_worker,
                    "_fetch_tweet",
                    return_value=(tweet, "stranger", {}),
                ), patch.object(
                    adapter.xbot_worker,
                    "owner_thread_check",
                    return_value=(False, "third party"),
                ):
                    result = asyncio.run(
                        self.instance.dispatch_approved_reply(claimed)
                    )
                self.assertEqual(
                    result, ("gate_rejected", "approval request malformed")
                )
                self.instance.handle_message.assert_not_awaited()

    def test_dispatch_bot_rooted_with_malformed_summary_meta_still_dispatches(self):
        created = self.broker.create_request(
            "reply",
            "949",
            event_uuid="evt-949",
            author_id="42",
            author_username="stranger",
            conversation_id="500",
            trigger="stream",
            summary="legacy-summary",
            meta=["legacy", "meta"],
            now=self.clock,
        )
        rid = created["request"]["request_id"]
        claimed = self._approve_and_claim_request(rid)
        self.instance.handle_message = AsyncMock()
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            side_effect=self._bot_rooted_fetch("949", "42", "stranger", "500"),
        ):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertIsNone(result)
        self.instance.handle_message.assert_awaited_once()
        self.assertNotIn("owner_thread_override_used", self._audit_actions(rid))

    def test_dispatch_approved_bot_rooted_non_allowlisted_without_override(self):
        created = self.broker.create_request(
            "reply",
            "920",
            event_uuid="evt-920",
            author_id="42",
            author_username="stranger",
            conversation_id="500",
            trigger="stream",
            summary={
                "tweet_id": "920",
                "author_username": "stranger",
                "tweet_text": "hi @testbot",
                "approval_reason": "non_allowlisted_mention",
            },
            now=self.clock,
        )
        rid = created["request"]["request_id"]
        claimed = self._approve_and_claim_request(rid)
        self.instance.handle_message = AsyncMock()
        fetch = self._bot_rooted_fetch("920", "42", "stranger", "500")
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", side_effect=fetch
        ), self.assertLogs("plugins.platforms.xbot", level="INFO") as logs:
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertIsNone(result)
        self.instance.handle_message.assert_awaited_once()
        event = self.instance.handle_message.await_args.args[0]
        self.assertTrue(event.source.role_authorized)
        self.assertEqual(event.message_id, "920")
        self.assertNotIn("owner_thread_override_used", self._audit_actions(rid))
        joined = "\n".join(logs.output)
        self.assertIn("bot_rooted_owner_thread=true", joined)
        self.assertNotIn("third-party", joined.lower())
        duplicate = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(duplicate[0], "gate_rejected")
        self.instance.handle_message.assert_awaited_once()

    def test_dispatch_legacy_bot_rooted_override_row_without_third_party_audit(self):
        scope = self.xbot_approval.owner_override_scope(
            {"id": "921", "conversation_id": "500"},
            author_id="42",
            author_username="stranger",
            author_allowlisted=False,
            reason="legacy third-party classification",
        )
        created = self.broker.create_request(
            "reply",
            "921",
            event_uuid="evt-921",
            author_id="42",
            author_username="stranger",
            conversation_id="500",
            trigger="stream",
            summary={
                "tweet_id": "921",
                "author_username": "stranger",
                "tweet_text": "hi @testbot",
                "approval_reason": "third_party_thread_override",
                "override_scope": scope,
            },
            now=self.clock,
        )
        rid = created["request"]["request_id"]
        claimed = self._approve_and_claim_request(rid)
        self.instance.handle_message = AsyncMock()
        fetch = self._bot_rooted_fetch("921", "42", "stranger", "500")
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", side_effect=fetch
        ), self.assertLogs("plugins.platforms.xbot", level="INFO") as logs:
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertIsNone(result)
        self.instance.handle_message.assert_awaited_once()
        self.assertNotIn("owner_thread_override_used", self._audit_actions(rid))
        joined = "\n".join(logs.output)
        self.assertIn("bot_rooted_owner_thread=true", joined)
        self.assertNotIn("third-party", joined.lower())

    def test_stream_quoted_bot_handle_conflict_requires_override(self):
        raw = self._stream_raw(
            tweet_id="957",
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
            "500": ({"id": "500", "author_id": "55", "text": "third party", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}, "stranger"),
            "700": ({"id": "700", "author_id": "999", "text": "bot post", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}, "impostor"),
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
        self.assertEqual(summary["approval_reason"], "third_party_thread_override")
        self.assertIn("identity mismatch", summary["override_scope"]["reason"])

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
        tweets = {
            "500": ({"id": "500", "author_id": "55", "text": "third party", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}, "stranger"),
            "700": ({"id": "700", "author_id": "999", "text": "bot post", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}, "testbot"),
        }

        def fetch(tweet_id):
            tweet, author = tweets[str(tweet_id)]
            return dict(tweet), author, {}

        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(
            adapter.xbot_worker, "_fetch_tweet", side_effect=fetch
        ) as fetch_mock:
            message = self.instance._prepare_stream_event(raw)
        self.assertIsNotNone(message)
        self.assertEqual(message.message_id, "901")
        self.assertEqual(message.source.user_id, "42")
        self.assertEqual(message.source.user_name, "alice")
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
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(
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
        tweets = {
            "500": ({"id": "500", "author_id": "55"}, "stranger"),
            "700": ({"id": "700", "author_id": "999"}, "testbot"),
        }

        def fetch(tweet_id):
            tweet, author = tweets[str(tweet_id)]
            return dict(tweet), author, {}

        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(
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
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(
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

    def test_dispatch_approved_reply_ancestor_quote_resolution_runs_off_event_loop(self):
        claimed = self.make_approved("133", conversation_id="100")
        tweet = {
            "id": "133",
            "author_id": "42",
            "conversation_id": "100",
            "text": "@testbot look",
            "referenced_tweets": [{"type": "replied_to", "id": "101"}],
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        parent = {
            "id": "101",
            "author_id": "77",
            "conversation_id": "100",
            "text": "parent quotes 555",
            "referenced_tweets": [
                {"type": "replied_to", "id": "100"},
                {"type": "quoted", "id": "555"},
            ],
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        root = {"id": "100", "author_id": "42", "conversation_id": "100", "text": "root", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
        quoted = {"id": "555", "author_id": "77", "text": "ancestor quoted", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
        fetched = {
            "133": (tweet, "stranger", {}),
            "101": (parent, "bob", {}),
            "100": (root, "alice", {}),
            "555": (quoted, "bob", {}),
        }

        def fetch(tweet_id):
            return dict(fetched[str(tweet_id)][0]), fetched[str(tweet_id)][1], {}

        original = adapter.xbot_quoted.resolve_quoted
        resolve_threads = []
        loop_threads = []

        def spy(*args, **kwargs):
            resolve_threads.append(threading.get_ident())
            return original(*args, **kwargs)

        async def run():
            loop_threads.append(threading.get_ident())
            return await self.instance.dispatch_approved_reply(claimed)

        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", side_effect=fetch
        ), patch.object(adapter.xbot_quoted, "resolve_quoted", side_effect=spy):
            result = asyncio.run(run())
        self.assertIsNone(result)
        self.assertEqual(len(resolve_threads), 1)
        self.assertNotEqual(resolve_threads[0], loop_threads[0])
        event = self.instance.handle_message.call_args.args[0]
        self.assertIn("@bob: ancestor quoted", event.channel_context)

    def test_dispatch_approved_reply_retries_audit_when_dispatch_record_fails(self):
        import sqlite3

        claimed = self.make_approved("134", conversation_id="100")
        tweet = {
            "id": "134",
            "author_id": "42",
            "conversation_id": "100",
            "text": "@testbot look",
            "referenced_tweets": [{"type": "quoted", "id": "555"}],
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        quoted = {"id": "555", "author_id": "999", "text": "bot post", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}

        def fetch(tweet_id):
            if str(tweet_id) == "134":
                return dict(tweet), "stranger", {}
            if str(tweet_id) == "555":
                return dict(quoted), "testbot", {}
            raise AssertionError(f"unexpected fetch {tweet_id}")

        real_record = self.instance._approval_broker.record_audit
        audit_calls = []

        def flaky_record(action, request_id="", actor=None, detail="", now=None):
            if action == "quoted_context":
                audit_calls.append(action)
                if len(audit_calls) == 1:
                    raise RuntimeError("audit storage unavailable")
            return real_record(action, request_id, actor, detail, now=now)

        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", side_effect=fetch
        ), patch.object(
            self.instance._approval_broker,
            "record_audit",
            side_effect=flaky_record,
        ):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertIsNone(result)
        self.assertEqual(audit_calls, ["quoted_context", "quoted_context"])
        self.instance.handle_message.assert_awaited_once()
        details = self._audit_details(claimed["request_id"], "quoted_context")
        self.assertEqual(len(details), 1)
        self.assertIn("tweet=134", details[0])
        self.assertIn("quoted_id=555 status=ok", details[0])

    def test_dispatch_approved_reply_quoted_503_retries_once_and_audits(self):
        import sqlite3
        import xbot_xapi

        claimed = self.make_approved("130", conversation_id="100")
        tweet = {
            "id": "130",
            "author_id": "42",
            "conversation_id": "100",
            "text": "@testbot look",
            "referenced_tweets": [{"type": "quoted", "id": "555"}],
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        quoted = {"id": "555", "author_id": "999", "text": "bot post", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
        calls = []

        def fetch(tweet_id):
            if str(tweet_id) == "130":
                return tweet, "stranger", {}
            if str(tweet_id) == "555":
                calls.append(str(tweet_id))
                if len(calls) == 1:
                    raise xbot_xapi.XApiError("HTTP 503 on GET", 503)
                return quoted, "testbot", {}
            raise AssertionError(f"unexpected fetch {tweet_id}")

        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", side_effect=fetch
        ), patch("xbot_quoted.time.sleep") as sleep:
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertIsNone(result)
        self.assertEqual(calls, ["555", "555"])
        sleep.assert_called_once_with(0.5)
        self.instance.handle_message.assert_awaited_once()
        event = self.instance.handle_message.call_args.args[0]
        self.assertIn("Quoted post (untrusted):", event.channel_context)
        self.assertIn("@testbot: bot post", event.channel_context)
        details = self._audit_details(claimed["request_id"], "quoted_context")
        self.assertTrue(details)
        self.assertIn("status=ok", details[0])

    def test_dispatch_approved_reply_audits_nearest_ancestor_quoted_context(self):
        import sqlite3

        claimed = self.make_approved("132", conversation_id="100")
        tweet = {
            "id": "132",
            "author_id": "42",
            "conversation_id": "100",
            "text": "@testbot look",
            "referenced_tweets": [{"type": "replied_to", "id": "101"}],
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        parent = {
            "id": "101",
            "author_id": "77",
            "conversation_id": "100",
            "text": "parent quotes 555",
            "referenced_tweets": [
                {"type": "replied_to", "id": "100"},
                {"type": "quoted", "id": "555"},
            ],
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        root = {"id": "100", "author_id": "42", "conversation_id": "100", "text": "root", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
        quoted = {"id": "555", "author_id": "77", "text": "ancestor quoted", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}

        def fetch(tweet_id):
            return {
                "132": (tweet, "stranger", {}),
                "101": (parent, "bob", {}),
                "100": (root, "alice", {}),
                "555": (quoted, "bob", {}),
            }[str(tweet_id)]

        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", side_effect=fetch
        ):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertIsNone(result)
        self.instance.handle_message.assert_awaited_once()
        event = self.instance.handle_message.call_args.args[0]
        self.assertIn("Quoted post (untrusted):", event.channel_context)
        self.assertIn("@bob: ancestor quoted", event.channel_context)
        details = self._audit_details(claimed["request_id"], "quoted_context")
        self.assertTrue(details)
        self.assertIn("quoted_id=555 status=ok", details[0])

    def test_dispatch_approved_reply_quote_of_bot_fails_closed_on_fetch_failure(self):
        import sqlite3
        import xbot_xapi

        claimed = self.make_approved("131", conversation_id="100")
        tweet = {
            "id": "131",
            "author_id": "42",
            "conversation_id": "100",
            "text": "@testbot look",
            "referenced_tweets": [{"type": "quoted", "id": "555"}],
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }

        def fetch(tweet_id):
            if str(tweet_id) == "131":
                return tweet, "stranger", {}
            if str(tweet_id) == "555":
                raise xbot_xapi.XApiError("HTTP 404 Bearer secret123", 404)
            if str(tweet_id) == "100":
                return {"id": "100", "author_id": "55", "text": "root", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}, "stranger", {}
            raise AssertionError(f"unexpected fetch {tweet_id}")

        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", side_effect=fetch
        ) as fetch_mock:
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(result[0], "gate_rejected")
        self.instance.handle_message.assert_not_awaited()
        fetched_ids = [call.args[0] for call in fetch_mock.call_args_list]
        self.assertEqual(fetched_ids.count("555"), 1)
        details = self._audit_details(claimed["request_id"], "quoted_context")
        self.assertTrue(details)
        self.assertIn("status=deleted_or_protected", details[0])
        self.assertIn("reason=http_404", details[0])
        self.assertNotIn("secret123", details[0])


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
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        parent = {
            "id": "777",
            "author_id": "999",
            "text": "A downloadable model anyone can run at home just landed #2 on the board.",
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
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

    def _prepare_dispatched_claim(self, tweet_id, *, author="stranger", author_id="42"):
        self.instance._approval_broker.now_fn = lambda: self.clock
        tweet = {
            "id": tweet_id,
            "author_id": author_id,
            "conversation_id": tweet_id,
            "text": "hi",
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        claimed = self.make_approved(
            tweet_id,
            author_id=author_id,
            author_username=author,
        )
        self.instance.handle_message = AsyncMock()
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, author, {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertIsNone(result)
        return claimed, tweet

    def test_send_presend_transient_lookup_timeout_retries_and_posts_once(self):
        import xbot_outbound

        claimed, tweet = self._prepare_dispatched_claim("211")
        with patch.object(
            adapter, "PRESEND_TRANSIENT_BACKOFF_SECONDS", 0.0
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            side_effect=[
                OSError(110, "Connection timed out"),
                (tweet, "stranger", {}),
            ],
        ) as fetch, patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(
            adapter.xbot_xapi,
            "post_tweet",
            return_value={"data": {"id": "reply-211"}},
        ) as post:
            result = asyncio.run(self.instance.send("211", "hi", reply_to="211"))
        self.assertTrue(result.success, result.error)
        self.assertEqual(fetch.call_count, 2)
        post.assert_called_once_with("hi", reply_to="211")
        self.assertEqual(
            self.broker.get_request(claimed["request_id"])["status"], "dispatched"
        )
        ledger = xbot_outbound.OutboundLedger(profile_home=self.td)
        actions = ledger.list_actions(request_id=claimed["request_id"])
        self.assertEqual(len(actions), 1)
        self.assertEqual(actions[0]["state"], "posted")
        self.assertIsNotNone(actions[0]["write_started_at"])
        store = self._store()
        claim = store.get_reply_claim("211")
        self.assertEqual(claim["status"], "replied")
        self.assertEqual(int(claim["send_started"]), 1)
        day = str(claim["day"] or self.xbot_store._utc_day(self.clock))
        self.assertEqual(store.usage_count("reply", "", day), 1)
        self.assertEqual(store.usage_count("reply", "42", day), 1)

    def test_send_presend_repeated_transient_timeouts_defer_then_post_once(self):
        import xbot_outbound

        claimed, tweet = self._prepare_dispatched_claim("212")
        rid = claimed["request_id"]

        def fail_send():
            with patch.object(
                adapter, "PRESEND_TRANSIENT_BACKOFF_SECONDS", 0.0
            ), patch.object(
                adapter.xbot_worker, "load_config", return_value=self.cfg
            ), patch.object(
                adapter.xbot_worker,
                "_fetch_tweet",
                side_effect=OSError(110, "Connection timed out"),
            ), patch.object(
                adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
            ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
                result = asyncio.run(
                    self.instance.send("212", "hi", reply_to="212")
                )
            post.assert_not_called()
            return result

        def retry_turn():
            self.assertIsNotNone(
                self.broker.claim_dispatch(rid, self.runtime.owner, now=self.clock)
            )
            claimed2 = self.broker.get_request(rid)
            self.instance.handle_message = AsyncMock()
            with patch.object(
                adapter.xbot_worker, "load_config", return_value=self.cfg
            ), patch.object(
                adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
            ), patch.object(
                adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
            ):
                result = asyncio.run(
                    self.instance.dispatch_approved_reply(claimed2)
                )
            self.assertIsNone(result)

        first = fail_send()
        self.assertTrue(first.success, first.error)
        self.assertEqual(first.message_id, "approval-deferred")
        self.assertEqual(self.broker.get_request(rid)["status"], "approved")
        self.assertIsNone(self._store().get_reply_claim("212"))
        day = self.xbot_store._utc_day(self.clock)
        self.assertEqual(self._store().usage_count("reply", "", day), 0)
        ledger = xbot_outbound.OutboundLedger(profile_home=self.td)
        actions = ledger.list_actions(request_id=rid)
        self.assertEqual(len(actions), 1)
        action_id = actions[0]["action_id"]
        self.assertEqual(actions[0]["state"], "approved")
        self.assertIsNone(actions[0]["write_started_at"])
        self.assertIn(
            "pre_send_deferred",
            self._audit_actions(rid),
        )
        # Backoff blocks an immediate re-claim until the retry delay elapses.
        self.assertIsNone(
            self.broker.claim_dispatch(rid, self.runtime.owner, now=self.clock)
        )
        # A Hermes base send retry/plain-text fallback cannot race the approval
        # runtime: it is suppressed with no extra fetch or write.
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(adapter.xbot_xapi, "post_tweet") as raced_post:
            raced = asyncio.run(self.instance.send("212", "hi", reply_to="212"))
        self.assertTrue(raced.success, raced.error)
        self.assertEqual(raced.message_id, "approval-deferred")
        raced_post.assert_not_called()
        self.assertEqual(self.broker.get_request(rid)["status"], "approved")
        self.assertEqual(len(ledger.list_actions(request_id=rid)), 1)
        self.assertIsNone(self._store().get_reply_claim("212"))
        self.clock += 10
        retry_turn()
        second = fail_send()
        self.assertTrue(second.success, second.error)
        self.assertEqual(second.message_id, "approval-deferred")
        self.assertEqual(self.broker.get_request(rid)["status"], "approved")
        actions2 = ledger.list_actions(request_id=rid)
        self.assertEqual(len(actions2), 1)
        self.assertEqual(actions2[0]["action_id"], action_id)
        self.assertEqual(actions2[0]["state"], "approved")
        self.assertIsNone(actions2[0]["write_started_at"])
        self.assertIsNone(self._store().get_reply_claim("212"))
        self.assertEqual(self._store().usage_count("reply", "", day), 0)
        self.assertEqual(self._audit_actions(rid).count("pre_send_deferred"), 2)
        self.assertIsNone(
            self.broker.claim_dispatch(rid, self.runtime.owner, now=self.clock)
        )
        self.clock += 20
        retry_turn()
        with patch.object(
            adapter, "PRESEND_TRANSIENT_BACKOFF_SECONDS", 0.0
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(
            adapter.xbot_xapi,
            "post_tweet",
            return_value={"data": {"id": "reply-212"}},
        ) as post:
            result = asyncio.run(self.instance.send("212", "hi", reply_to="212"))
        self.assertTrue(result.success, result.error)
        post.assert_called_once_with("hi", reply_to="212")
        self.assertEqual(self.broker.get_request(rid)["status"], "dispatched")
        final_actions = ledger.list_actions(request_id=rid)
        self.assertEqual(len(final_actions), 1)
        self.assertEqual(final_actions[0]["action_id"], action_id)
        self.assertEqual(final_actions[0]["state"], "posted")
        claim = self._store().get_reply_claim("212")
        self.assertEqual(claim["status"], "replied")
        self.assertEqual(self._store().usage_count("reply", "", day), 1)
        self.assertEqual(self._store().usage_count("reply", "42", day), 1)

    def test_send_presend_transient_exhaustion_terminal_dispatch_failed_no_post(self):
        import xbot_outbound

        claimed, tweet = self._prepare_dispatched_claim("213")
        rid = claimed["request_id"]
        for cycle in range(3):
            if cycle:
                self.clock += 5 * (2 ** (cycle - 1))
                retry_claim = self.broker.claim_dispatch(
                    rid, self.runtime.owner, now=self.clock
                )
                self.assertIsNotNone(retry_claim)
                self.instance.handle_message = AsyncMock()
                with patch.object(
                    adapter.xbot_worker, "load_config", return_value=self.cfg
                ), patch.object(
                    adapter.xbot_worker,
                    "_fetch_tweet",
                    return_value=(tweet, "stranger", {}),
                ), patch.object(
                    adapter.xbot_worker,
                    "owner_thread_check",
                    return_value=(True, ""),
                ):
                    result = asyncio.run(
                        self.instance.dispatch_approved_reply(retry_claim)
                    )
                self.assertIsNone(result)
            with patch.object(
                adapter, "PRESEND_TRANSIENT_BACKOFF_SECONDS", 0.0
            ), patch.object(
                adapter.xbot_worker, "load_config", return_value=self.cfg
            ), patch.object(
                adapter.xbot_worker,
                "_fetch_tweet",
                side_effect=OSError(110, "Connection timed out"),
            ), patch.object(
                adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
            ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
                failed = asyncio.run(
                    self.instance.send("213", "hi", reply_to="213")
                )
            self.assertTrue(failed.success, failed.error)
            self.assertEqual(failed.message_id, "approval-deferred")
            post.assert_not_called()
        request = self.broker.get_request(rid)
        self.assertEqual(request["status"], "dispatch_failed")
        ledger = xbot_outbound.OutboundLedger(profile_home=self.td)
        actions = ledger.list_actions(request_id=rid)
        self.assertEqual(len(actions), 1)
        self.assertEqual(actions[0]["state"], "failed")
        self.assertEqual(actions[0]["error_class"], "dispatch_failed")
        self.assertEqual(actions[0]["resolution_source"], "pre_send_exhausted")
        self.assertIsNone(actions[0]["write_started_at"])
        claim = self._store().get_reply_claim("213")
        self.assertEqual(claim["status"], "failed")
        self.assertEqual(int(claim["counted"]), 0)
        self.assertEqual(int(claim["send_started"]), 0)
        self.assertIsNotNone(claim.get("failed_at"))
        day = str(claim["day"] or self.xbot_store._utc_day(self.clock))
        self.assertEqual(self._store().usage_count("reply", "", day), 0)
        self.assertEqual(self._store().usage_count("reply", "42", day), 0)
        audit_actions = self._audit_actions(rid)
        self.assertEqual(audit_actions.count("pre_send_deferred"), 3)
        self.assertEqual(audit_actions.count("dispatch_failed"), 1)
        audit_text = "\n".join(
            self._audit_details(rid, "pre_send_deferred")
            + self._audit_details(rid, "dispatch_failed")
        )
        self.assertIn("attempts=3", audit_text)
        self.assertIn("max=3", audit_text)
        self.assertIsNone(
            self.broker.claim_dispatch(rid, self.runtime.owner, now=self.clock + 120)
        )
        self.assertIsNone(
            ledger.claim_dispatch(actions[0]["action_id"], "other", now=self.clock + 120)
        )
        # Terminal exhaustion clears suppression: a direct send is not swallowed
        # as approval-deferred (and the tombstoned claim still blocks replay).
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            return_value=(tweet, "stranger", {}),
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(adapter.xbot_xapi, "post_tweet") as direct_post:
            direct = asyncio.run(self.instance.send("213", "hi", reply_to="213"))
        self.assertNotEqual(direct.message_id, "approval-deferred")
        direct_post.assert_not_called()

    def test_send_presend_deferred_gate_failure_clears_suppression(self):
        import xbot_outbound

        claimed, tweet = self._prepare_dispatched_claim("225")
        rid = claimed["request_id"]
        with patch.object(
            adapter, "PRESEND_TRANSIENT_BACKOFF_SECONDS", 0.0
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            side_effect=OSError(110, "Connection timed out"),
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            first = asyncio.run(self.instance.send("225", "hi", reply_to="225"))
        self.assertEqual(first.message_id, "approval-deferred")
        post.assert_not_called()
        self.assertEqual(
            self.broker.active_deferred_reply_id("225"), rid
        )
        self.clock += 5
        retry_claim = self.broker.claim_dispatch(
            rid, self.runtime.owner, now=self.clock
        )
        self.assertIsNotNone(retry_claim)
        error = adapter.xbot_xapi.XApiError("HTTP 404 not found", status=404)
        with patch.object(
            adapter, "PRESEND_TRANSIENT_BACKOFF_SECONDS", 0.0
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker, "_fetch_tweet", side_effect=error
        ) as fetch, patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            rejected = asyncio.run(
                self.instance.send("225", "hi", reply_to="225")
            )
        self.assertFalse(rejected.success)
        self.assertIn("target lookup failed", rejected.error)
        fetch.assert_called_once()
        post.assert_not_called()
        self.assertEqual(self.broker.get_request(rid)["status"], "gate_rejected")
        ledger = xbot_outbound.OutboundLedger(profile_home=self.td)
        action = ledger.list_actions(request_id=rid)[0]
        self.assertEqual(action["state"], "gate_rejected")
        self.assertIsNone(self.broker.active_deferred_reply_id("225"))
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            return_value=(tweet, "stranger", {}),
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            direct = asyncio.run(self.instance.send("225", "hi", reply_to="225"))
        self.assertNotEqual(direct.message_id, "approval-deferred")
        post.assert_not_called()

    def test_send_presend_changed_final_text_retry_posts_once(self):
        import xbot_outbound

        claimed, tweet = self._prepare_dispatched_claim("226")
        rid = claimed["request_id"]
        with patch.object(
            adapter, "PRESEND_TRANSIENT_BACKOFF_SECONDS", 0.0
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            side_effect=OSError(110, "Connection timed out"),
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            first = asyncio.run(self.instance.send("226", "first", reply_to="226"))
        self.assertEqual(first.message_id, "approval-deferred")
        post.assert_not_called()
        ledger = xbot_outbound.OutboundLedger(profile_home=self.td)
        action = ledger.list_actions(request_id=rid)[0]
        self.assertEqual(action["args"]["text"], "first")
        self.assertEqual(action["resolution_source"], "pre_send_deferred")
        self.clock += 5
        retry_claim = self.broker.claim_dispatch(
            rid, self.runtime.owner, now=self.clock
        )
        self.assertIsNotNone(retry_claim)
        with patch.object(
            adapter, "PRESEND_TRANSIENT_BACKOFF_SECONDS", 0.0
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            return_value=(tweet, "stranger", {}),
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(
            adapter.xbot_xapi,
            "post_tweet",
            return_value={"data": {"id": "reply-226"}},
        ) as post:
            second = asyncio.run(
                self.instance.send("226", "second", reply_to="226")
            )
        self.assertTrue(second.success, second.error)
        post.assert_called_once_with("second", reply_to="226")
        final_action = ledger.list_actions(request_id=rid)[0]
        self.assertEqual(final_action["state"], "posted")
        self.assertEqual(final_action["args"]["text"], "second")
        events = ledger.events(final_action["action_id"])
        self.assertIn("rebound", [event["event"] for event in events])
        self.assertEqual(self.broker.get_request(rid)["status"], "dispatched")
        claim = self._store().get_reply_claim("226")
        self.assertEqual(claim["status"], "replied")
        self.assertEqual(int(claim["counted"]), 1)

    def test_send_presend_retry_sleep_does_not_block_event_loop(self):
        claimed, tweet = self._prepare_dispatched_claim("227")
        self.instance.handle_message = AsyncMock()
        ticks = 0
        done = False

        async def run():
            nonlocal ticks, done

            async def ticker():
                nonlocal ticks
                while not done:
                    ticks += 1
                    await asyncio.sleep(0.01)

            task = asyncio.create_task(ticker())
            try:
                with patch.object(
                    adapter, "PRESEND_TRANSIENT_BACKOFF_SECONDS", 0.2
                ), patch.object(
                    adapter.xbot_worker, "load_config", return_value=self.cfg
                ), patch.object(
                    adapter.xbot_worker,
                    "_fetch_tweet",
                    side_effect=[
                        OSError(110, "Connection timed out"),
                        (tweet, "stranger", {}),
                    ],
                ) as fetch, patch.object(
                    adapter.xbot_worker,
                    "owner_thread_check",
                    return_value=(True, ""),
                ):
                    await self.instance.send("227", "hi", reply_to="227")
                return fetch.call_count
            finally:
                done = True
                await task

        calls = asyncio.run(run())
        self.assertEqual(calls, 2)
        self.assertGreaterEqual(ticks, 5)

    def test_defer_dispatch_ttl_expired_terminal_dispatch_failed(self):
        claimed = self.make_approved("214")
        rid = claimed["request_id"]
        self.clock += 301
        outcome = self.broker.defer_dispatch(
            rid,
            self.runtime.owner,
            claimed.get("dispatch_fencing_token"),
            claimed.get("version"),
            error="Connection timed out",
            now=self.clock,
        )
        self.assertEqual(outcome, "exhausted")
        self.assertEqual(self.broker.get_request(rid)["status"], "dispatch_failed")
        self.assertIn("dispatch_failed", self._audit_actions(rid))
        details = self._audit_details(rid, "dispatch_failed")
        self.assertTrue(details)
        self.assertIn("ttl_expired=true", details[0])

    def test_send_presend_deterministic_404_terminal_no_retry_and_redacted(self):
        import xbot_outbound

        claimed, _tweet = self._prepare_dispatched_claim("215")
        rid = claimed["request_id"]
        secret = "supersecret-oauth-token-1234567890"
        error = adapter.xbot_xapi.XApiError(
            f"HTTP 404 on GET /tweets/215 Bearer {secret}", status=404
        )
        with patch.object(
            adapter, "PRESEND_TRANSIENT_BACKOFF_SECONDS", 0.0
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker, "_fetch_tweet", side_effect=error
        ) as fetch, patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            result = asyncio.run(self.instance.send("215", "hi", reply_to="215"))
        self.assertFalse(result.success)
        self.assertIn("target lookup failed", result.error)
        self.assertNotIn(secret, result.error)
        self.assertEqual(fetch.call_count, 1)
        post.assert_not_called()
        self.assertEqual(self.broker.get_request(rid)["status"], "gate_rejected")
        ledger = xbot_outbound.OutboundLedger(profile_home=self.td)
        actions = ledger.list_actions(request_id=rid)
        self.assertEqual(actions[0]["state"], "gate_rejected")
        self.assertIsNone(actions[0]["write_started_at"])
        claim = self._store().get_reply_claim("215")
        self.assertEqual(claim["status"], "failed")
        self.assertEqual(int(claim["counted"]), 0)
        self.assertEqual(int(claim["send_started"]), 0)
        day = str(claim["day"] or self.xbot_store._utc_day(self.clock))
        self.assertEqual(self._store().usage_count("reply", "", day), 0)
        audit_text = "\n".join(self._audit_details(rid, "gate_rejected"))
        events_text = json.dumps(
            ledger.events(actions[0]["action_id"]), sort_keys=True
        )
        self.assertNotIn(secret, audit_text)
        self.assertNotIn(secret, events_text)
        self.assertNotIn(secret, result.error)

    def test_send_presend_author_mismatch_stays_terminal_gate_rejected(self):
        import xbot_outbound

        claimed, tweet = self._prepare_dispatched_claim("216")
        rid = claimed["request_id"]
        mismatched = dict(tweet, author_id="43")
        with patch.object(
            adapter, "PRESEND_TRANSIENT_BACKOFF_SECONDS", 0.0
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            return_value=(mismatched, "other", {}),
        ) as fetch, patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            result = asyncio.run(self.instance.send("216", "hi", reply_to="216"))
        self.assertFalse(result.success)
        self.assertIn("author identity mismatch", result.error)
        self.assertEqual(fetch.call_count, 1)
        post.assert_not_called()
        self.assertEqual(self.broker.get_request(rid)["status"], "gate_rejected")
        ledger = xbot_outbound.OutboundLedger(profile_home=self.td)
        actions = ledger.list_actions(request_id=rid)
        self.assertEqual(actions[0]["state"], "gate_rejected")
        claim = self._store().get_reply_claim("216")
        self.assertEqual(claim["status"], "failed")
        self.assertEqual(int(claim["counted"]), 0)

    def test_send_presend_owner_check_transient_retries_then_succeeds(self):
        claimed, tweet = self._prepare_dispatched_claim("217")
        owner_calls = []

        def owner_check(*args, **kwargs):
            owner_calls.append(1)
            if len(owner_calls) == 1:
                return adapter.xbot_worker.OwnerThreadResult(
                    False,
                    "thread root 217 lookup failed: network error on GET /tweets/217: timed out",
                    transient=True,
                )
            return True, ""

        with patch.object(
            adapter, "PRESEND_TRANSIENT_BACKOFF_SECONDS", 0.0
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", side_effect=owner_check
        ), patch.object(
            adapter.xbot_xapi,
            "post_tweet",
            return_value={"data": {"id": "reply-217"}},
        ) as post:
            result = asyncio.run(self.instance.send("217", "hi", reply_to="217"))
        self.assertTrue(result.success, result.error)
        self.assertEqual(len(owner_calls), 2)
        post.assert_called_once_with("hi", reply_to="217")
        self.assertEqual(
            self.broker.get_request(claimed["request_id"])["status"], "dispatched"
        )

    def test_send_owner_check_handle_timeout_prose_is_deterministic_rejection(self):
        claimed, tweet = self._prepare_dispatched_claim("228")
        rid = claimed["request_id"]
        with patch.object(
            adapter, "PRESEND_TRANSIENT_BACKOFF_SECONDS", 0.0
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            return_value=(tweet, "stranger", {}),
        ), patch.object(
            adapter.xbot_worker,
            "owner_thread_check",
            return_value=(
                False,
                "conversation root 777 is authored by @timeout, not the operator, "
                "and the mention does not quote the bot",
            ),
        ) as owner, patch.object(adapter.xbot_xapi, "post_tweet") as post:
            result = asyncio.run(self.instance.send("228", "hi", reply_to="228"))
        self.assertFalse(result.success)
        self.assertIn("@timeout", result.error)
        owner.assert_called_once()
        post.assert_not_called()
        self.assertEqual(self.broker.get_request(rid)["status"], "gate_rejected")

    def test_dispatch_approved_reply_note_tweet_only_mention_rejects_before_claim_or_post(self):
        claimed = self.make_approved("230", author_username="stranger")
        tweet = {
            "id": "230",
            "author_id": "42",
            "conversation_id": "230",
            "text": "truncated base...",
            "entities": {"mentions": []},
            "note_tweet": {
                "text": "long body ... @testbot tail",
                "entities": {
                    "mentions": [{"id": "999", "username": "testbot"}]
                },
            },
        }
        self.instance.handle_message = AsyncMock()
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertIsNotNone(result)
        self.assertEqual(result[0], "gate_rejected")
        self.assertIn("reply_not_summoned", result[1])
        self.instance.handle_message.assert_not_awaited()
        post.assert_not_called()
        self.assertIsNone(self._store().get_reply_claim("230"))
        day = self.xbot_store.utc_day(self.clock)
        self.assertEqual(self._store().usage_count("reply", "", day), 0)

    def test_outbound_send_prewrite_summon_rejection_blocks_zero_writes(self):
        import xbot_outbound

        claimed = self.make_approved("231")
        tweet = {
            "id": "231",
            "author_id": "42",
            "conversation_id": "231",
            "text": "@testbot hi",
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        self.instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=self.cfg), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ):
            self.assertIsNone(asyncio.run(self.instance.dispatch_approved_reply(claimed)))
        changed = dict(
            tweet,
            text="truncated base...",
            entities={"mentions": []},
            note_tweet={
                "text": "long body ... @testbot tail",
                "entities": {
                    "mentions": [{"id": "999", "username": "testbot"}]
                },
            },
        )
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(changed, "stranger", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            result = asyncio.run(self.instance.send("231", "hi", reply_to="231"))
        self.assertFalse(result.success)
        self.assertIn("summon preflight rejected", result.error)
        self.assertIn("reply_not_summoned", result.error)
        post.assert_not_called()
        self.assertEqual(
            self.broker.get_request(claimed["request_id"])["status"], "gate_rejected"
        )
        ledger = xbot_outbound.OutboundLedger(profile_home=self.td)
        actions = ledger.list_actions(request_id=claimed["request_id"])
        self.assertEqual(actions[0]["state"], "gate_rejected")
        self.assertIsNone(actions[0].get("write_started_at"))
        store = self._store()
        with store.read() as conn:
            rows = conn.execute(
                "SELECT detail FROM store_audit"
                " WHERE action='summon_preflight_rejected'"
            ).fetchall()
        self.assertTrue(rows)
        self.assertTrue(any("path=approval_gate" in r["detail"] for r in rows))

    def test_dispatch_approved_reply_transient_target_lookup_retries_then_dispatches(self):
        self.instance._approval_broker.now_fn = lambda: self.clock
        claimed = self.make_approved("219", author_username="stranger")
        tweet = {
            "id": "219",
            "author_id": "42",
            "conversation_id": "219",
            "text": "hi",
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        self.instance.handle_message = AsyncMock()
        with patch.object(
            adapter, "PRESEND_TRANSIENT_BACKOFF_SECONDS", 0.0
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            side_effect=[
                OSError(110, "Connection timed out"),
                (tweet, "stranger", {}),
            ],
        ) as fetch, patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ):
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertIsNone(result)
        self.assertEqual(fetch.call_count, 2)
        self.instance.handle_message.assert_awaited_once()
        self.assertEqual(
            self.broker.get_request(claimed["request_id"])["status"], "dispatching"
        )
        store = self._store()
        claim = store.get_reply_claim("219")
        self.assertIsNotNone(claim)
        self.assertEqual(int(claim["counted"]), 1)

    def test_dispatch_approved_reply_repeated_transient_returns_dispatch_deferred(self):
        self.instance._approval_broker.now_fn = lambda: self.clock
        claimed = self.make_approved("220", author_username="stranger")
        self.instance.handle_message = AsyncMock()
        with patch.object(
            adapter, "PRESEND_TRANSIENT_BACKOFF_SECONDS", 0.0
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            side_effect=OSError(110, "Connection timed out"),
        ) as fetch:
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(result[0], "dispatch_deferred")
        self.assertIn("attempts=2", result[1])
        self.assertEqual(fetch.call_count, 2)
        self.instance.handle_message.assert_not_awaited()
        self.assertIsNone(self._store().get_reply_claim("220"))
        self.assertEqual(
            self.broker.get_request(claimed["request_id"])["status"], "dispatching"
        )
        outcome = self.broker.defer_dispatch(
            claimed["request_id"],
            self.runtime.owner,
            claimed.get("dispatch_fencing_token"),
            claimed.get("version"),
            error=result[1],
            now=self.clock,
        )
        self.assertEqual(outcome, "deferred")
        self.assertEqual(
            self.broker.get_request(claimed["request_id"])["status"], "approved"
        )

    def test_dispatch_approved_reply_owner_check_transient_returns_dispatch_deferred(self):
        self.instance._approval_broker.now_fn = lambda: self.clock
        claimed = self.make_approved(
            "222", conversation_id="777", author_username="stranger"
        )
        tweet = {
            "id": "222",
            "author_id": "42",
            "conversation_id": "777",
            "text": "hi",
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        self.instance.handle_message = AsyncMock()
        with patch.object(
            adapter, "PRESEND_TRANSIENT_BACKOFF_SECONDS", 0.0
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(
            adapter.xbot_worker,
            "owner_thread_check",
            return_value=adapter.xbot_worker.OwnerThreadResult(
                False,
                "thread root 777 lookup failed: network error on GET /tweets/777: timed out",
                transient=True,
            ),
        ) as owner:
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(result[0], "dispatch_deferred")
        self.assertIn("attempts=2", result[1])
        self.assertEqual(owner.call_count, 2)
        self.instance.handle_message.assert_not_awaited()
        self.assertIsNone(self._store().get_reply_claim("222"))
        self.assertEqual(
            self.broker.get_request(claimed["request_id"])["status"], "dispatching"
        )

    def test_dispatch_approved_reply_deterministic_404_stays_terminal_gate_rejected(self):
        self.instance._approval_broker.now_fn = lambda: self.clock
        claimed = self.make_approved("221", author_username="stranger")
        self.instance.handle_message = AsyncMock()
        with patch.object(
            adapter, "PRESEND_TRANSIENT_BACKOFF_SECONDS", 0.0
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker,
            "_fetch_tweet",
            side_effect=adapter.xbot_xapi.XApiError("HTTP 404 on GET", status=404),
        ) as fetch:
            result = asyncio.run(self.instance.dispatch_approved_reply(claimed))
        self.assertEqual(result[0], "gate_rejected")
        self.assertIn("tweet lookup failed", result[1])
        self.assertEqual(fetch.call_count, 1)
        self.instance.handle_message.assert_not_awaited()

    def test_send_post_write_timeout_remains_unknown_no_replay(self):
        claimed, tweet = self._prepare_dispatched_claim("218")
        rid = claimed["request_id"]
        post_timeout = adapter.xbot_xapi.XApiError(
            "network error on POST /tweets: timed out",
            phase="after_send",
            after_send=True,
            action="post",
            mutating=True,
        )
        with patch.dict(os.environ, {"XBOT_REPLY_OUTCOME_NOTICE": "on"}), patch.object(
            adapter, "PRESEND_TRANSIENT_BACKOFF_SECONDS", 0.0
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(
            adapter.xbot_xapi, "post_tweet", side_effect=post_timeout
        ) as post:
            result = asyncio.run(self.instance.send("218", "hi", reply_to="218"))
        self.assertFalse(result.success)
        post.assert_called_once_with("hi", reply_to="218")
        self.assertEqual(self.broker.get_request(rid)["status"], "unknown")
        import xbot_outbound

        actions = xbot_outbound.OutboundLedger(profile_home=self.td).list_actions(
            request_id=rid
        )
        self.assertEqual(len(actions), 1)
        self.assertEqual(actions[0]["state"], "unknown")
        self.assertEqual(self._store().status()["counts"]["reply_outcome_notices"], 0)
        self.assertIsNotNone(actions[0]["write_started_at"])
        self.assertNotIn("pre_send_deferred", self._audit_actions(rid))
        self.assertIsNone(
            self.broker.claim_dispatch(rid, self.runtime.owner, now=self.clock + 600)
        )
        claim = self._store().get_reply_claim("218")
        self.assertEqual(int(claim["send_started"]), 1)
        self.assertEqual(int(claim["counted"]), 1)
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=(tweet, "stranger", {})
        ), patch.object(
            adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(adapter.xbot_xapi, "post_tweet") as replay:
            again = asyncio.run(self.instance.send("218", "hi", reply_to="218"))
        self.assertFalse(again.success)
        replay.assert_not_called()
        self.assertEqual(self.broker.get_request(rid)["status"], "unknown")

    def test_send_refuses_active_direct_reply_without_posting_or_clobbering(self):
        direct_req = {
            "request_id": "req-direct-1",
            "kind": "reply",
            "meta": {"direct_reply": True},
            "summary": {"direct_reply": True},
        }
        with patch.object(
            self.instance._approval_broker,
            "find_dispatching_reply",
            return_value=direct_req,
        ), patch.object(
            self.instance._approval_broker,
            "complete_dispatch_by_tweet",
        ) as complete, patch.object(
            adapter.xbot_xapi, "post_tweet"
        ) as post:
            res = asyncio.run(self.instance.send("219", "hi", reply_to="219"))
            asyncio.run(self.instance._finish_approval_dispatch("219", "post_failed", "err"))
        self.assertFalse(res.success)
        self.assertIn("unexpected direct reply", res.error)
        post.assert_not_called()
        complete.assert_not_called()


if __name__ == "__main__":
    unittest.main()
