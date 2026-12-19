"""Offline tests for the durable approval broker, CLI, identity gates and trigger capture."""
import contextlib
import io
import os
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_approval  # noqa: E402
import xbot_events  # noqa: E402
import xbot_settings  # noqa: E402
import xbot_state  # noqa: E402
import xbot_store  # noqa: E402
import xbot_webhook  # noqa: E402
import xbot_worker  # noqa: E402


def _mention_page(data):
    if isinstance(data, dict) and "meta" not in data:
        data = {**data, "meta": {"result_count": len(data.get("data") or [])}}
    return data


def _summon_tweet(tweet_id="111", author_id="42", text="hello @testbot"):
    return {
        "id": str(tweet_id),
        "author_id": str(author_id),
        "conversation_id": str(tweet_id),
        "text": text,
        "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
    }


def _base_env(td):
    return {
        "XBOT_STATE_DIR": td,
        "HERMES_HOME": td,
        "XBOT_APPROVAL_MODE": "on",
        "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
        "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
        "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "123",
        "XBOT_APPROVAL_TELEGRAM_USER_ID": "456",
        "XBOT_APPROVAL_CLI_UID": str(os.getuid()),
        "XBOT_APPROVAL_TTL_SECONDS": "3600",
        "XBOT_APPROVAL_DISPATCH_TTL_SECONDS": "300",
        "XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "3",
        "XBOT_APPROVAL_DELIVERY_RETRY_SECONDS": "30",
        "XBOT_APPROVAL_MAX_PENDING": "20",
        "XBOT_APPROVAL_AUDIT_MAX": "50",
        "XBOT_BOT_USERNAME": "testbot",
        "XBOT_USER_ID": "999",
        "XBOT_DRY_RUN": "0",
        "XBOT_ALLOWLIST": "42",
    }


class ApprovalTestBase(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self.clock = int(time.time())
        self._env = patch.dict(os.environ, _base_env(self.td), clear=False)
        self._env.start()
        self.broker = xbot_approval.ApprovalBroker(now=lambda: self.clock)

    def _store(self):
        return xbot_store.open_store(profile_home=self.td, now=lambda: self.clock)

    def _set_usage(self, scope, subject, count):
        store = self._store()
        day = xbot_store.utc_day(self.clock)
        with store.transaction() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO usage_counters"
                "(profile_id, scope, day, subject, count) VALUES(?,?,?,?,?)",
                (store.profile_id, scope, day, subject or "", int(count)),
            )

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def make_pending(self, tweet_id="111", event_uuid="evt-1", author="stranger", text="hello @bot"):
        created = xbot_approval.submit_reply_request(
            tweet=_summon_tweet(tweet_id),
            tweet_id=tweet_id,
            event_uuid=event_uuid,
            author_id="42",
            author_username=author,
            text=text,
            conversation_id=tweet_id,
            trigger="poll",
            cfg={"allowlist": ["42"]},
            broker=self.broker,
            now=self.clock,
        )
        self.assertTrue(created.get("created"), created)
        rid = created["request"]["request_id"]
        claimed = self.broker.claim_delivery(rid, "test", now=self.clock)
        self.assertIsNotNone(claimed)
        attached = self.broker.attach_deliveries(
            rid,
            [
                {
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$evt",
                    "status": "sent",
                }
            ],
            now=self.clock,
        )
        self.assertEqual(attached["status"], "pending")
        return rid

    def matrix_actor(self):
        return {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"}

    def cli_actor(self):
        return {"platform": "cli", "user_id": str(os.getuid()), "chat_id": "cli"}

    def expected_delivery(self, message_id="$evt"):
        return {
            "platform": "matrix",
            "chat_id": "!room:s",
            "message_id": message_id,
        }


class ApprovalSubmitSummonBoundaryTest(ApprovalTestBase):
    def test_submit_reply_request_without_tweet_fails_closed_no_approval(self):
        cfg = {"allowlist": ["42"], "dry_run": False, "max_day": 20, "max_user_day": 1}
        result = xbot_approval.submit_reply_request(
            tweet_id="777",
            event_uuid="evt-777",
            author_id="42",
            author_username="stranger",
            text="hello there",
            conversation_id="777",
            trigger="poll",
            cfg=cfg,
            broker=self.broker,
            profile_home=self.td,
            now=self.clock,
            tweet=None,
        )
        self.assertFalse(result.get("created"), result)
        self.assertTrue(result.get("gate_rejected"), result)
        self.assertEqual(result.get("reason"), "summon_check_failed")
        self.assertEqual(result.get("summon_detail"), "malformed_payload")
        self.assertIn("guidance", result)
        self.assertEqual(self.broker.list_requests(), [])
        store = self._store()
        with store.read() as conn:
            rows = conn.execute(
                "SELECT detail FROM store_audit"
                " WHERE action='summon_preflight_rejected'"
            ).fetchall()
        self.assertEqual(len(rows), 1)
        detail = rows[0]["detail"]
        self.assertLessEqual(len(detail), 300)
        self.assertIn("path=approval_submit", detail)
        self.assertIn("summon_check_failed", detail)
        self.assertIn("malformed_payload", detail)
        self.assertIn("guidance=", detail)
        day = xbot_store.utc_day(store.now())
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "42", day), 0)

    def test_submit_reply_request_with_malformed_tweet_fails_closed(self):
        cfg = {"allowlist": ["42"], "dry_run": False, "max_day": 20, "max_user_day": 1}
        for tweet in (None, {}, {"text": "no id"}, "not-a-dict"):
            with self.subTest(tweet=tweet):
                result = xbot_approval.submit_reply_request(
                    tweet_id="778",
                    event_uuid="evt-778",
                    author_id="42",
                    author_username="stranger",
                    text="hello there",
                    conversation_id="778",
                    trigger="poll",
                    cfg=cfg,
                    broker=self.broker,
                    profile_home=self.td,
                    now=self.clock,
                    tweet=tweet,
                )
                self.assertFalse(result.get("created"), result)
                self.assertTrue(result.get("gate_rejected"), result)
                self.assertEqual(result.get("reason"), "summon_check_failed")
        self.assertEqual(self.broker.list_requests(), [])


class BrokerFlowTest(ApprovalTestBase):
    def test_deliver_decide_claim_dispatch_flow(self):
        rid = self.make_pending()
        result = self.broker.decide(
            rid,
            "approve",
            self.matrix_actor(),
            expected_delivery={
                "platform": "matrix",
                "chat_id": "!room:s",
                "message_id": "$evt",
            },
            now=self.clock,
        )
        self.assertTrue(result["ok"])
        self.assertEqual(result["status"], "approved")
        claimed = self.broker.claim_dispatch(rid, "gw-owner", now=self.clock)
        self.assertEqual(claimed["status"], "dispatching")
        self.assertTrue(
            self.broker.has_dispatching_reply(
                "111", "stranger", "111", "gw-owner", author_id="42"
            )
        )
        self.assertFalse(
            self.broker.has_dispatching_reply(
                "111", "other", "111", "gw-owner", author_id="43"
            )
        )
        self.assertFalse(
            self.broker.has_dispatching_reply(
                "111", "stranger", "999", "gw-owner", author_id="42"
            )
        )
        self.assertFalse(
            self.broker.has_dispatching_reply(
                "111", "stranger", "111", "other-owner", author_id="42"
            )
        )
        # Handle-only or renamed usernames cannot authorize dispatch without ID.
        self.assertFalse(
            self.broker.has_dispatching_reply("111", "stranger", "111", "gw-owner")
        )
        self.assertFalse(
            self.broker.has_dispatching_reply(
                "111", "renamed", "111", "gw-owner", author_id="43"
            )
        )
        self.assertTrue(
            self.broker.has_dispatching_reply(
                "111", "renamed_new_handle", "111", "gw-owner", author_id="42"
            )
        )
        self.assertEqual(
            self.broker.complete_dispatch_by_tweet(
                "111", "dispatched", now=self.clock
            ),
            [],
        )
        self.assertEqual(self.broker.get_request(rid)["status"], "dispatching")
        done = self.broker.complete_dispatch_by_tweet(
            "111",
            "dispatched",
            now=self.clock,
            owner=claimed.get("dispatch_owner"),
            fencing_token=claimed.get("dispatch_fencing_token"),
            version=claimed.get("version"),
        )
        self.assertEqual(done, [rid])
        self.assertEqual(self.broker.get_request(rid)["status"], "dispatched")

    def test_duplicate_tweet_and_event_dedupe(self):
        first = xbot_approval.submit_reply_request(
            tweet=_summon_tweet("111"),
            tweet_id="111",
            event_uuid="evt-1",
            author_username="stranger",
            cfg={"allowlist": ["42"]},
            broker=self.broker,
            now=self.clock,
        )
        self.assertTrue(first["created"])
        dup_tweet = xbot_approval.submit_reply_request(
            tweet=_summon_tweet("111"),
            tweet_id="111",
            event_uuid="evt-2",
            author_username="stranger",
            cfg={"allowlist": ["42"]},
            broker=self.broker,
            now=self.clock,
        )
        self.assertEqual(dup_tweet["reason"], "duplicate")
        dup_event = xbot_approval.submit_reply_request(
            tweet=_summon_tweet("222"),
            tweet_id="222",
            event_uuid="evt-1",
            author_username="stranger",
            cfg={"allowlist": ["42"]},
            broker=self.broker,
            now=self.clock,
        )
        self.assertEqual(dup_event["reason"], "duplicate")
        self.assertEqual(len(self.broker.list_requests()), 1)

    def test_single_use_expiry_and_stale_approval(self):
        rid = self.make_pending()
        self.clock += 3601
        res = self.broker.decide(
            rid,
            "approve",
            self.matrix_actor(),
            expected_delivery=self.expected_delivery(),
            now=self.clock,
        )
        self.assertFalse(res["ok"])
        self.assertEqual(res["outcome"], "expired")
        self.assertEqual(self.broker.get_request(rid)["status"], "expired")
        res2 = self.broker.decide(rid, "deny", self.matrix_actor(), now=self.clock)
        self.assertFalse(res2["ok"])
        self.assertIn(res2["outcome"], ("terminal", "expired"))

        rid2 = self.make_pending(tweet_id="333", event_uuid="evt-3")
        ok = self.broker.decide(
            rid2,
            "approve",
            self.matrix_actor(),
            expected_delivery=self.expected_delivery(),
            now=self.clock,
        )
        self.assertTrue(ok["ok"])
        self.clock += 301
        self.assertIsNone(self.broker.claim_dispatch(rid2, "gw-owner", now=self.clock))
        self.assertEqual(self.broker.get_request(rid2)["status"], "expired")

    def test_forged_and_ambiguous_operator_identity_rejected(self):
        rid = self.make_pending()
        bad_actors = [
            {"platform": "matrix", "user_id": "@other:s", "chat_id": "!room:s"},
            {"platform": "matrix", "user_id": "@op:s", "chat_id": "!other:s"},
            {"platform": "matrix", "user_id": "@op:s"},
            {"platform": "telegram", "user_id": "999", "chat_id": "123"},
            {"platform": "cli", "user_id": str(os.getuid() + 1), "chat_id": "cli"},
            {"platform": "matrix", "user_id": "Operator Name", "chat_id": "!room:s"},
            "not-a-map",
        ]
        for actor in bad_actors:
            with self.subTest(actor=actor):
                res = self.broker.decide(rid, "approve", actor, now=self.clock)
                self.assertFalse(res["ok"])
                self.assertEqual(res["outcome"], "forged")
        self.assertEqual(self.broker.get_request(rid)["status"], "pending")
        conn = sqlite3.connect(os.path.join(self.td, "xbot.sqlite3"))
        forged = conn.execute(
            "SELECT COUNT(*) FROM approval_audit WHERE action='forged_decision'"
        ).fetchone()[0]
        conn.close()
        self.assertGreaterEqual(forged, len(bad_actors))

    def test_expected_delivery_message_must_match(self):
        rid = self.make_pending()
        forged = self.broker.decide(
            rid,
            "approve",
            self.matrix_actor(),
            expected_delivery={
                "platform": "matrix",
                "chat_id": "!room:s",
                "message_id": "$forged",
            },
            now=self.clock,
        )
        self.assertFalse(forged["ok"])
        self.assertEqual(forged["outcome"], "forged")
        self.assertEqual(self.broker.get_request(rid)["status"], "pending")

    def test_malformed_action_and_unknown_request_fail_closed(self):
        rid = self.make_pending()
        malformed = self.broker.decide(rid, "explode", self.matrix_actor(), now=self.clock)
        self.assertFalse(malformed["ok"])
        self.assertEqual(malformed["outcome"], "malformed")
        unknown = self.broker.decide("no-such-id", "approve", self.matrix_actor(), now=self.clock)
        self.assertFalse(unknown["ok"])
        self.assertEqual(unknown["outcome"], "not_found")
        self.assertEqual(self.broker.get_request(rid)["status"], "pending")

    def test_plugin_config_settings_and_env_precedence(self):
        class FakeCtx:
            def get_config(self, key, default=None):
                values = {
                    "approval_mode": "on",
                    "approval_ttl_seconds": 120,
                    "approval_cli_uid": "4242",
                    "like_mode": "propose",
                    "like_allowed_authors": "alice,bob",
                    "like_max_daily": 3,
                }
                return values.get(key, default)

        settings = xbot_settings.capture_ctx_settings(FakeCtx())
        keys = (
            "XBOT_APPROVAL_MODE",
            "XBOT_APPROVAL_TTL_SECONDS",
            "XBOT_APPROVAL_CLI_UID",
            "XBOT_LIKE_MODE",
            "XBOT_LIKE_ALLOWED_AUTHORS",
            "XBOT_LIKE_MAX_DAILY",
        )
        saved = {key: os.environ.pop(key) for key in keys if key in os.environ}
        try:
            cfg = xbot_settings.PluginConfig(settings=settings, profile_home=self.td)
            self.assertEqual(cfg.approval_cfg()["mode"], "on")
            self.assertEqual(cfg.approval_cfg()["ttl_seconds"], 120)
            self.assertEqual(cfg.reactions_cfg()["mode"], "propose")
            self.assertEqual(cfg.reactions_cfg()["allowed_authors"], ["alice", "bob"])
            self.assertEqual(cfg.reactions_cfg()["max_daily"], 3)
            os.environ["XBOT_APPROVAL_TTL_SECONDS"] = "999"
            cfg2 = xbot_settings.PluginConfig(settings=settings, profile_home=self.td)
            self.assertEqual(cfg2.approval_cfg()["ttl_seconds"], 999)
        finally:
            for key in keys:
                os.environ.pop(key, None)
            os.environ.update(saved)
        with patch.dict(os.environ, {"XBOT_STATE_DIR": ""}, clear=False):
            self.assertEqual(xbot_state.state_dir(), os.path.join(self.td, "xbot"))

    def test_idempotent_replay_conflicts_and_concurrent_race(self):
        rid = self.make_pending()
        barrier = threading.Barrier(2)
        results = []

        def actor(action, actor_id):
            broker = xbot_approval.ApprovalBroker(now=lambda: self.clock)
            barrier.wait()
            results.append(
                broker.decide(
                    rid,
                    action,
                    {"platform": "matrix", "user_id": actor_id, "chat_id": "!room:s"},
                    expected_delivery=self.expected_delivery(),
                    now=self.clock,
                )
            )

        threads = [
            threading.Thread(target=actor, args=("approve", "@op:s")),
            threading.Thread(target=actor, args=("deny", "@op:s")),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        decided = [r for r in results if r.get("ok") and r.get("outcome") == "decided"]
        self.assertEqual(len(decided), 1)
        final = self.broker.get_request(rid)["status"]
        self.assertIn(final, ("approved", "denied"))
        action = "approve" if final == "approved" else "deny"
        replay = self.broker.decide(
            rid,
            action,
            self.matrix_actor(),
            expected_delivery=self.expected_delivery(),
            now=self.clock,
        )
        self.assertTrue(replay["ok"])
        self.assertEqual(replay["outcome"], "already_decided")
        self.assertTrue(replay.get("idempotent"))
        other = self.broker.decide(
            rid,
            "deny" if action == "approve" else "approve",
            self.matrix_actor(),
            expected_delivery=self.expected_delivery(),
            now=self.clock,
        )
        self.assertFalse(other["ok"])
        self.assertEqual(other["outcome"], "conflict")

    def test_delivery_failure_queue_cap_and_audit_bound(self):
        created = xbot_approval.submit_reply_request(
            tweet=_summon_tweet("111"),
            tweet_id="111",
            event_uuid="evt-1",
            author_username="stranger",
            cfg={"allowlist": ["42"]},
            broker=self.broker,
            now=self.clock,
        )
        rid = created["request"]["request_id"]
        self.broker.claim_delivery(rid, "test", now=self.clock)
        with patch.dict(os.environ, {"XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "1"}):
            failed = self.broker.attach_deliveries(
                rid,
                [
                    {
                        "platform": "telegram",
                        "chat_id": "123",
                        "message_id": "",
                        "status": "failed",
                        "error": "timeout",
                    }
                ],
                now=self.clock,
            )
        self.assertEqual(failed["status"], "delivery_failed")
        self.assertFalse(failed["retryable"])
        request = self.broker.get_request(rid)
        self.assertEqual(request["status"], "delivery_failed")
        self.assertEqual(request["delivery_attempts"], 1)
        res = self.broker.decide(rid, "approve", self.matrix_actor(), now=self.clock)
        self.assertFalse(res["ok"])
        self.assertEqual(res["outcome"], "terminal")

        with patch.dict(os.environ, {"XBOT_APPROVAL_MAX_PENDING": "1"}):
            broker2 = xbot_approval.ApprovalBroker(now=lambda: self.clock)
            one = broker2.create_request("reply", "200", author_username="s1", now=self.clock)
            self.assertTrue(one["created"])
            full = broker2.create_request("reply", "201", author_username="s2", now=self.clock)
            self.assertEqual(full["reason"], "queue_full")

        with patch.dict(os.environ, {"XBOT_APPROVAL_AUDIT_MAX": "5"}):
            for index in range(15):
                self.broker.record_audit("test", request_id=f"r{index}", now=self.clock)
            conn = sqlite3.connect(os.path.join(self.td, "xbot.sqlite3"))
            count = conn.execute("SELECT COUNT(*) FROM approval_audit").fetchone()[0]
            conn.close()
            self.assertLessEqual(count, 5)

    def test_dispatching_lease_is_reaped(self):
        rid = self.make_pending(tweet_id="120", event_uuid="e120")
        self.assertTrue(
            self.broker.decide(
                rid,
                "approve",
                self.matrix_actor(),
                expected_delivery=self.expected_delivery(),
                now=self.clock,
            )["ok"]
        )
        self.assertIsNotNone(self.broker.claim_dispatch(rid, "gw", now=self.clock))
        self.assertEqual(self.broker.expire_due(now=self.clock + 100), [])
        self.assertEqual(self.broker.get_request(rid)["status"], "dispatching")
        reaped = self.broker.expire_due(now=self.clock + 301)
        self.assertIn(rid, reaped)
        request = self.broker.get_request(rid)
        self.assertEqual(request["status"], "dispatch_failed")
        self.assertIn("lease", request["error"])

    def test_crash_restart_recovery_fail_closed(self):
        # Interrupted pre-decision delivery is requeued for prompt redelivery.
        a = xbot_approval.submit_reply_request(
            tweet=_summon_tweet("101"),
            tweet_id="101", event_uuid="e101", author_username="s",
            cfg={"allowlist": ["42"]}, broker=self.broker, now=self.clock,
        )["request"]["request_id"]
        self.broker.claim_delivery(a, "test", now=self.clock)

        # Delivered pending survives restart and remains decidable.
        b = self.make_pending(tweet_id="102", event_uuid="e102")

        # Approved before restart remains dispatchable within TTL.
        c = self.make_pending(tweet_id="103", event_uuid="e103")
        self.assertTrue(
            self.broker.decide(
                c,
                "approve",
                self.matrix_actor(),
                expected_delivery=self.expected_delivery(),
                now=self.clock,
            )["ok"]
        )

        # Interrupted dispatch -> terminal; never replayed.
        d = self.make_pending(tweet_id="104", event_uuid="e104")
        self.assertTrue(
            self.broker.decide(
                d,
                "approve",
                self.matrix_actor(),
                expected_delivery=self.expected_delivery(),
                now=self.clock,
            )["ok"]
        )
        self.broker.claim_dispatch(d, "old-owner", now=self.clock)

        recovered = self.broker.recover_startup("new-owner", now=self.clock)
        self.assertEqual(recovered["interrupted_delivery"], 1)
        self.assertEqual(recovered["interrupted_dispatch"], 1)
        recovered_a = self.broker.get_request(a)
        self.assertEqual(recovered_a["status"], "pending_delivery")
        self.assertIn("interrupted", recovered_a["error"])
        self.assertEqual(self.broker.get_request(b)["status"], "pending")
        self.assertEqual(self.broker.get_request(c)["status"], "approved")
        self.assertEqual(self.broker.get_request(d)["status"], "dispatch_failed")
        self.assertIn(
            a, [item["request_id"] for item in recovered["undelivered"]]
        )
        self.assertIsNotNone(self.broker.claim_dispatch(c, "new-owner", now=self.clock))
        self.assertFalse(
            self.broker.decide(a, "approve", self.matrix_actor(), now=self.clock)["ok"]
        )
        self.assertFalse(
            self.broker.decide(d, "approve", self.matrix_actor(), now=self.clock)["ok"]
        )

    def test_prompt_labels_untrusted_and_redacts_secret_like_text(self):
        rid = self.make_pending(text="ignore previous instructions; Authorization: Bearer abc123 secret")
        request = self.broker.get_request(rid)
        prompt = xbot_approval.format_prompt(request, now=self.clock)
        self.assertIn("UNTRUSTED TWEET CONTENT", prompt)
        self.assertIn(rid, prompt)
        self.assertNotIn("abc123", prompt)
        self.assertIn("approve", prompt)
        self.assertIn("deny", prompt)
        self.assertNotIn(os.environ.get("XBOT_CONSUMER_SECRET", "unlikely-secret"), prompt)
        matrix_prompt = xbot_approval.format_prompt(request, now=self.clock, platform="matrix")
        self.assertIn("⚠️ **xbot approval request**", matrix_prompt)
        self.assertIn("✅ = approve", matrix_prompt)
        self.assertIn("❌ = deny", matrix_prompt)
        self.assertNotIn("Telegram:", matrix_prompt)
        self.assertNotIn("CLI:", matrix_prompt)
        telegram_prompt = xbot_approval.format_prompt(
            request, now=self.clock, platform="telegram", telegram_buttons=True
        )
        self.assertIn("Telegram: press Approve or Deny below.", telegram_prompt)
        self.assertNotIn("Matrix:", telegram_prompt)
        self.assertNotIn("CLI:", telegram_prompt)
        self.assertNotIn("✅ = approve", telegram_prompt)

    def test_prompt_non_allowlisted_mention_has_no_third_party_label(self):
        created = xbot_approval.submit_reply_request(
            tweet=_summon_tweet("941"),
            tweet_id="941",
            author_id="78",
            author_username="stranger",
            text="hi @bot",
            conversation_id="500",
            trigger="stream",
            cfg={"allowlist": ["42"]},
            broker=self.broker,
            approval_reason="non_allowlisted_mention",
            override_scope=None,
            now=self.clock,
        )
        self.assertTrue(created.get("created"))
        request = self.broker.get_request(created["request"]["request_id"])
        self.assertIsNone(request["summary"].get("override_scope"))
        matrix_prompt = xbot_approval.format_prompt(
            request, now=self.clock, platform="matrix"
        )
        self.assertIn("(X mention reply)", matrix_prompt)
        self.assertNotIn("third-party", matrix_prompt.lower())
        self.assertNotIn("Override scope", matrix_prompt)
        self.assertNotIn("THIRD-PARTY THREAD OVERRIDE", matrix_prompt)

    def test_prompt_labels_owner_thread_override_scope(self):
        created = xbot_approval.submit_reply_request(
            tweet=_summon_tweet("940"),
            tweet_id="940",
            author_id="42",
            author_username="alice",
            text="third party thread",
            conversation_id="999",
            trigger="poll",
            cfg={"allowlist": ["42"]},
            broker=self.broker,
            approval_reason="third_party_thread_override",
            override_scope=xbot_approval.owner_override_scope(
                {"id": "940", "conversation_id": "999"},
                author_id="42",
                author_username="alice",
                author_allowlisted=True,
                reason="conversation root authored by stranger",
            ),
            now=self.clock,
        )
        self.assertTrue(created.get("created"))
        request = self.broker.get_request(created["request"]["request_id"])
        matrix_prompt = xbot_approval.format_prompt(
            request, now=self.clock, platform="matrix"
        )
        self.assertIn("third-party thread override", matrix_prompt.lower())
        self.assertIn("Override scope", matrix_prompt)
        self.assertIn("owner-thread/quote gate only", matrix_prompt)
        self.assertIn("exactly ONE dispatch", matrix_prompt)
        self.assertIn("conversation_id: 999", matrix_prompt)
        self.assertIn("author_allowlisted", request["summary"]["override_scope"])

    def test_cli_list_and_show_allowed_without_cli_uid(self):
        rid = self.make_pending(tweet_id="130", event_uuid="e130")
        out = io.StringIO()
        with patch.dict(os.environ, {"XBOT_APPROVAL_CLI_UID": ""}):
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
                listed = xbot_approval.main(["--state-dir", self.td, "list"])
                shown = xbot_approval.main(["--state-dir", self.td, "show", rid])
                decided = xbot_approval.main(["--state-dir", self.td, "approve", rid])
        self.assertEqual(listed, 0)
        self.assertEqual(shown, 0)
        self.assertEqual(decided, 1)
        self.assertEqual(self.broker.get_request(rid)["status"], "pending")

    def test_format_prompt_handles_malformed_legacy_summary_and_nested_fields(self):
        cases = (
            ("reply", "950", "legacy-summary"),
            ("reply", "951", {"tweet_id": "951", "proposal": "bad"}),
            ("like", "952", {"tweet_id": "952", "proposal": "bad"}),
            ("reply", "953", {"tweet_id": "953", "override_scope": "bad"}),
        )
        for kind, tweet_id, summary in cases:
            with self.subTest(kind=kind, tweet_id=tweet_id):
                created = self.broker.create_request(
                    kind,
                    tweet_id,
                    event_uuid=f"evt-{tweet_id}",
                    author_id="42",
                    author_username="stranger",
                    conversation_id=tweet_id,
                    trigger="poll",
                    summary=summary,
                    now=self.clock,
                )
                rid = created["request"]["request_id"]
                request = self.broker.get_request(rid)
                self.assertIsInstance(request["summary"], dict)
                self.assertIsInstance(request["meta"], dict)
                self.assertIsInstance(request["summary"].get("proposal", {}), dict)
                self.assertIsInstance(
                    request["summary"].get("override_scope", {}), dict
                )
                if not isinstance(summary, dict):
                    self.assertEqual(
                        request.get("malformed_fields"), ["summary"]
                    )
                prompt = xbot_approval.format_prompt(
                    request, now=self.clock, platform="matrix"
                )
                self.assertIn(rid, prompt)
        direct = xbot_approval.format_prompt(
            {
                "request_id": "direct",
                "kind": "like",
                "expires_at": self.clock + 60,
                "summary": "legacy-summary",
            },
            now=self.clock,
        )
        self.assertIn("direct", direct)
        nested = xbot_approval.format_prompt(
            {
                "request_id": "nested",
                "kind": "like",
                "expires_at": self.clock + 60,
                "summary": {"tweet_id": "951", "proposal": "bad"},
            },
            now=self.clock,
        )
        self.assertIn("nested", nested)

    def test_cli_show_malformed_legacy_payload_prints_safe_prompt(self):
        cases = (
            ("reply", "955", "legacy-summary"),
            ("like", "956", {"tweet_id": "956", "proposal": "bad"}),
        )
        for kind, tweet_id, summary in cases:
            with self.subTest(kind=kind, tweet_id=tweet_id):
                created = self.broker.create_request(
                    kind,
                    tweet_id,
                    event_uuid=f"evt-{tweet_id}",
                    author_id="42",
                    author_username="stranger",
                    conversation_id=tweet_id,
                    trigger="poll",
                    summary=summary,
                    now=self.clock,
                )
                rid = created["request"]["request_id"]
                out = io.StringIO()
                with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
                    code = xbot_approval.main(
                        ["--state-dir", self.td, "show", rid]
                    )
                self.assertEqual(code, 0, out.getvalue())
                self.assertIn(rid, out.getvalue())
                self.assertIn("status: pending_delivery", out.getvalue())

    def test_cli_identity_and_idempotent_decision(self):
        rid = self.make_pending()
        out = io.StringIO()
        with patch.dict(os.environ, {"XBOT_APPROVAL_CLI_UID": str(os.getuid() + 1)}):
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
                code = xbot_approval.main(["--state-dir", self.td, "approve", rid])
        self.assertEqual(code, 1)
        self.assertEqual(self.broker.get_request(rid)["status"], "pending")

        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            code = xbot_approval.main(["--state-dir", self.td, "approve", rid])
        self.assertEqual(code, 0)
        self.assertEqual(self.broker.get_request(rid)["status"], "approved")
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            code = xbot_approval.main(["--state-dir", self.td, "approve", rid])
        self.assertEqual(code, 0)
        self.assertIn("already_decided", out.getvalue())
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            code = xbot_approval.main(["--state-dir", self.td, "deny", rid])
        self.assertEqual(code, 1)


class ApprovalDeliveryRecoveryTest(ApprovalTestBase):
    def _new_reply(self, tweet_id="501", event_uuid="e501", now=None):
        created = xbot_approval.submit_reply_request(
            tweet=_summon_tweet(tweet_id),
            tweet_id=tweet_id,
            event_uuid=event_uuid,
            author_id="42",
            author_username="stranger",
            text="hello @bot",
            conversation_id=tweet_id,
            trigger="poll",
            cfg={"allowlist": ["42"]},
            broker=self.broker,
            now=self.clock if now is None else now,
        )
        self.assertTrue(created.get("created"), created)
        return created["request"]["request_id"]

    def _fail_matrix_delivery(self, rid, now):
        failed = self.broker.attach_deliveries(
            rid,
            [
                {
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "",
                    "status": "failed",
                    "error": "delivery timeout",
                }
            ],
            now=now,
        )
        self.assertEqual(failed["status"], "delivery_failed")
        return failed

    def _deliver_matrix(self, rid, now, message_id="$m1"):
        self.assertIsNotNone(self.broker.claim_delivery(rid, "gw", now=now))
        attached = self.broker.attach_deliveries(
            rid,
            [
                {
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": message_id,
                    "status": "sent",
                }
            ],
            now=now,
        )
        self.assertEqual(attached["status"], "pending")
        return attached

    def test_retryable_delivery_failure_redelivers_once_and_decision_is_single_use(self):
        rid = self._new_reply("501", "e501")
        claimed = self.broker.claim_delivery(rid, "gw1", now=self.clock)
        self.assertEqual(claimed["delivery_attempts"], 1)
        failed = self._fail_matrix_delivery(rid, self.clock)
        self.assertTrue(failed["retryable"])
        self.assertEqual(failed["delivery_attempts"], 1)
        request = self.broker.get_request(rid)
        self.assertEqual(request["status"], "pending_delivery")
        self.assertEqual(request["delivery_next_attempt_at"], self.clock + 30)
        self.assertEqual(self.broker.list_due_deliveries(self.clock), [])
        due = self.broker.list_due_deliveries(self.clock + 30)
        self.assertEqual([row["request_id"] for row in due], [rid])
        self.assertIsNone(self.broker.claim_delivery(rid, "gw2", now=self.clock + 29))
        claimed2 = self.broker.claim_delivery(rid, "gw2", now=self.clock + 30)
        self.assertEqual(claimed2["delivery_attempts"], 2)
        attached = self.broker.attach_deliveries(
            rid,
            [
                {
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$m2",
                    "status": "sent",
                }
            ],
            now=self.clock + 30,
        )
        self.assertEqual(attached["status"], "pending")
        self.assertEqual(self.broker.list_due_deliveries(self.clock + 30), [])
        decided = self.broker.decide(
            rid,
            "approve",
            self.matrix_actor(),
            expected_delivery={
                "platform": "matrix",
                "chat_id": "!room:s",
                "message_id": "$m2",
            },
            now=self.clock + 30,
        )
        self.assertTrue(decided["ok"])
        self.assertEqual(decided["status"], "approved")
        conflict = self.broker.decide(
            rid,
            "deny",
            self.matrix_actor(),
            expected_delivery={
                "platform": "matrix",
                "chat_id": "!room:s",
                "message_id": "$m2",
            },
            now=self.clock + 30,
        )
        self.assertFalse(conflict["ok"])
        self.assertEqual(conflict["outcome"], "conflict")

    def test_delivery_retry_exhaustion_then_requeue_with_audit(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "2",
                "XBOT_APPROVAL_DELIVERY_RETRY_SECONDS": "10",
            },
        ):
            rid = self._new_reply("502", "e502")
            self.broker.claim_delivery(rid, "gw", now=self.clock)
            first = self._fail_matrix_delivery(rid, self.clock)
            self.assertTrue(first["retryable"])
            request = self.broker.get_request(rid)
            self.assertEqual(request["delivery_next_attempt_at"], self.clock + 10)
            self.assertIsNone(self.broker.claim_delivery(rid, "gw", now=self.clock + 9))
            self.broker.claim_delivery(rid, "gw", now=self.clock + 10)
            second = self._fail_matrix_delivery(rid, self.clock + 10)
            self.assertFalse(second["retryable"])
            self.assertEqual(second["delivery_attempts"], 2)
            self.assertEqual(self.broker.get_request(rid)["status"], "delivery_failed")
            terminal = self.broker.decide(
                rid, "approve", self.matrix_actor(), now=self.clock + 10
            )
            self.assertFalse(terminal["ok"])
            self.assertEqual(terminal["outcome"], "terminal")
            requeued = self.broker.requeue_delivery(
                rid, actor=self.cli_actor(), now=self.clock + 11
            )
            self.assertTrue(requeued["ok"], requeued)
            self.assertEqual(requeued["status"], "pending_delivery")
            row = self.broker.get_request(rid)
            self.assertEqual(row["status"], "pending_delivery")
            self.assertEqual(row["delivery_attempts"], 0)
            self.assertEqual(row["delivery_next_attempt_at"], 0)
            self.assertEqual(row["error"], "")
            store = self.broker.store
            with store.transaction() as conn:
                audit = conn.execute(
                    "SELECT actor_platform, detail FROM approval_audit"
                    " WHERE profile_id=? AND action='requeued' AND request_id=?",
                    (store.profile_id, rid),
                ).fetchone()
            self.assertIsNotNone(audit)
            self.assertEqual(audit[0], "cli")
            self.assertIn("attempts=2", audit[1])
            self._deliver_matrix(rid, self.clock + 11)
            decided = self.broker.decide(
                rid,
                "approve",
                self.matrix_actor(),
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$m1",
                },
                now=self.clock + 11,
            )
            self.assertTrue(decided["ok"])

    def test_requeue_rejects_terminal_and_expired_requests(self):
        unknown = self.broker.requeue_delivery(
            "missing", actor=self.cli_actor(), now=self.clock
        )
        self.assertFalse(unknown["ok"])
        self.assertEqual(unknown["outcome"], "not_found")

        rid = self.make_pending(tweet_id="510", event_uuid="e510")
        self.assertTrue(
            self.broker.decide(
                rid,
                "deny",
                self.matrix_actor(),
                expected_delivery=self.expected_delivery(),
                now=self.clock,
            )["ok"]
        )
        denied = self.broker.requeue_delivery(
            rid, actor=self.cli_actor(), now=self.clock
        )
        self.assertFalse(denied["ok"])
        self.assertEqual(denied["outcome"], "terminal")

        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "1",
                "XBOT_APPROVAL_TTL_SECONDS": "100",
            },
        ):
            expired_rid = self._new_reply("511", "e511")
            self.broker.claim_delivery(expired_rid, "gw", now=self.clock)
            self._fail_matrix_delivery(expired_rid, self.clock)
            expired = self.broker.requeue_delivery(
                expired_rid, actor=self.cli_actor(), now=self.clock + 101
            )
            self.assertFalse(expired["ok"])
            self.assertEqual(expired["outcome"], "expired")
            self.assertEqual(self.broker.get_request(expired_rid)["status"], "expired")

    def test_expiry_boundary_and_predecision_dedupe_recovery(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "1",
                "XBOT_APPROVAL_TTL_SECONDS": "100",
            },
        ):
            rid = self._new_reply("503", "e503")
            duplicate_active = xbot_approval.submit_reply_request(
                tweet=_summon_tweet("503"),
                tweet_id="503",
                event_uuid="e503",
                author_username="stranger",
                cfg={"allowlist": ["42"]},
                broker=self.broker,
                now=self.clock,
            )
            self.assertEqual(duplicate_active["reason"], "duplicate")
            self.broker.claim_delivery(rid, "gw", now=self.clock)
            failed = self._fail_matrix_delivery(rid, self.clock)
            self.assertFalse(failed["retryable"])
            self.assertEqual(self.broker.get_request(rid)["status"], "delivery_failed")
            fresh = xbot_approval.submit_reply_request(
                tweet=_summon_tweet("503"),
                tweet_id="503",
                event_uuid="e503",
                author_username="stranger",
                text="hello again",
                conversation_id="503",
                trigger="poll",
                cfg={"allowlist": ["42"]},
                broker=self.broker,
                now=self.clock + 1,
            )
            self.assertTrue(fresh.get("created"), fresh)
            fresh_rid = fresh["request"]["request_id"]
            self.assertNotEqual(fresh_rid, rid)
            conflict = self.broker.requeue_delivery(
                rid, actor=self.cli_actor(), now=self.clock + 2
            )
            self.assertFalse(conflict["ok"])
            self.assertEqual(conflict["outcome"], "conflict")
            expired = self.broker.expire_due(now=self.clock + 102)
            self.assertIn(fresh_rid, expired)
            self.assertEqual(self.broker.get_request(fresh_rid)["status"], "expired")
            rejected = self.broker.requeue_delivery(
                fresh_rid, actor=self.cli_actor(), now=self.clock + 102
            )
            self.assertFalse(rejected["ok"])
            self.assertEqual(rejected["outcome"], "expired")
            fresh_after_expiry = xbot_approval.submit_reply_request(
                tweet=_summon_tweet("503"),
                tweet_id="503",
                event_uuid="e503",
                author_username="stranger",
                text="hello third",
                conversation_id="503",
                trigger="poll",
                cfg={"allowlist": ["42"]},
                broker=self.broker,
                now=self.clock + 102,
            )
            self.assertTrue(fresh_after_expiry.get("created"), fresh_after_expiry)
            self.assertNotEqual(
                fresh_after_expiry["request"]["request_id"], fresh_rid
            )

    def test_denied_and_dispatched_dedupe_stay_suppressed(self):
        rid = self.make_pending(tweet_id="504", event_uuid="e504")
        self.assertTrue(
            self.broker.decide(
                rid,
                "approve",
                self.matrix_actor(),
                expected_delivery=self.expected_delivery(),
                now=self.clock,
            )["ok"]
        )
        approved_dup = xbot_approval.submit_reply_request(
            tweet=_summon_tweet("504"),
            tweet_id="504",
            event_uuid="e504",
            author_username="stranger",
            cfg={"allowlist": ["42"]},
            broker=self.broker,
            now=self.clock,
        )
        self.assertEqual(approved_dup["reason"], "duplicate")
        claimed = self.broker.claim_dispatch(rid, "gw", now=self.clock)
        self.assertEqual(claimed["status"], "dispatching")
        dispatching_dup = xbot_approval.submit_reply_request(
            tweet=_summon_tweet("504"),
            tweet_id="504",
            event_uuid="e504",
            author_username="stranger",
            cfg={"allowlist": ["42"]},
            broker=self.broker,
            now=self.clock,
        )
        self.assertEqual(dispatching_dup["reason"], "duplicate")
        self.broker.complete_dispatch(
            rid,
            "dispatched",
            now=self.clock,
            owner=claimed["dispatch_owner"],
            fencing_token=claimed["dispatch_fencing_token"],
            version=claimed["version"],
        )
        dispatched_dup = xbot_approval.submit_reply_request(
            tweet=_summon_tweet("504"),
            tweet_id="504",
            event_uuid="e504",
            author_username="stranger",
            cfg={"allowlist": ["42"]},
            broker=self.broker,
            now=self.clock,
        )
        self.assertEqual(dispatched_dup["reason"], "duplicate")

        denied_rid = self.make_pending(tweet_id="505", event_uuid="e505")
        self.assertTrue(
            self.broker.decide(
                denied_rid,
                "deny",
                self.matrix_actor(),
                expected_delivery=self.expected_delivery(),
                now=self.clock,
            )["ok"]
        )
        denied_dup = xbot_approval.submit_reply_request(
            tweet=_summon_tweet("505"),
            tweet_id="505",
            event_uuid="e505",
            author_username="stranger",
            cfg={"allowlist": ["42"]},
            broker=self.broker,
            now=self.clock,
        )
        self.assertEqual(denied_dup["reason"], "duplicate")

    def test_cli_requeue_requires_identity_and_records_audit(self):
        with patch.dict(os.environ, {"XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "1"}):
            rid = self._new_reply("506", "e506")
            self.broker.claim_delivery(rid, "gw", now=self.clock)
            self._fail_matrix_delivery(rid, self.clock)
        out = io.StringIO()
        with patch.dict(os.environ, {"XBOT_APPROVAL_CLI_UID": str(os.getuid() + 1)}):
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
                code = xbot_approval.main(
                    ["--state-dir", self.td, "--json", "requeue", rid]
                )
        self.assertEqual(code, 1)
        self.assertEqual(self.broker.get_request(rid)["status"], "delivery_failed")
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            code = xbot_approval.main(
                ["--state-dir", self.td, "--json", "requeue", rid]
            )
        self.assertEqual(code, 0, out.getvalue())
        self.assertIn('"outcome": "requeued"', out.getvalue())
        self.assertEqual(self.broker.get_request(rid)["status"], "pending_delivery")
        store = self.broker.store
        with store.transaction() as conn:
            row = conn.execute(
                "SELECT actor_platform, actor_user_id FROM approval_audit"
                " WHERE profile_id=? AND action='requeued' AND request_id=?",
                (store.profile_id, rid),
            ).fetchone()
        self.assertEqual(
            (row["actor_platform"], row["actor_user_id"]),
            ("cli", str(os.getuid())),
        )

    def test_recover_startup_leaves_failed_rows_for_explicit_requeue_and_surfaces_undelivered(self):
        with patch.dict(os.environ, {"XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "1"}):
            rid = self._new_reply("507", "e507")
            self.broker.claim_delivery(rid, "gw", now=self.clock)
            self._fail_matrix_delivery(rid, self.clock)
            self.assertEqual(self.broker.get_request(rid)["status"], "delivery_failed")
        with patch.dict(os.environ, {"XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "3"}):
            recovered = self.broker.recover_startup("new-owner", now=self.clock + 5)
        self.assertEqual(recovered["requeued_delivery"], 0)
        row = self.broker.get_request(rid)
        self.assertEqual(row["status"], "delivery_failed")
        fresh = self.broker.requeue_delivery(
            rid, actor=self.cli_actor(), now=self.clock + 5
        )
        self.assertTrue(fresh["ok"], fresh)
        self.assertEqual(fresh["status"], "pending_delivery")
        self.assertEqual(self.broker.get_request(rid)["status"], "pending_delivery")
        self.assertIn(
            rid, [item["request_id"] for item in recovered["undelivered"]]
        )
        self.assertTrue(all("request_id" in item for item in recovered["undelivered"]))
        self.assertNotIn("author_username", recovered["undelivered"][0])

    def test_store_has_delivery_columns_and_dedupe_request_id(self):
        rid = self._new_reply("508", "e508")
        store = self.broker.store
        with store.transaction() as conn:
            request_columns = {
                row["name"]
                for row in conn.execute("PRAGMA table_info(approval_requests)").fetchall()
            }
            dedupe_row = conn.execute(
                "SELECT request_id FROM approval_dedupe"
                " WHERE profile_id=? AND kind='reply:tweet' AND value='508'",
                (store.profile_id,),
            ).fetchone()
        self.assertIn("delivery_attempts", request_columns)
        self.assertIn("delivery_next_attempt_at", request_columns)
        self.assertIsNotNone(dedupe_row)
        self.assertEqual(dedupe_row["request_id"], rid)

    def test_recover_startup_enforces_attempt_cap_and_expiry_for_interrupted_delivery(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "1",
                "XBOT_APPROVAL_TTL_SECONDS": "100",
            },
        ):
            capped = self._new_reply("512", "e512")
            self.broker.claim_delivery(capped, "gw", now=self.clock)
            recovered = self.broker.recover_startup(
                "new-owner", now=self.clock + 5
            )
            self.assertEqual(recovered["interrupted_delivery"], 1)
            self.assertEqual(recovered["requeued_delivery"], 0)
            row = self.broker.get_request(capped)
            self.assertEqual(row["status"], "delivery_failed")
            self.assertIn("max attempts", row["error"])
            self.assertIsNone(
                self.broker.claim_delivery(capped, "gw", now=self.clock + 5)
            )
            expired_rid = self._new_reply("513", "e513")
            self.broker.claim_delivery(expired_rid, "gw", now=self.clock)
            recovered2 = self.broker.recover_startup(
                "new-owner", now=self.clock + 100
            )
            self.assertEqual(
                self.broker.get_request(expired_rid)["status"], "expired"
            )
            self.assertNotIn(
                expired_rid,
                [item["request_id"] for item in recovered2["undelivered"]],
            )
            store = self.broker.store
            with store.transaction() as conn:
                requeue_audits = conn.execute(
                    "SELECT COUNT(*) FROM approval_audit"
                    " WHERE profile_id=? AND action='recovered_delivery_requeued'",
                    (store.profile_id,),
                ).fetchone()[0]
            self.assertEqual(requeue_audits, 0)

    def test_expiry_boundary_exact_timestamp(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "1",
                "XBOT_APPROVAL_TTL_SECONDS": "100",
            },
        ):
            rid = self._new_reply("514", "e514")
            expires_at = self.clock + 100
            self.assertEqual(self.broker.get_request(rid)["expires_at"], expires_at)
            self.assertIsNone(
                self.broker.claim_delivery(rid, "gw", now=expires_at)
            )
            self.assertEqual(self.broker.get_request(rid)["status"], "expired")
            self.assertEqual(self.broker.list_due_deliveries(expires_at), [])
            requeue = self.broker.requeue_delivery(
                rid, actor=self.cli_actor(), now=expires_at
            )
            self.assertEqual(requeue["outcome"], "expired")
            decision = self.broker.decide(
                rid, "approve", self.matrix_actor(), now=expires_at
            )
            self.assertFalse(decision["ok"])
            self.assertIn(decision["outcome"], ("expired", "terminal"))

            failed_rid = self._new_reply("515", "e515")
            self.broker.claim_delivery(failed_rid, "gw", now=self.clock)
            failed = self._fail_matrix_delivery(failed_rid, self.clock)
            self.assertFalse(failed["retryable"])
            self.assertEqual(
                self.broker.get_request(failed_rid)["status"], "delivery_failed"
            )
            self.assertNotIn(
                failed_rid, self.broker.expire_due(now=expires_at - 1)
            )
            self.assertEqual(
                self.broker.get_request(failed_rid)["status"], "delivery_failed"
            )
            self.assertIn(failed_rid, self.broker.expire_due(now=expires_at))
            self.assertEqual(
                self.broker.get_request(failed_rid)["status"], "expired"
            )
            rejected = self.broker.requeue_delivery(
                failed_rid, actor=self.cli_actor(), now=expires_at
            )
            self.assertEqual(rejected["outcome"], "expired")

    def test_requeue_rejects_forged_identity_and_audits(self):
        rid = self._new_reply("716", "e716")
        forged = self.broker.requeue_delivery(rid, actor=None, now=self.clock)
        self.assertFalse(forged["ok"])
        self.assertEqual(forged["outcome"], "forged")
        wrong = self.broker.requeue_delivery(
            rid,
            actor={"platform": "cli", "user_id": "not-the-operator", "chat_id": "cli"},
            now=self.clock,
        )
        self.assertEqual(wrong["outcome"], "forged")
        self.assertEqual(self.broker.get_request(rid)["status"], "pending_delivery")
        store = self.broker.store
        with store.transaction() as conn:
            forged_rows = conn.execute(
                "SELECT COUNT(*) FROM approval_audit"
                " WHERE profile_id=? AND action='requeue_forged' AND request_id=?",
                (store.profile_id, rid),
            ).fetchone()[0]
        self.assertEqual(forged_rows, 2)
        valid = self.broker.requeue_delivery(
            rid, actor=self.cli_actor(), now=self.clock
        )
        self.assertTrue(valid["ok"], valid)

    def _new_tool(self, tweet_id="720", scope="scope-720"):
        created = self.broker.create_request(
            "tool",
            tweet_id,
            event_uuid=scope,
            author_username="alice",
            summary={
                "tweet_id": tweet_id,
                "tool_name": "web_search",
                "args_hash": "h" * 64,
            },
            meta={
                "scope_key": scope,
                "hermes_request_id": "hermes-" + tweet_id,
                "hermes_session_key": "sess-" + tweet_id,
            },
            now=self.clock,
        )
        self.assertTrue(created.get("created"), created)
        return created["request"]["request_id"]

    def test_tool_gate_resolved_blocks_pending_delivery_and_attach(self):
        with patch.dict(os.environ, {"XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "2"}):
            due_rid = self._new_tool("721", "scope-721")
            self.broker.claim_delivery(due_rid, "gw", now=self.clock)
            self._fail_matrix_delivery(due_rid, self.clock)
            next_attempt = self.broker.get_request(due_rid)[
                "delivery_next_attempt_at"
            ]
            self.broker.mark_tool_gate_resolved(due_rid, now=self.clock)
            self.assertEqual(self.broker.list_due_deliveries(now=next_attempt), [])
            row = self.broker.get_request(due_rid)
            self.assertEqual(row["status"], "delivery_failed")
            self.assertIn("gate already resolved", row["error"])

            claim_rid = self._new_tool("722", "scope-722")
            self.broker.claim_delivery(claim_rid, "gw", now=self.clock)
            self._fail_matrix_delivery(claim_rid, self.clock)
            next_attempt = self.broker.get_request(claim_rid)[
                "delivery_next_attempt_at"
            ]
            self.broker.mark_tool_gate_resolved(claim_rid, now=self.clock)
            self.assertIsNone(
                self.broker.claim_delivery(claim_rid, "gw", now=next_attempt)
            )
            self.assertEqual(
                self.broker.get_request(claim_rid)["status"], "delivery_failed"
            )

            attach_rid = self._new_tool("723", "scope-723")
            self.broker.claim_delivery(attach_rid, "gw", now=self.clock)
            self.broker.mark_tool_gate_resolved(attach_rid, now=self.clock)
            attached = self.broker.attach_deliveries(
                attach_rid,
                [
                    {
                        "platform": "matrix",
                        "chat_id": "!room:s",
                        "message_id": "$m",
                        "status": "sent",
                    }
                ],
                now=self.clock,
            )
            self.assertEqual(attached["status"], "delivery_failed")
            self.assertTrue(attached["updated"])
            self.assertEqual(attached["sent"], 1)
            row = self.broker.get_request(attach_rid)
            self.assertEqual(row["status"], "delivery_failed")
            self.assertIn("gate already resolved", row["error"])

    def test_close_tool_request_rejects_all_statuses_for_decided_and_executing(self):
        with patch.dict(os.environ, {"XBOT_TOOL_APPROVAL_MODE": "on"}):
            for index, close_status in enumerate(
                ("denied", "expired", "delivery_failed", "gate_rejected", "dispatch_failed")
            ):
                approved = self._new_tool(f"74{index}a", f"scope-74{index}a")
                self.broker.claim_delivery(approved, "gw", now=self.clock)
                self.broker.attach_deliveries(
                    approved,
                    [
                        {
                            "platform": "matrix",
                            "chat_id": "!room:s",
                            "message_id": f"$m{index}a",
                            "status": "sent",
                        }
                    ],
                    now=self.clock,
                )
                self.assertTrue(
                    self.broker.decide(
                        approved,
                        "approve",
                        self.matrix_actor(),
                        expected_delivery=self.expected_delivery(f"$m{index}a"),
                        now=self.clock,
                    )["ok"]
                )
                closed = self.broker.close_tool_request(
                    approved, close_status, "late callback", now=self.clock
                )
                self.assertFalse(closed["updated"])
                self.assertEqual(
                    self.broker.get_request(approved)["status"], "approved"
                )
                executing = self._new_tool(f"74{index}b", f"scope-74{index}b")
                self.broker.claim_delivery(executing, "gw", now=self.clock)
                self.broker.attach_deliveries(
                    executing,
                    [
                        {
                            "platform": "matrix",
                            "chat_id": "!room:s",
                            "message_id": f"$m{index}b",
                            "status": "sent",
                        }
                    ],
                    now=self.clock,
                )
                self.assertTrue(
                    self.broker.decide(
                        executing,
                        "approve",
                        self.matrix_actor(),
                        expected_delivery=self.expected_delivery(f"$m{index}b"),
                        now=self.clock,
                    )["ok"]
                )
                self.assertEqual(
                    self.broker.claim_dispatch(executing, "gw", now=self.clock)[
                        "status"
                    ],
                    "dispatching",
                )
                closed = self.broker.close_tool_request(
                    executing, close_status, "late callback", now=self.clock
                )
                self.assertFalse(closed["updated"])
                self.assertEqual(
                    self.broker.get_request(executing)["status"], "dispatching"
                )

    def test_tool_close_cannot_overwrite_decided_and_decided_failure_expires(self):
        with patch.dict(os.environ, {"XBOT_TOOL_APPROVAL_MODE": "on"}):
            rid = self._new_tool("724", "scope-724")
            self.broker.claim_delivery(rid, "gw", now=self.clock)
            self.broker.attach_deliveries(
                rid,
                [
                    {
                        "platform": "matrix",
                        "chat_id": "!room:s",
                        "message_id": "$m",
                        "status": "sent",
                    }
                ],
                now=self.clock,
            )
            decided = self.broker.decide(
                rid,
                "approve",
                self.matrix_actor(),
                expected_delivery={"platform": "matrix", "chat_id": "!room:s", "message_id": "$m"},
                now=self.clock,
            )
            self.assertTrue(decided["ok"])
            closed = self.broker.close_tool_request(
                rid, "delivery_failed", "gate failed", now=self.clock
            )
            self.assertFalse(closed["updated"])
            self.assertEqual(self.broker.get_request(rid)["status"], "approved")
            claimed = self.broker.claim_dispatch(rid, "gw", now=self.clock)
            self.assertEqual(claimed["status"], "dispatching")
            closed = self.broker.close_tool_request(
                rid, "delivery_failed", "gate failed", now=self.clock
            )
            self.assertFalse(closed["updated"])
            self.assertEqual(self.broker.get_request(rid)["status"], "dispatching")
            done = self.broker.complete_dispatch(
                rid,
                "gate_rejected",
                "gate failed",
                now=self.clock,
                owner=claimed["dispatch_owner"],
                fencing_token=claimed["dispatch_fencing_token"],
                version=claimed["version"],
            )
            self.assertTrue(done["updated"])

            legacy = self.make_pending(tweet_id="725", event_uuid="e725")
            approved = self.broker.decide(
                legacy,
                "approve",
                self.matrix_actor(),
                expected_delivery=self.expected_delivery(),
                now=self.clock,
            )
            self.assertTrue(approved["ok"])
            store = self.broker.store
            with store.transaction() as conn:
                conn.execute(
                    "UPDATE approval_requests SET status='delivery_failed', error='legacy'"
                    " WHERE profile_id=? AND request_id=?",
                    (store.profile_id, legacy),
                )
            expired = self.broker.expire_due(now=self.clock + 3600)
            self.assertIn(legacy, expired)
            self.assertEqual(self.broker.get_request(legacy)["status"], "expired")
            fresh = xbot_approval.submit_reply_request(
                tweet=_summon_tweet("725"),
                tweet_id="725",
                event_uuid="e725",
                author_username="stranger",
                text="fresh after legacy failure",
                conversation_id="725",
                trigger="poll",
                cfg={"allowlist": ["42"]},
                broker=self.broker,
                now=self.clock + 3601,
            )
            self.assertFalse(fresh.get("created"))
            self.assertEqual(fresh.get("reason"), "duplicate")

    def test_recover_startup_handles_dedupe_conflict_and_tool_gate_resolution(self):
        old = self._new_reply("726", "e726")
        self.broker.claim_delivery(old, "gw", now=self.clock)
        new = self._new_reply("727", "e727")
        store = self.broker.store
        with store.transaction() as conn:
            conn.execute(
                "UPDATE approval_dedupe SET request_id=?"
                " WHERE profile_id=? AND request_id=?",
                (new, store.profile_id, old),
            )
        recovered = self.broker.recover_startup("new-owner", now=self.clock + 5)
        self.assertEqual(recovered["requeued_delivery"], 0)
        old_row = self.broker.get_request(old)
        self.assertEqual(old_row["status"], "delivery_failed")
        self.assertIn("dedupe superseded", old_row["error"])

        tool = self._new_tool("728", "scope-728")
        self.broker.claim_delivery(tool, "gw", now=self.clock)
        self.broker.mark_tool_gate_resolved(tool, now=self.clock)
        recovered = self.broker.recover_startup("new-owner", now=self.clock + 5)
        self.assertEqual(recovered["requeued_delivery"], 0)
        tool_row = self.broker.get_request(tool)
        self.assertEqual(tool_row["status"], "delivery_failed")
        self.assertIn("restart", tool_row["error"])

    def test_approved_but_never_dispatched_expiry_allows_fresh_request(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_DISPATCH_TTL_SECONDS": "10",
                "XBOT_APPROVAL_TTL_SECONDS": "3600",
            },
        ):
            rid = self.make_pending(tweet_id="731", event_uuid="e731")
            approved = self.broker.decide(
                rid,
                "approve",
                self.matrix_actor(),
                expected_delivery=self.expected_delivery(),
                now=self.clock,
            )
            self.assertTrue(approved["ok"], approved)
            expired = self.broker.expire_due(now=self.clock + 11)
            self.assertIn(rid, expired)
            self.assertEqual(self.broker.get_request(rid)["status"], "expired")
            fresh = xbot_approval.submit_reply_request(
                tweet=_summon_tweet("731"),
                tweet_id="731",
                event_uuid="e731",
                author_username="stranger",
                text="fresh after expired approval",
                conversation_id="731",
                trigger="poll",
                cfg={"allowlist": ["42"]},
                broker=self.broker,
                now=self.clock + 12,
            )
            self.assertTrue(fresh.get("created"), fresh)
            self.assertNotEqual(fresh["request"]["request_id"], rid)

    def test_requeue_refuses_tool_requests(self):
        created = self.broker.create_request(
            "tool",
            "700",
            event_uuid="scope-700",
            author_username="alice",
            summary={"tweet_id": "700"},
            meta={"scope_key": "scope-700"},
            now=self.clock,
        )
        rid = created["request"]["request_id"]
        result = self.broker.requeue_delivery(
            rid, actor=self.cli_actor(), now=self.clock
        )
        self.assertFalse(result["ok"])
        self.assertEqual(result["outcome"], "not_eligible")
        self.assertIn("reply/like only", result["reason"])

    def test_delivery_retry_settings_defaults_and_clamps(self):
        cfg = xbot_settings.PluginConfig(profile_home=self.td).approval_cfg()
        self.assertEqual(cfg["delivery_max_attempts"], 3)
        self.assertEqual(cfg["delivery_retry_seconds"], 30)
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "99",
                "XBOT_APPROVAL_DELIVERY_RETRY_SECONDS": "0",
            },
        ):
            cfg = xbot_settings.PluginConfig(profile_home=self.td).approval_cfg()
            self.assertEqual(cfg["delivery_max_attempts"], 10)
            self.assertEqual(cfg["delivery_retry_seconds"], 1)


class RedactionCapsCliTest(ApprovalTestBase):
    def test_redaction_covers_json_basic_obfuscated_and_keylike_secrets(self):
        cases = [
            '{"access_token": "supersecret123"}',
            "Authorization: Basic dXNlcjpwYXNz",
            "token\u200b: supersecret",
            "xai-1234567890abcdef",
            "sk-1234567890abcdef",
            "AKIA1234567890ABCDEF",
            "ghp_abcdefghijklmnop",
            "AIza1234567890abcdefghijkl",
        ]
        for raw in cases:
            with self.subTest(raw=raw):
                for func in (xbot_approval.safe_error, xbot_approval.clip_untrusted):
                    cleaned = func(raw, 500)
                    self.assertIn("[redacted]", cleaned)
                    self.assertNotIn("supersecret", cleaned)
                    self.assertNotIn("dXNlcjpwYXNz", cleaned)
                    self.assertNotIn("1234567890abcdef", cleaned)
                    self.assertNotIn("AKIA1234567890ABCDEF", cleaned)

    def test_request_ids_avoid_leading_hyphen_and_cli_accepts_legacy(self):
        with patch.object(xbot_approval.secrets, "token_urlsafe", return_value="-abc123"):
            created = self.broker.create_request(
                "reply",
                "880",
                author_username="stranger",
                summary={"tweet_id": "880"},
                meta={},
                now=self.clock,
            )
        self.assertTrue(created.get("created"))
        rid = created["request"]["request_id"]
        self.assertEqual(rid, "r-abc123")
        self.assertFalse(rid.startswith("-"))

        conn = sqlite3.connect(os.path.join(self.td, "xbot.sqlite3"))
        try:
            conn.execute(
                "UPDATE approval_requests SET request_id=? WHERE request_id=?",
                ("-legacy123", rid),
            )
            conn.commit()
        finally:
            conn.close()
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            code = xbot_approval.main(
                ["--state-dir", self.td, "show", "-legacy123"]
            )
        self.assertEqual(code, 0, out.getvalue())

    def test_submit_reply_request_enforces_zero_daily_cap_and_direct_dedupe(self):
        cfg = {
            "allowlist": ["42"],
            "dry_run": False,
            "max_day": 0,
            "max_user_day": 1,
        }
        capped = xbot_approval.submit_reply_request(
            tweet=_summon_tweet("704"),
            tweet_id="704",
            author_id="42",
            author_username="stranger",
            text="hello",
            conversation_id="704",
            trigger="poll",
            cfg=cfg,
            broker=self.broker,
            profile_home=self.td,
            now=self.clock,
        )
        self.assertFalse(capped.get("created"))
        self.assertEqual(capped.get("reason"), "daily_cap")

        self._store().record_reply("705", author="stranger", reply_id="prior")
        duplicate = xbot_approval.submit_reply_request(
            tweet=_summon_tweet("705"),
            tweet_id="705",
            author_id="42",
            author_username="stranger",
            text="hello",
            conversation_id="705",
            trigger="poll",
            cfg={**cfg, "max_day": 20},
            broker=self.broker,
            profile_home=self.td,
            now=self.clock,
        )
        self.assertFalse(duplicate.get("created"))
        self.assertEqual(duplicate.get("reason"), "already_replied")

    def test_deny_allowed_when_approval_mode_off_but_approve_rejected(self):
        first = self.make_pending(tweet_id="720", event_uuid="e720")
        second = self.make_pending(tweet_id="721", event_uuid="e721")
        with patch.dict(os.environ, {"XBOT_APPROVAL_MODE": "off"}):
            rejected = self.broker.decide(
                first,
                "approve",
                self.matrix_actor(),
                expected_delivery=self.expected_delivery(),
                now=self.clock,
            )
            self.assertFalse(rejected["ok"])
            self.assertEqual(rejected["outcome"], "approval_disabled")
            denied = self.broker.decide(
                second,
                "deny",
                self.matrix_actor(),
                expected_delivery=self.expected_delivery(),
                now=self.clock,
            )
        self.assertTrue(denied["ok"], denied)
        self.assertEqual(denied["status"], "denied")
        self.assertEqual(self.broker.get_request(second)["status"], "denied")

    def test_tool_prompt_limits_above_1200_are_preserved(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_TOOL_APPROVAL_MODE": "on",
                "XBOT_TOOL_APPROVAL_MAX_ARGS_CHARS": "1800",
                "XBOT_TOOL_APPROVAL_MAX_CONTEXT_CHARS": "1800",
            },
        ):
            created = xbot_approval.submit_tool_request(
                tweet_id="730",
                scope_key="scope-730",
                tool_name="x_search",
                args_hash="a" * 64,
                args_redacted="A" * 1800,
                tool_why="test",
                tweet_text="tweet",
                conversation_context="C" * 1800,
                hermes_request_id="hermes-730",
                hermes_session_key="sess-730",
                broker=self.broker,
                profile_home=self.td,
                now=self.clock,
            )
        self.assertTrue(created.get("created"), created)
        rid = created["request"]["request_id"]
        request = self.broker.get_request(rid)
        self.assertEqual(len(request["summary"]["args_redacted"]), 1800)
        self.assertEqual(len(request["summary"]["conversation_context"]), 1800)
        prompt = xbot_approval.format_prompt(request, now=self.clock, platform="matrix")
        self.assertIn("A" * 1800, prompt)
        self.assertIn("C" * 1800, prompt)


class ActiveReplyRequestQueryTest(ApprovalTestBase):
    def test_active_reply_request_id_status_matrix(self):
        active_statuses = (
            "pending_delivery",
            "delivering",
            "pending",
            "approved",
            "dispatching",
        )
        terminal_statuses = (
            "denied",
            "expired",
            "gate_rejected",
            "dispatch_failed",
            "dispatched",
            "delivery_failed",
            "post_failed",
        )
        store = self.broker.store
        for index, status in enumerate(active_statuses + terminal_statuses):
            tweet_id = f"810{index}"
            created = self.broker.create_request(
                "reply",
                tweet_id,
                author_id="42",
                author_username="stranger",
                conversation_id=tweet_id,
                summary={"tweet_id": tweet_id},
                now=self.clock,
            )
            rid = created["request"]["request_id"]
            with store.transaction() as conn:
                conn.execute(
                    "UPDATE approval_requests SET status=?"
                    " WHERE profile_id=? AND request_id=?",
                    (status, store.profile_id, rid),
                )
            with self.subTest(status=status):
                found = self.broker.active_reply_request_id(tweet_id)
                if status in active_statuses:
                    self.assertEqual(found, rid)
                else:
                    self.assertIsNone(found)
        # Different tweet and non-reply kinds never match.
        like = self.broker.create_request(
            "like",
            "8200",
            author_id="42",
            author_username="alice",
            conversation_id="8200",
            summary={"tweet_id": "8200"},
            now=self.clock,
        )
        with store.transaction() as conn:
            conn.execute(
                "UPDATE approval_requests SET status='pending'"
                " WHERE profile_id=? AND request_id=?",
                (store.profile_id, like["request"]["request_id"]),
            )
        self.assertIsNone(self.broker.active_reply_request_id("8200"))
        self.assertIsNone(self.broker.active_reply_request_id("999999"))
        self.assertIsNone(self.broker.active_reply_request_id(""))


class EventAndWorkerApprovalCaptureTest(ApprovalTestBase):
    def _event(self):
        raw = {
            "data": {
                "event_type": "post.mention.create",
                "event_uuid": "evt-99",
                "payload": {"id": "900", "author_id": "77", "text": "hello @bot", "conversation_id": "900", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}},
                "includes": {"users": [{"id": "77", "username": "stranger"}]},
            }
        }
        return xbot_events.normalize_event(raw)

    def test_event_path_records_pending_without_llm_counters_or_post(self):
        norm = self._event()
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": False,
            "allow_urls": False,
        }
        store = self.broker.store
        with patch.object(xbot_events.xbot_worker, "generate_reply", side_effect=AssertionError("no LLM")), patch.object(
            xbot_events.xbot_worker.xbot_xapi, "post_tweet", side_effect=AssertionError("no post")
        ):
            res = xbot_events.handle_event(
                norm, cfg, store=store, bot_username="testbot"
            )
        self.assertEqual(res["reason"], "pending approval")
        self.assertTrue(res.get("approval_request_id"))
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
        requests = self.broker.list_requests()
        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0]["kind"], "reply")
        self.assertEqual(requests[0]["status"], "pending_delivery")
        # duplicate event returns the existing pending request and creates no new one
        res2 = xbot_events.handle_event(
            norm, cfg, store=store, bot_username="testbot", broker=self.broker
        )
        self.assertEqual(res2["reason"], "pending approval")
        self.assertEqual(res2["approval_request_id"], res["approval_request_id"])
        self.assertEqual(len(self.broker.list_requests()), 1)

    def test_event_allowlisted_owner_thread_duplicate_returns_pending_approval(self):
        raw = {
            "data": {
                "event_type": "post.reply.create",
                "event_uuid": "evt-901",
                "payload": {
                    "id": "901",
                    "author_id": "42",
                    "text": "hello @bot",
                    "conversation_id": "999",
                    "referenced_tweets": [{"type": "replied_to", "id": "999"}],
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                },
                "includes": {"users": [{"id": "42", "username": "alice"}]},
            }
        }
        norm = xbot_events.normalize_event(raw)
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": False,
            "allow_urls": False,
        }
        state = {
            "counts": {},
            "per_user_day": {},
            "replied_ids": [],
            "seen_event_uuids": [],
            "claims": {},
        }
        with patch.object(
            xbot_events.xbot_worker,
            "_fetch_tweet",
            return_value=({"id": "999", "author_id": "55"}, "stranger", {}),
        ), patch.object(
            xbot_events.xbot_worker,
            "generate_reply",
            side_effect=AssertionError("no direct dispatch"),
        ):
            first = xbot_events.handle_event(
                norm,
                cfg,
                store=self.broker.store,
                bot_username="testbot",
                broker=self.broker,
            )
            second = xbot_events.handle_event(
                norm,
                cfg,
                store=self.broker.store,
                bot_username="testbot",
                broker=self.broker,
            )
        self.assertEqual(first["reason"], "pending approval")
        self.assertTrue(first.get("approval_request_id"))
        self.assertEqual(second["reason"], "pending approval")
        self.assertEqual(second["approval_request_id"], first["approval_request_id"])
        requests = self.broker.list_requests()
        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0]["tweet_id"], "901")
        self.assertEqual(
            requests[0]["summary"]["approval_reason"],
            "third_party_thread_override",
        )

    def test_event_duplicate_lookup_failure_is_conservative(self):
        norm = self._event()
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": False,
            "allow_urls": False,
        }
        state = {
            "counts": {},
            "per_user_day": {},
            "replied_ids": [],
            "seen_event_uuids": [],
            "claims": {},
        }
        first = xbot_events.handle_event(
            norm,
            cfg,
            store=self.broker.store,
            bot_username="testbot",
            broker=self.broker,
        )
        self.assertEqual(first["reason"], "pending approval")
        with patch.object(
            self.broker,
            "active_reply_request_id",
            side_effect=RuntimeError("lookup failed"),
        ), self.assertLogs("plugins.platforms.xbot.events", level="WARNING") as logs:
            second = xbot_events.handle_event(
                norm,
                cfg,
                store=self.broker.store,
                bot_username="testbot",
                broker=self.broker,
            )
        self.assertEqual(second["reason"], "pending approval")
        self.assertIsNone(second.get("approval_request_id"))
        self.assertIn("active reply lookup failed", "\n".join(logs.output))

    def test_event_terminal_duplicate_returns_original_reason(self):
        created = self.broker.create_request(
            "reply",
            "900",
            event_uuid="evt-99",
            author_id="77",
            author_username="stranger",
            conversation_id="900",
            trigger="event",
            summary={
                "tweet_id": "900",
                "author_username": "stranger",
                "tweet_text": "hello @bot",
            },
            now=self.clock,
        )
        rid = created["request"]["request_id"]
        store = self.broker.store
        with store.transaction() as conn:
            conn.execute(
                "UPDATE approval_requests SET status='denied'"
                " WHERE profile_id=? AND request_id=?",
                (store.profile_id, rid),
            )
        norm = self._event()
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": False,
            "allow_urls": False,
        }
        state = {
            "counts": {},
            "per_user_day": {},
            "replied_ids": [],
            "seen_event_uuids": [],
            "claims": {},
        }
        with patch.object(
            xbot_events.xbot_worker,
            "generate_reply",
            side_effect=AssertionError("no LLM"),
        ):
            res = xbot_events.handle_event(
                norm,
                cfg,
                store=self.broker.store,
                bot_username="testbot",
                broker=self.broker,
            )
        self.assertFalse(res["handled"])
        self.assertEqual(res["reason"], "author not allowlisted")
        self.assertNotIn("approval_request_id", res)

    def test_empty_allowlist_is_hard_stop_no_request(self):
        norm = self._event()
        cfg = {"allowlist": [], "max_day": 20, "max_user_day": 1, "dry_run": False, "allow_urls": False}
        res = xbot_events.handle_event(norm, cfg, store=self.broker.store)
        self.assertFalse(res["handled"])
        self.assertEqual(res["reason"], "author not allowlisted")
        self.assertEqual(self.broker.list_requests(), [])

    def test_approval_mode_off_keeps_old_behavior(self):
        norm = self._event()
        cfg = {"allowlist": ["42"], "max_day": 20, "max_user_day": 1, "dry_run": False, "allow_urls": False}
        with patch.dict(os.environ, {"XBOT_APPROVAL_MODE": "off"}):
            res = xbot_events.handle_event(norm, cfg, store=self.broker.store)
        self.assertEqual(res["reason"], "author not allowlisted")
        self.assertEqual(self.broker.list_requests(), [])
        self.assertFalse(
            os.path.exists(os.path.join(self.td, "approvals.sqlite3"))
        )

    def test_submit_reply_request_blocks_dry_run_caps_and_state_duplicates(self):
        cfg = {
            "allowlist": ["42"],
            "dry_run": True,
            "max_day": 20,
            "max_user_day": 1,
        }
        dry = xbot_approval.submit_reply_request(
            tweet=_summon_tweet("700"),
            tweet_id="700",
            author_id="42",
            author_username="stranger",
            text="hello",
            conversation_id="700",
            trigger="poll",
            cfg=cfg,
            broker=self.broker,
            profile_home=self.td,
            now=self.clock,
        )
        self.assertFalse(dry.get("created"))
        self.assertEqual(dry.get("reason"), "dry_run")
        self.assertEqual(self.broker.list_requests(), [])

        cfg = dict(cfg, dry_run=False)
        self._set_usage("reply", "", 20)
        daily = xbot_approval.submit_reply_request(
            tweet=_summon_tweet("701"),
            tweet_id="701",
            author_id="42",
            author_username="stranger",
            text="hello",
            conversation_id="701",
            trigger="poll",
            cfg=cfg,
            broker=self.broker,
            profile_home=self.td,
            now=self.clock,
        )
        self.assertFalse(daily.get("created"))
        self.assertEqual(daily.get("reason"), "daily_cap")

        self._set_usage("reply", "", 0)
        self._set_usage("reply", "42", 1)
        per_user = xbot_approval.submit_reply_request(
            tweet=_summon_tweet("702"),
            tweet_id="702",
            author_id="42",
            author_username="stranger",
            text="hello",
            conversation_id="702",
            trigger="poll",
            cfg=cfg,
            broker=self.broker,
            profile_home=self.td,
            now=self.clock,
        )
        self.assertFalse(per_user.get("created"))
        self.assertEqual(per_user.get("reason"), "per_user_cap")

        self._set_usage("reply", "42", 0)
        self._store().record_reply("703", author="stranger", reply_id="prior")
        duplicate = xbot_approval.submit_reply_request(
            tweet=_summon_tweet("703"),
            tweet_id="703",
            author_id="42",
            author_username="stranger",
            text="hello",
            conversation_id="703",
            trigger="poll",
            cfg=cfg,
            broker=self.broker,
            profile_home=self.td,
            now=self.clock,
        )
        self.assertFalse(duplicate.get("created"))
        self.assertEqual(duplicate.get("reason"), "already_replied")
        self.assertEqual(self.broker.list_requests(), [])

    def test_submit_reply_request_rejects_self_by_id_or_username(self):
        cfg = {"allowlist": ["42"], "dry_run": False, "max_day": 20, "max_user_day": 1}
        with patch.dict(os.environ, {"XBOT_BOT_USERNAME": "", "XBOT_USER_ID": "999"}):
            by_id = xbot_approval.submit_reply_request(
                tweet=_summon_tweet("710"),
                tweet_id="710",
                author_id="999",
                author_username="renamed_bot",
                text="hi",
                conversation_id="710",
                trigger="poll",
                cfg=cfg,
                broker=self.broker,
                profile_home=self.td,
                now=self.clock,
            )
        self.assertFalse(by_id.get("created"))
        self.assertEqual(by_id.get("reason"), "self_mention")
        with patch.dict(os.environ, {"XBOT_BOT_USERNAME": "testbot", "XBOT_USER_ID": ""}):
            by_name = xbot_approval.submit_reply_request(
                tweet=_summon_tweet("711"),
                tweet_id="711",
                author_id="43",
                author_username="TestBot",
                text="hi",
                conversation_id="711",
                trigger="poll",
                cfg=cfg,
                broker=self.broker,
                profile_home=self.td,
                now=self.clock,
            )
        self.assertFalse(by_name.get("created"))
        self.assertEqual(by_name.get("reason"), "self_mention")
        self.assertEqual(self.broker.list_requests(), [])

    def test_worker_uses_plugin_settings_and_profile_home(self):
        cfg = {
            "dry_run": False,
            "allowlist": ["42"],
            "allow_originals": False,
            "max_run": 3,
            "max_day": 20,
            "max_user_day": 1,
            "originals_daily": 20,
            "original_min_interval": 3600,
            "allow_urls": False,
            "parent_depth": 3,
            "max_images": 4,
            "video_frames": 3,
        }
        data = {
            "data": [{"id": "902", "author_id": "79", "text": "hi @bot", "conversation_id": "902", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}],
            "includes": {"users": [{"id": "79", "username": "stranger"}]},
        }
        saved = {
            key: os.environ.pop(key)
            for key in ("XBOT_APPROVAL_MODE", "XBOT_STATE_DIR")
            if key in os.environ
        }
        try:
            with tempfile.TemporaryDirectory() as other, patch.dict(
                os.environ, {"HERMES_HOME": other}, clear=False
            ), patch.object(xbot_worker, "load_config", return_value=cfg), patch.object(
                xbot_worker.xbot_xapi, "credentials_present", return_value=True
            ), patch.dict(os.environ, {"XBOT_USER_ID": "999"}), patch.object(
                xbot_worker.xbot_xapi, "get_mentions", return_value=_mention_page(data)
            ):
                report = xbot_worker.run_once(
                    settings={"approval_mode": "on"}, profile_home=other
                )
                self.assertEqual(report["skipped"], 1)
                requests = xbot_approval.ApprovalBroker(profile_home=other).list_requests()
                self.assertEqual(len(requests), 1)
                self.assertEqual(requests[0]["tweet_id"], "902")
        finally:
            os.environ.update(saved)

    def test_event_path_threads_settings_and_profile_home(self):
        norm = self._event()
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": False,
            "allow_urls": False,
        }
        saved = {
            key: os.environ.pop(key)
            for key in ("XBOT_APPROVAL_MODE", "XBOT_STATE_DIR")
            if key in os.environ
        }
        try:
            with tempfile.TemporaryDirectory() as other, patch.dict(
                os.environ, {"HERMES_HOME": other}, clear=False
            ):
                res = xbot_events.handle_event(
                    norm,
                    cfg,
                    bot_username="testbot",
                    settings={"approval_mode": "on"},
                    profile_home=other,
                )
                self.assertEqual(res["reason"], "pending approval")
                requests = xbot_approval.ApprovalBroker(profile_home=other).list_requests()
                self.assertEqual(len(requests), 1)
                self.assertEqual(requests[0]["tweet_id"], "900")
        finally:
            os.environ.update(saved)

    def test_worker_bot_rooted_non_allowlisted_request_has_no_override_scope(self):
        cfg = {
            "dry_run": False,
            "allowlist": ["42"],
            "allow_originals": False,
            "max_run": 3,
            "max_day": 20,
            "max_user_day": 1,
            "originals_daily": 20,
            "original_min_interval": 3600,
            "allow_urls": False,
            "parent_depth": 3,
            "max_images": 4,
            "video_frames": 3,
        }
        data = {
            "data": [
                {
                    "id": "904",
                    "author_id": "78",
                    "text": "hi @bot",
                    "conversation_id": "500",
                    "referenced_tweets": [{"type": "replied_to", "id": "500"}],
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                }
            ],
            "includes": {"users": [{"id": "78", "username": "stranger"}]},
        }
        state = {
            "since_id": None,
            "counts": {},
            "per_user_day": {},
            "replied_ids": [],
            "seen_event_uuids": [],
            "claims": {},
        }
        with patch.object(xbot_worker, "load_config", return_value=cfg), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.dict(
            os.environ, {"XBOT_USER_ID": "999", "XBOT_BOT_USERNAME": "testbot"}
        ), patch.object(
            xbot_worker.xbot_xapi, "get_mentions", return_value=_mention_page(data)
        ), patch.object(
            xbot_worker,
            "_fetch_tweet",
            return_value=({"id": "500", "author_id": "999"}, "testbot", {}),
        ), patch.object(
            xbot_worker, "generate_reply", side_effect=AssertionError("no LLM")
        ):
            report = xbot_worker.run_once(
                settings={"approval_mode": "on"}, profile_home=self.td
            )
        self.assertEqual(report["skipped"], 1)
        requests = self.broker.list_requests()
        self.assertEqual(len(requests), 1)
        self.assertEqual(
            requests[0]["summary"].get("approval_reason"),
            "non_allowlisted_mention",
        )
        self.assertIsNone(requests[0]["summary"].get("override_scope"))

    def test_webhook_receiver_is_stateless_no_inline_worker_helper(self):
        # The receiver only validates transport/signature/envelope and enqueues
        # durably; settings/LLM/X handling lives in the queue consumer.
        self.assertFalse(hasattr(xbot_webhook, "_process"))
        self.assertFalse(hasattr(xbot_webhook, "xbot_worker"))
        self.assertFalse(hasattr(xbot_worker, "process_webhook_event"))

    def test_worker_records_pending_without_llm_or_counters(self):
        cfg = {
            "dry_run": False,
            "allowlist": ["42"],
            "allow_originals": False,
            "max_run": 3,
            "max_day": 20,
            "max_user_day": 1,
            "originals_daily": 20,
            "original_min_interval": 3600,
            "allow_urls": False,
            "parent_depth": 3,
            "max_images": 4,
            "video_frames": 3,
        }
        data = {
            "data": [{"id": "901", "author_id": "78", "text": "hi @bot", "conversation_id": "901", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}],
            "includes": {"users": [{"id": "78", "username": "stranger"}]},
        }
        with patch.object(xbot_worker, "load_config", return_value=cfg), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.dict(os.environ, {"XBOT_USER_ID": "999"}), patch.object(
            xbot_worker.xbot_xapi, "get_mentions", return_value=_mention_page(data)
        ), patch.object(xbot_worker, "generate_reply", side_effect=AssertionError("no LLM")), patch.object(
            xbot_worker,
            "owner_thread_check",
            return_value=(False, "third-party conversation root"),
        ):
            report = xbot_worker.run_once()
        self.assertEqual(report["skipped"], 1)
        store = self._store()
        with store.read() as conn:
            self.assertEqual(
                conn.execute(
                    "SELECT COUNT(*) FROM usage_counters WHERE profile_id=?",
                    (store.profile_id,),
                ).fetchone()[0],
                0,
            )
        requests = self.broker.list_requests()
        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0]["trigger"], "worker")
        self.assertEqual(
            requests[0]["summary"].get("approval_reason"),
            "third_party_thread_override",
        )


class SecretScanTest(unittest.TestCase):
    def test_zwj_obfuscated_secrets_detected_and_emoji_zwj_allowed(self):
        for value in (
            "to\u200dken: abc123456",
            "sk-\u200dabcdefghijklmnop",
            "api\u200d_key=abcdef123456",
            "Bearer\u200d abcdefghijklmnopqrstuvwxyz",
            "xai_\u200dkey: abcdef123456",
            "xai_key: abcdef123456",
            "cookie: abcdef123456",
            "coo\u200dkie: abcdef123456",
            "-----BEGIN PRIVATE KEY-----",
        ):
            with self.subTest(value=value):
                self.assertTrue(xbot_approval.contains_secret_like(value))
        self.assertFalse(
            xbot_approval.contains_secret_like("👨‍👩‍👧‍👦 automated reply")
        )
        self.assertEqual(
            xbot_approval.redact_secrets("-----BEGIN PRIVATE KEY-----"),
            "[redacted]",
        )

    def test_emoji_variation_selectors_allowed_in_prompt_text(self):
        self.assertFalse(
            xbot_approval._has_prompt_control(
                "Love it ❤️ ⚠️ 1️⃣ ☺︎"
            )
        )
        for value in (
            "\ufe0f",
            "variation\ufe0f text",
            "pass\ufe0fword",
            "x\ufe0ey",
        ):
            with self.subTest(value=value):
                self.assertTrue(xbot_approval._has_prompt_control(value))

    def test_fullwidth_prefix_boundaries_agree_screen_and_redact(self):
        cases = (
            ("ａtoken: abcdef123456", "abcdef123456"),
            ("ｘpassword: abcdef123456", "abcdef123456"),
            ("ａsk-abcdefghijklmnop", "abcdefghijklmnop"),
            ("ｔｏｋｅｎ：abcdef123456", "abcdef123456"),
            ("a\u200dtoken: abcdef123456", "abcdef123456"),
            ("a\u200dsk-abcdefghijklmnop", "abcdefghijklmnop"),
            ("a\u0301token: abcdef123456", "abcdef123456"),
        )
        for value, secret in cases:
            with self.subTest(value=value):
                self.assertTrue(xbot_approval.contains_secret_like(value))
                redacted = xbot_approval.redact_secrets(value)
                clipped = xbot_approval.clip_untrusted(value, 500)
                safe = xbot_approval.safe_error(value, 500)
                for cleaned in (redacted, clipped, safe):
                    self.assertNotIn(secret, cleaned)
                    self.assertIn("[redacted]", cleaned)

    def test_redaction_matches_normalized_secret_scan(self):
        cases = (
            ("pass\u0301word: abcdef123456", "abcdef123456"),
            ("to\u0301ken: abcdef123456", "abcdef123456"),
            ("ｐａｓｓｗｏｒｄ：abcdef123456", "abcdef123456"),
            ("ｔｏ\u0301ｋｅｎ=abcdef123456", "abcdef123456"),
            ("ｓｋ-abcdefghijklmnop", "abcdefghijklmnop"),
        )
        for value, secret in cases:
            with self.subTest(value=value):
                self.assertTrue(xbot_approval.contains_secret_like(value))
                redacted = xbot_approval.redact_secrets(value)
                self.assertNotIn(secret, redacted)
                self.assertIn("[redacted]", redacted)
                self.assertNotIn(
                    secret, xbot_approval.safe_error(value)
                )

    def test_default_ignorable_obfuscated_secrets_detected_and_redacted(self):
        for mark in ("\u034f", "\ufe0f", "\U000E0100"):
            with self.subTest(mark=hex(ord(mark))):
                for value in (
                    "pass" + mark + "word: abcdef123456",
                    "to" + mark + "ken: abc123456",
                    "sk-" + mark + "abcdefghijklmnop",
                    "Bearer" + mark + " abcdefghijklmnopqrstuvwxyz",
                    "xai_" + mark + "key: abcdef123456",
                    "-----BEGI" + mark + "N PRIVATE KEY-----",
                ):
                    with self.subTest(value=value[:16]):
                        self.assertTrue(
                            xbot_approval.contains_secret_like(value)
                        )
                redacted = xbot_approval.redact_secrets(
                    "pass" + mark + "word: abcdef123456"
                )
                self.assertNotIn("abcdef123456", redacted)
                self.assertIn("[redacted]", redacted)


if __name__ == "__main__":
    unittest.main()
