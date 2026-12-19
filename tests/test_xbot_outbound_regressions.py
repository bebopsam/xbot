"""Regression tests for issue #31 review findings (outbound recovery, gates, proof, auditing)."""
from __future__ import annotations

import asyncio
import contextlib
import io
import json
import os
import sqlite3
import sys
import tempfile
import threading
import time
import types
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_approval
import xbot_approval_gateway
import xbot_dispatch
import xbot_operator_reply
import xbot_outbound
import xbot_rate_limit
import xbot_reactions
import xbot_settings
import xbot_store
import xbot_worker
import xbot_xapi


def _iso(ts):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(int(ts)))


def _base_env(td):
    return {
        "XBOT_STATE_DIR": td,
        "HERMES_HOME": td,
        "XBOT_APPROVAL_MODE": "on",
        "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
        "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
        "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
        "XBOT_APPROVAL_TELEGRAM_USER_ID": "",
        "XBOT_APPROVAL_CLI_UID": "",
        "XBOT_APPROVAL_TTL_SECONDS": "3600",
        "XBOT_APPROVAL_DISPATCH_TTL_SECONDS": "300",
        "XBOT_APPROVAL_MAX_PENDING": "50",
        "XBOT_APPROVAL_AUDIT_MAX": "100",
        "XBOT_BOT_USERNAME": "testbot",
        "XBOT_USER_ID": "999",
        "XBOT_DRY_RUN": "0",
        "XBOT_ALLOWLIST": "42",
        "XBOT_MAX_DAILY_REPLIES": "20",
        "XBOT_MAX_REPLIES_PER_USER_DAY": "5",
        "XBOT_ALLOW_OPERATOR_REPLIES": "1",
        "XBOT_OPERATOR_REPLY_COOLDOWN_SECONDS": "0",
        "XBOT_LIKE_MODE": "propose",
        "XBOT_ALLOW_LIKES": "1",
        "XBOT_LIKE_ALLOWED_AUTHORS": "alice,bob",
        "XBOT_LIKE_ALLOWED_TOPICS": "benchmark,release",
        "XBOT_LIKE_OPTOUT_AUTHORS": "",
        "XBOT_LIKE_OPTOUT_TWEET_IDS": "",
        "XBOT_LIKE_CONFIDENCE_THRESHOLD": "",
        "XBOT_LIKE_RISK_THRESHOLD": "",
        "XBOT_LIKE_MAX_PER_RUN": "1",
        "XBOT_LIKE_MAX_DAILY": "10",
        "XBOT_LIKE_MAX_PER_USER_DAY": "1",
        "XBOT_LIKE_COOLDOWN_SECONDS": "0",
        "XBOT_LIKE_UNDO_WINDOW_SECONDS": "86400",
        "XBOT_LIKE_AUDIT_MAX": "50",
        "XBOT_OUTBOUND_RECONCILE_MAX_ACTIONS": "5",
        "XBOT_OUTBOUND_RECONCILE_MAX_PAGES": "5",
        "XBOT_OUTBOUND_RECONCILE_BASE_BACKOFF_SECONDS": "60",
        "XBOT_OUTBOUND_RECONCILE_MAX_BACKOFF_SECONDS": "3600",
    }


def _tweet_payload(tweet_id="777", author="alice", author_id="42", text="A great benchmark release", conversation_id=None):
    return {
        "data": {
            "id": str(tweet_id),
            "author_id": str(author_id),
            "text": text,
            "conversation_id": str(conversation_id or tweet_id),
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        },
        "includes": {"users": [{"id": str(author_id), "username": author}]},
    }


def _like_candidate(tweet_id="777"):
    return {
        "tweet_id": str(tweet_id),
        "decision": "like",
        "confidence": 0.9,
        "reason_code": "insight",
        "reason": "solid",
    }


class OutboundRegressionBase(unittest.TestCase):

    def _summoned_fetch(self, tweet_id):
        tid = str(tweet_id)
        return (
            {
                "id": tid,
                "author_id": "42",
                "conversation_id": tid,
                "text": "@testbot hi",
                "entities": {
                    "mentions": [{"id": "999", "username": "testbot"}]
                },
            },
            "alice",
            {},
        )

    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self.clock = 1700000000
        self._env = patch.dict(os.environ, _base_env(self.td), clear=False)
        self._env.start()
        (Path(self.td) / ".env").write_text(
            "XBOT_ALLOW_LIKES=1\nXBOT_DRY_RUN=0\n", encoding="utf-8"
        )
        self.broker = xbot_approval.ApprovalBroker(
            state_dir=self.td, now=lambda: self.clock
        )

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def ledger(self):
        return xbot_outbound.OutboundLedger(
            state_dir=self.td, now=lambda: self.clock, settings={"profile_home": self.td}
        )

    def _deliver_and_decide(self, rid, action="approve"):
        msg = f"$m-{rid}"
        self.assertIsNotNone(self.broker.claim_delivery(rid, "test", now=self.clock))
        attached = self.broker.attach_deliveries(
            rid,
            [
                {
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": msg,
                    "status": "sent",
                }
            ],
            now=self.clock,
        )
        self.assertEqual(attached["status"], "pending")
        result = self.broker.decide(
            rid,
            action,
            {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
            expected_delivery={
                "platform": "matrix",
                "chat_id": "!room:s",
                "message_id": msg,
            },
            now=self.clock,
        )
        self.assertTrue(result.get("ok"), result)

    def approved_reply_request(self, tweet_id="111", author_id="42", author_username="alice"):
        cfg = xbot_worker.load_config(profile_home=self.td)
        generation = int(cfg.get("allowlist_generation") or 0)
        created = self.broker.create_request(
            "reply",
            tweet_id,
            event_uuid=f"evt-{tweet_id}",
            author_id=author_id,
            author_username=author_username,
            conversation_id=tweet_id,
            trigger="poll",
            summary={"tweet_id": tweet_id, "author_username": author_username, "tweet_text": "hi"},
            now=self.clock,
            allowlist_generation=generation,
        )
        rid = created["request"]["request_id"]
        self._deliver_and_decide(rid)
        return rid

    def approved_like_request(self, tweet_id="777", author_id="42", author_username="alice", text="A great benchmark release"):
        created = self.broker.create_request(
            "like",
            tweet_id,
            event_uuid="",
            author_id=author_id,
            author_username=author_username,
            conversation_id=tweet_id,
            trigger="xbot_like",
            summary={
                "tweet_id": tweet_id,
                "author_username": author_username,
                "tweet_text": xbot_approval.clip_untrusted(text, 400),
                "proposal": _like_candidate(tweet_id),
            },
            meta={
                "candidate": _like_candidate(tweet_id),
                "author_id": author_id,
                "author_username": author_username,
                "tweet_id": tweet_id,
            },
            now=self.clock,
        )
        rid = created["request"]["request_id"]
        self._deliver_and_decide(rid)
        return rid

    def make_reply_action(self, rid, tweet_id="111", text="Exact final reply.", account_id="999"):
        action = self.ledger().create_action(
            action_kind="mention_reply",
            action_source="approval",
            request_id=rid,
            account_id=account_id,
            claim_key=f"reply:{rid}:{tweet_id}",
            target_tweet_id=tweet_id,
            author_id="42",
            author_username="alice",
            conversation_id=tweet_id,
            scope={
                "kind": "outbound",
                "account_id": account_id,
                "target_tweet_id": tweet_id,
                "author_id": "42",
                "author_username": "alice",
                "conversation_id": tweet_id,
            },
            args={"text": text, "tweet_id": tweet_id},
            now=self.clock,
        )
        return self.ledger(), action

    def claim_and_bind(self, ledger, action, owner="owner-a", text=None):
        claimed = ledger.claim_dispatch(action["action_id"], owner, now=self.clock)
        self.assertIsNotNone(claimed)
        bound = ledger.bind_args_and_begin_write(
            action["action_id"],
            owner,
            claimed["lease_fencing_token"],
            claimed["version"],
            scope=action["scope"],
            args=action["args"],
            account_id=action["account_id"],
            gate_revalidator=lambda _a: True,
            now=self.clock,
        )
        self.assertIsNotNone(bound)
        self.assertEqual(bound["state"], "dispatching")
        return claimed, bound


class GatewayRecoveryTest(OutboundRegressionBase):
    def _runtime(self):
        runtime = xbot_approval_gateway.ApprovalGatewayRuntime(
            profile_home=self.td, settings={}
        )
        runtime.broker = self.broker
        return runtime

    def test_quick_restart_keeps_dispatching_until_lease_expiry_then_unknown_reconciles_posted(self):
        rid = self.approved_reply_request("701")
        ledger, action = self.make_reply_action(rid, "701")
        claimed = ledger.claim_dispatch(action["action_id"], "gw-owner", now=self.clock)
        bound = ledger.bind_args_and_begin_write(
            action["action_id"],
            "gw-owner",
            claimed["lease_fencing_token"],
            claimed["version"],
            scope=action["scope"],
            args=action["args"],
            account_id="999",
            gate_revalidator=lambda _a: True,
            now=self.clock,
        )
        self.assertIsNotNone(bound)
        write_ts = self.clock
        # Quick restart before lease expiry: neither outbound recovery nor broker
        # restart recovery may terminalize the active dispatching action.
        self.clock += 10
        self.assertEqual(ledger.recover_expired(now=self.clock), [])
        recovered = self.broker.recover_startup("gw-owner", now=self.clock)
        self.assertEqual(recovered["interrupted_dispatch"], 0)
        self.assertEqual(self.broker.get_request(rid)["status"], "dispatching")
        self.assertEqual(ledger.get_action(action["action_id"])["state"], "dispatching")
        # Advance past the dispatch lease; gateway loop recovers to unknown and
        # resolves from complete read evidence without writing X.
        self.clock = write_ts + 500
        runtime = self._runtime()
        exact = {
            "id": "9001",
            "author_id": "999",
            "text": "Exact final reply.",
            "conversation_id": "701",
            "created_at": _iso(write_ts + 5),
            "referenced_tweets": [{"type": "replied_to", "id": "701"}],
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        with patch.object(
            xbot_xapi,
            "get_user_tweets_page",
            return_value={"data": [exact], "meta": {"result_count": 1}},
        ) as read, patch.object(
            xbot_xapi, "post_tweet", side_effect=AssertionError("no public write")
        ), patch.object(xbot_api := xbot_xapi, "like_tweet", side_effect=AssertionError("no write")):
            summary = asyncio.run(runtime.process_once(now=self.clock))
        self.assertEqual(read.call_count, 1)
        self.assertTrue(summary["recovered_outbound"])
        stored = runtime.outbound.get_action(action["action_id"])
        self.assertEqual(stored["state"], "posted")
        self.assertEqual(str(stored["post_id"]), "9001")
        self.assertEqual(self.broker.get_request(rid)["status"], "dispatched")

    def test_gateway_blank_account_resolves_like_end_to_end(self):
        rid = self.approved_like_request("777")
        runtime = self._runtime()
        with patch.dict(os.environ, {"XBOT_USER_ID": ""}), patch.object(
            xbot_xapi, "whoami", return_value={"data": {"id": "999"}}
        ) as whoami, patch.object(
            xbot_xapi,
            "get_tweet",
            return_value=_tweet_payload("777"),
        ), patch.object(
            xbot_xapi, "like_tweet", return_value={"data": {"liking": True}}
        ) as like:
            summary = asyncio.run(runtime.process_once(now=self.clock))
        whoami.assert_called()
        like.assert_called_once_with("999", "777")
        self.assertEqual(summary["dispatched"], [{"request_id": rid, "status": "dispatched"}])
        self.assertEqual(self.broker.get_request(rid)["status"], "dispatched")
        actions = runtime.outbound.list_actions(request_id=rid)
        self.assertEqual(len(actions), 1)
        self.assertEqual(actions[0]["account_id"], "999")
        self.assertEqual(actions[0]["state"], "posted")
        self.assertEqual(
            xbot_reactions.ReactionLedger(profile_home=self.td).get_claim("777")["status"],
            "posted",
        )

    def test_gateway_exception_after_write_start_stays_unknown(self):
        rid = self.approved_like_request("778")
        runtime = self._runtime()
        outbound = runtime.outbound

        def execute_after_bind(request, **_kwargs):
            action = outbound.list_actions(request_id=rid)[0]
            current = outbound.get_action(action["action_id"])
            bound = outbound.bind_args_and_begin_write(
                action["action_id"],
                current["lease_owner"],
                current["lease_fencing_token"],
                current["version"],
                scope=action["scope"],
                args=action["args"],
                account_id="999",
                gate_revalidator=lambda _a: True,
                now=self.clock,
            )
            self.assertIsNotNone(bound)
            raise RuntimeError("post-write adapter exception")

        with patch("xbot_reactions.execute_approved_like", side_effect=execute_after_bind):
            summary = asyncio.run(runtime.process_once(now=self.clock))
        self.assertEqual(summary["dispatched"], [{"request_id": rid, "status": "unknown"}])
        action = outbound.list_actions(request_id=rid)[0]
        self.assertEqual(action["state"], "unknown")
        self.assertEqual(self.broker.get_request(rid)["status"], "unknown")


class DirectPathEndToEndTest(OutboundRegressionBase):
    def test_operator_reply_blank_account_end_to_end(self):
        tweets = {
            "100": (
                {
                    "id": "100",
                    "author_id": "42",
                    "conversation_id": "100",
                    "text": "operator tweet",
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                },
                "alice",
                {},
            )
        }

        def fetch(tweet_id):
            return tweets[str(tweet_id)]

        with patch.dict(os.environ, {"XBOT_USER_ID": ""}), patch.object(
            xbot_xapi, "whoami", return_value={"data": {"id": "999"}}
        ), patch("xbot_worker._fetch_tweet", side_effect=fetch):
            requested = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "100", "text": "exact operator text"},
                profile_home=self.td,
                now=self.clock,
            )
            self.assertTrue(requested.get("ok"), requested)
            rid = requested["request_id"]
            self._deliver_and_decide(rid)
            claimed = self.broker.claim_dispatch(rid, "gw-owner", now=self.clock)
            self.assertIsNotNone(claimed)
            with patch("xbot_worker._fetch_tweet", side_effect=fetch), patch.object(
                xbot_xapi, "post_tweet", return_value={"data": {"id": "900"}}
            ) as post:
                executed = xbot_operator_reply.execute_approved_reply(
                    claimed, profile_home=self.td, now=self.clock
                )
        self.assertEqual(executed["status"], "dispatched", executed)
        post.assert_called_once_with("exact operator text", reply_to="100")
        actions = self.ledger().list_actions(request_id=rid)
        self.assertEqual(actions[0]["account_id"], "999")
        self.assertEqual(actions[0]["state"], "posted")
        self.assertEqual(actions[0]["args"]["text"], "exact operator text")
        self.assertEqual(self.broker.get_request(rid)["status"], "dispatched")

    def test_operator_prewrite_gate_change_after_initial_validation_rejects_zero_writes(self):
        tweets = {
            "100": (
                {
                    "id": "100",
                    "author_id": "42",
                    "conversation_id": "100",
                    "text": "operator tweet",
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                },
                "alice",
                {},
            )
        }

        def fetch(tweet_id):
            return tweets[str(tweet_id)]

        with patch("xbot_worker._fetch_tweet", side_effect=fetch):
            requested = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "100", "text": "exact text"},
                profile_home=self.td,
                now=self.clock,
            )
        rid = requested["request_id"]
        self._deliver_and_decide(rid)
        claimed = self.broker.claim_dispatch(rid, "gw-owner", now=self.clock)
        cfg1 = xbot_worker.load_config(profile_home=self.td)
        cfg_changed = dict(cfg1, allowlist=[], allowlist_ids=[])
        with patch("xbot_worker._fetch_tweet", side_effect=fetch), patch(
            "xbot_worker.load_config", side_effect=[cfg1, cfg_changed]
        ), patch.object(xbot_xapi, "post_tweet") as post:
            executed = xbot_operator_reply.execute_approved_reply(
                claimed, profile_home=self.td, now=self.clock
            )
        self.assertEqual(executed["status"], "gate_rejected", executed)
        self.assertIn("allowlist", executed["error"])
        post.assert_not_called()
        action = self.ledger().list_actions(request_id=rid)[0]
        self.assertEqual(action["state"], "gate_rejected")
        self.assertEqual(self.broker.get_request(rid)["status"], "gate_rejected")
        self.assertIsNotNone(self.broker.get_request(rid).get("terminal_at"))

    def test_like_prewrite_gate_change_and_audit_bounded(self):
        rid = self.approved_like_request("780")
        claimed = self.broker.claim_dispatch(rid, "gw", now=self.clock)
        payloads = [
            _tweet_payload("780"),
            _tweet_payload("780", author="bob", author_id="43"),
        ]
        with patch.object(
            xbot_xapi, "get_tweet", side_effect=payloads
        ), patch.object(xbot_xapi, "like_tweet") as like:
            final = xbot_reactions.execute_approved_like(
                claimed, profile_home=self.td, now=self.clock
            )
        self.assertEqual(final["status"], "gate_rejected", final)
        like.assert_not_called()
        action = self.ledger().list_actions(request_id=rid)[0]
        self.assertEqual(action["state"], "gate_rejected")
        self.assertEqual(self.broker.get_request(rid)["status"], "gate_rejected")
        claim = xbot_reactions.ReactionLedger(profile_home=self.td).get_claim("780")
        self.assertEqual(claim["status"], "failed")
        self.assertEqual(
            xbot_store.open_store(profile_home=self.td).usage_count(
                "like", "", xbot_store._utc_day(self.clock)
            ),
            0,
        )

    def test_undo_prewrite_gate_and_audit_once_bounded(self):
        with patch.dict(os.environ, {"XBOT_LIKE_AUDIT_MAX": "1"}):
            rid = self.approved_like_request("781")
            claimed = self.broker.claim_dispatch(rid, "gw", now=self.clock)
            with patch.object(
                xbot_xapi, "get_tweet", return_value=_tweet_payload("781")
            ), patch.object(
                xbot_xapi, "like_tweet", return_value={"data": {"liking": True}}
            ):
                final = xbot_reactions.execute_approved_like(
                    claimed, profile_home=self.td, now=self.clock
                )
            self.assertEqual(final["status"], "dispatched", final)
            conn = sqlite3.connect(os.path.join(self.td, "xbot.sqlite3"))
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT action, status FROM reaction_audit ORDER BY id ASC"
            ).fetchall()
            conn.close()
            self.assertEqual(len(rows), 1)
            self.assertEqual((rows[0]["action"], rows[0]["status"]), ("posted", "posted"))
            # Gate change after initial undo checks rejects with zero DELETE calls.
            original_allow = xbot_reactions._allow_likes_effective
            calls = {"n": 0}

            def flip(config):
                calls["n"] += 1
                return original_allow(config) if calls["n"] == 1 else False

            with patch.object(
                xbot_reactions, "_allow_likes_effective", side_effect=flip
            ), patch.object(xbot_xapi, "unlike_tweet") as unlike:
                blocked = xbot_reactions.undo_like(
                    "781", profile_home=self.td, now=self.clock + 10
                )
            self.assertNotEqual(blocked.get("status"), "undone")
            self.assertEqual(blocked.get("reason"), "allow_likes_disabled")
            unlike.assert_not_called()
            self.assertEqual(
                xbot_reactions.ReactionLedger(profile_home=self.td)
                .get_claim("781")["status"],
                "posted",
            )
            # Successful undo emits one bounded undone audit row (no duplicate).
            with patch.object(
                xbot_xapi,
                "unlike_tweet",
                return_value={"data": {"liked": False}},
            ):
                undone = xbot_reactions.undo_like(
                    "781", profile_home=self.td, now=self.clock + 20
                )
            self.assertEqual(undone["status"], "undone", undone)
            conn = sqlite3.connect(os.path.join(self.td, "xbot.sqlite3"))
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT action, status FROM reaction_audit ORDER BY id ASC"
            ).fetchall()
            conn.close()
            self.assertEqual(len(rows), 1)
            self.assertEqual((rows[0]["action"], rows[0]["status"]), ("undone", "undone"))
            action = self.ledger().list_actions()[-1]
            self.assertEqual(action["state"], "posted")

    def test_like_known_failure_releases_prewrite_and_keeps_postwrite_definite(self):
        # Pre-write bind rejection (gate) releases reservation/counters.
        rid = self.approved_like_request("782")
        claimed = self.broker.claim_dispatch(rid, "gw", now=self.clock)
        with patch.object(
            xbot_xapi, "get_tweet", return_value=_tweet_payload("782")
        ), patch.object(
            xbot_xapi,
            "like_tweet",
            side_effect=xbot_xapi.XApiError("HTTP 403", status=403),
        ) as like:
            final = xbot_reactions.execute_approved_like(
                claimed, profile_home=self.td, now=self.clock
            )
        self.assertEqual(final["status"], "post_failed", final)
        like.assert_called_once()
        claim = xbot_reactions.ReactionLedger(profile_home=self.td).get_claim("782")
        self.assertEqual(claim["status"], "failed")
        day = xbot_store._utc_day(self.clock)
        store = xbot_store.open_store(profile_home=self.td)
        self.assertEqual(store.usage_count("like", "", day), 1)
        conn = sqlite3.connect(os.path.join(self.td, "xbot.sqlite3"))
        audits = conn.execute(
            "SELECT action, status FROM reaction_audit WHERE tweet_id='782' ORDER BY id ASC"
        ).fetchall()
        conn.close()
        self.assertEqual(audits[-1], ("failed", "failed"))
        self.assertEqual(sum(1 for a in audits if a[0] == "failed"), 1)


class OutboundCoreRegressionTest(OutboundRegressionBase):
    def test_prewrite_recovery_releases_operator_and_like_reservations(self):
        # Operator reply reservation.
        rid = self.approved_reply_request("801")
        store = xbot_store.open_store(profile_home=self.td)
        self.assertEqual(
            store.claim_operator_reply(
                "801",
                author="alice",
                author_id="42",
                request_id=rid,
                max_day=10,
                max_user_day=10,
                cooldown_seconds=3600,
                now=self.clock,
                allowlist_generation=store.get_allowlist_generation(),
            ),
            "",
        )
        ledger = self.ledger()
        action = ledger.create_action(
            action_kind="operator_reply",
            action_source="approval",
            request_id=rid,
            account_id="999",
            claim_key=f"operator_reply:{rid}:801",
            target_tweet_id="801",
            author_id="42",
            author_username="alice",
            conversation_id="801",
            scope={
                "kind": "outbound",
                "account_id": "999",
                "target_tweet_id": "801",
                "author_id": "42",
                "author_username": "alice",
                "conversation_id": "801",
            },
            args={"text": "Exact text", "tweet_id": "801"},
            now=self.clock,
        )
        self.assertIsNotNone(
            ledger.claim_dispatch(action["action_id"], "owner-a", now=self.clock)
        )
        self.clock += 500
        recovered = ledger.recover_expired(now=self.clock)
        self.assertEqual(recovered[0]["state"], "failed")
        claim = store.get_reply_claim("801")
        self.assertEqual(claim["status"], "failed")
        self.assertEqual(int(claim["counted"]), 0)
        day = xbot_store._utc_day(self.clock)
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "alice", day), 0)
        self.assertEqual(self.broker.get_request(rid)["status"], "dispatch_failed")

        # Like reservation.
        rid_like = self.approved_like_request("802")
        like_ledger = xbot_reactions.ReactionLedger(profile_home=self.td)
        config = xbot_settings.PluginConfig(profile_home=self.td)
        tick = int(time.time())
        rubric = xbot_reactions.load_rubric(config)
        claimed_like = like_ledger.claim_like(
            _like_candidate("802"),
            "802",
            "42",
            "alice",
            tweet_text="A great benchmark release",
            config=config,
            rubric=rubric,
            now=self.clock,
        )
        self.assertTrue(claimed_like.get("claimed"), claimed_like)
        like_action = ledger.create_action(
            action_kind="like",
            action_source="approval",
            request_id=rid_like,
            account_id="999",
            claim_key="like:999:802",
            target_tweet_id="802",
            author_id="42",
            author_username="alice",
            conversation_id="802",
            scope={
                "kind": "outbound",
                "account_id": "999",
                "target_tweet_id": "802",
                "author_id": "42",
                "author_username": "alice",
                "conversation_id": "802",
            },
            args={"tweet_id": "802"},
            now=self.clock,
        )
        self.assertIsNotNone(
            ledger.claim_dispatch(like_action["action_id"], "owner-b", now=self.clock)
        )
        self.clock += 500
        recovered2 = ledger.recover_expired(now=self.clock)
        found = [r for r in recovered2 if r["action_id"] == like_action["action_id"]]
        self.assertEqual(found[0]["state"], "failed")
        fresh = xbot_reactions.ReactionLedger(profile_home=self.td)
        self.assertEqual(fresh.get_claim("802")["status"], "failed")
        day = xbot_store._utc_day(self.clock)
        store2 = xbot_store.open_store(profile_home=self.td)
        self.assertEqual(store2.usage_count("like", "", day), 0)

    def test_complete_external_result_pre_and_post_write_semantics(self):
        # Pre-write post_failed maps to dispatch_failed and releases reservations.
        rid1 = self.approved_reply_request("811")
        ledger, action1 = self.make_reply_action(rid1, "811")
        store = xbot_store.open_store(profile_home=self.td)
        self.assertEqual(
            store.claim_operator_reply(
                "811",
                author="alice",
                author_id="42",
                request_id=rid1,
                now=self.clock,
                allowlist_generation=store.get_allowlist_generation(),
            ),
            "",
        )
        claimed1 = ledger.claim_dispatch(action1["action_id"], "owner-a", now=self.clock)
        self.assertIsNotNone(claimed1)
        result1 = ledger.complete_external_result(
            action1["action_id"],
            "owner-a",
            claimed1["lease_fencing_token"],
            claimed1["version"],
            "post_failed",
            error="pre-write failure",
            now=self.clock,
        )
        self.assertEqual(result1["state"], "failed")
        self.assertEqual(result1["error_class"], "dispatch_failed")
        self.assertEqual(self.broker.get_request(rid1)["status"], "dispatch_failed")
        self.assertEqual(store.get_reply_claim("811")["status"], "failed")

        # Post-write failure stays unknown, never releases, reject_gate refused.
        rid2 = self.approved_reply_request("812")
        ledger, action2 = self.make_reply_action(rid2, "812")
        claimed2, bound2 = self.claim_and_bind(ledger, action2, owner="owner-b")
        self.assertIsNone(
            ledger.reject_gate(
                action2["action_id"],
                "owner-b",
                claimed2["lease_fencing_token"],
                bound2["version"],
                reason="late gate",
                now=self.clock,
            )
        )
        result2 = ledger.complete_external_result(
            action2["action_id"],
            "owner-b",
            claimed2["lease_fencing_token"],
            bound2["version"],
            "dispatch_failed",
            error="after write started",
            now=self.clock,
        )
        self.assertEqual(result2["state"], "unknown")
        self.assertEqual(self.broker.get_request(rid2)["status"], "unknown")
        self.assertIsNone(ledger.reject_gate(
            action2["action_id"],
            "owner-b",
            claimed2["lease_fencing_token"],
            bound2["version"],
            reason="late gate",
            now=self.clock,
        ))

    def test_approval_dispatch_ttl_enforced_outbound_and_direct(self):
        rid = self.approved_reply_request("821")
        ledger, action = self.make_reply_action(rid, "821")
        self.clock += 301
        self.assertIsNone(
            ledger.claim_dispatch(action["action_id"], "owner-a", now=self.clock)
        )
        self.assertEqual(self.broker.get_request(rid)["status"], "expired")
        expired_action = ledger.get_action(action["action_id"])
        self.assertEqual(expired_action["state"], "failed")
        self.assertEqual(expired_action["error_class"], "dispatch_failed")
        # Expired approved request creation refuses an outbound row.
        self.clock = 1700000000
        rid2 = self.approved_reply_request("822")
        self.clock += 301
        with self.assertRaises(xbot_outbound.OutboundError):
            self.make_reply_action(rid2, "822")
        self.assertEqual(self.broker.get_request(rid2)["status"], "expired")
        self.assertEqual(ledger.list_actions(request_id=rid2), [])
        # Direct approved like execution honors TTL and writes nothing.
        self.clock = 1700000000
        rid_like = self.approved_like_request("823")
        stored_like = self.broker.get_request(rid_like)
        self.clock += 301
        with patch.object(xbot_xapi, "like_tweet") as like, patch.object(
            xbot_xapi, "get_tweet"
        ) as fetch:
            final = xbot_reactions.execute_approved_like(
                stored_like, profile_home=self.td, now=self.clock
            )
        self.assertEqual(final["status"], "gate_rejected", final)
        like.assert_not_called()
        fetch.assert_not_called()
        self.assertEqual(self.broker.get_request(rid_like)["status"], "expired")
        # Direct approved operator reply also honors dispatch TTL before claim.
        self.clock = 1700000000
        tweets = {
            "824": (
                {
                    "id": "824",
                    "author_id": "42",
                    "conversation_id": "824",
                    "text": "operator tweet",
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                },
                "alice",
                {},
            )
        }

        def fetch_tweet(tweet_id):
            return tweets[str(tweet_id)]

        with patch("xbot_worker._fetch_tweet", side_effect=fetch_tweet):
            requested = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "824", "text": "exact text"},
                profile_home=self.td,
                now=self.clock,
            )
        self.assertTrue(requested.get("ok"), requested)
        rid_op = requested["request_id"]
        self._deliver_and_decide(rid_op)
        stored_op = self.broker.get_request(rid_op)
        self.clock += 301
        with patch("xbot_worker._fetch_tweet", side_effect=fetch_tweet), patch.object(
            xbot_xapi, "post_tweet"
        ) as post:
            executed_op = xbot_operator_reply.execute_approved_reply(
                stored_op, profile_home=self.td, now=self.clock
            )
        self.assertEqual(executed_op["status"], "gate_rejected", executed_op)
        post.assert_not_called()
        self.assertEqual(self.broker.get_request(rid_op)["status"], "expired")
        self.assertEqual(self.ledger().list_actions(request_id=rid_op), [])

    def test_generic_postwrite_exception_unknown_and_claim_not_released(self):
        rid = self.approved_reply_request("831")
        ledger, action = self.make_reply_action(rid, "831")
        store = xbot_store.open_store(profile_home=self.td)
        self.assertEqual(
            store.claim_operator_reply(
                "831",
                author="alice",
                author_id="42",
                request_id=rid,
                now=self.clock,
                allowlist_generation=store.get_allowlist_generation(),
            ),
            "",
        )
        result = ledger.dispatch_action(
            action["action_id"],
            "owner-a",
            write=lambda _a: (_ for _ in ()).throw(RuntimeError("boom")),
            gate_revalidate=lambda _a: True,
            now=self.clock,
        )
        self.assertEqual(result["state"], "unknown")
        self.assertEqual(self.broker.get_request(rid)["status"], "unknown")
        claim = store.get_reply_claim("831")
        self.assertEqual(claim["status"], "reserved")
        self.assertEqual(int(claim["counted"]), 1)

    def test_legacy_rebind_validation_empty_placeholder_and_reconciliation_args(self):
        rid = self.approved_reply_request("841", author_id="42", author_username="alice")
        ledger = self.ledger()
        stale = ledger.create_action(
            action_kind="mention_reply",
            action_source="approval",
            request_id=rid,
            account_id="999",
            claim_key=f"mention_reply:{rid}:841",
            target_tweet_id="841",
            author_id="42",
            author_username="alice",
            conversation_id="841",
            scope={
                "kind": "outbound",
                "account_id": "999",
                "target_tweet_id": "841",
                "author_id": "42",
                "author_username": "alice",
                "conversation_id": "841",
            },
            args={"text": "", "tweet_id": "841"},
            now=self.clock,
        )
        # Stale/mismatched non-legacy active action is rejected rather than reused.
        with self.assertRaises(xbot_outbound.OutboundError):
            ledger.ensure_action_for_request(
                self.broker.get_request(rid),
                action_kind="mention_reply",
                account_id="999",
                args={"text": "Different text", "tweet_id": "841"},
                now=self.clock,
            )
        with ledger.store.transaction() as conn:
            conn.execute(
                "UPDATE outbound_actions SET resolution_source='legacy_backfill'"
                " WHERE profile_id=? AND action_id=?",
                (ledger.store.profile_id, stale["action_id"]),
            )
        # Legacy placeholder rebinds exact final text/account before claim.
        rebound, created = ledger.ensure_action_for_request(
            self.broker.get_request(rid),
            action_kind="mention_reply",
            account_id="999",
            args={"text": "Actual final reply.", "tweet_id": "841"},
            now=self.clock,
        )
        self.assertFalse(created)
        self.assertEqual(rebound["action_id"], stale["action_id"])
        self.assertEqual(rebound["args"]["text"], "Actual final reply.")
        self.assertEqual(rebound["resolution_source"], "")
        # Direct bind on an empty legacy placeholder is rejected pre-write.
        rid2 = self.approved_reply_request("842")
        empty_action = ledger.create_action(
            action_kind="mention_reply",
            action_source="approval",
            request_id=rid2,
            account_id="999",
            claim_key=f"mention_reply:{rid2}:842",
            target_tweet_id="842",
            author_id="42",
            author_username="alice",
            conversation_id="842",
            scope={
                "kind": "outbound",
                "account_id": "999",
                "target_tweet_id": "842",
                "author_id": "42",
                "author_username": "alice",
                "conversation_id": "842",
            },
            args={"text": "", "tweet_id": "842"},
            now=self.clock,
        )
        claimed = ledger.claim_dispatch(empty_action["action_id"], "owner-a", now=self.clock)
        bound = ledger.bind_args_and_begin_write(
            empty_action["action_id"],
            "owner-a",
            claimed["lease_fencing_token"],
            claimed["version"],
            scope=empty_action["scope"],
            args=empty_action["args"],
            account_id="999",
            gate_revalidator=lambda _a: True,
            now=self.clock,
        )
        self.assertEqual(bound["state"], "gate_rejected")
        self.assertIn("reply text", bound["error_detail"])
        # Bound args drive reconciliation proof.
        claimed_rebound = ledger.claim_dispatch(rebound["action_id"], "owner-a", now=self.clock)
        bound_rebound = ledger.bind_args_and_begin_write(
            rebound["action_id"],
            "owner-a",
            claimed_rebound["lease_fencing_token"],
            claimed_rebound["version"],
            scope=rebound["scope"],
            args=rebound["args"],
            account_id="999",
            gate_revalidator=lambda _a: True,
            now=self.clock,
        )
        self.assertIsNotNone(bound_rebound)
        write_ts = self.clock
        self.clock += 500
        ledger.recover_expired(now=self.clock)
        stored = ledger.get_action(rebound["action_id"])
        self.assertEqual(stored["state"], "unknown")
        exact = {
            "id": "9999",
            "author_id": "999",
            "text": "Actual final reply.",
            "conversation_id": "841",
            "created_at": _iso(write_ts + 5),
            "referenced_tweets": [{"type": "replied_to", "id": "841"}],
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        proof = xbot_outbound.evaluate_reply_proof(
            stored, [exact], complete=True, errors=[], withheld=[], now=self.clock
        )
        self.assertEqual(proof["outcome"], "posted")
        self.assertEqual(str(proof["post_id"]), "9999")

    def test_reply_proof_requires_nonempty_account(self):
        rid = self.approved_reply_request("851")
        ledger, action = self.make_reply_action(rid, "851")
        claimed = ledger.claim_dispatch(action["action_id"], "owner-a", now=self.clock)
        bound = ledger.bind_args_and_begin_write(
            action["action_id"],
            "owner-a",
            claimed["lease_fencing_token"],
            claimed["version"],
            scope=action["scope"],
            args=action["args"],
            account_id="999",
            gate_revalidator=lambda _a: True,
            now=self.clock,
        )
        self.assertIsNotNone(bound)
        with ledger.store.transaction() as conn:
            conn.execute(
                "UPDATE outbound_actions SET account_id='' WHERE profile_id=? AND action_id=?",
                (ledger.store.profile_id, action["action_id"]),
            )
        stored = ledger.get_action(action["action_id"])
        exact = {
            "id": "1",
            "author_id": "999",
            "text": "Exact final reply.",
            "conversation_id": "851",
            "created_at": _iso(self.clock + 5),
            "referenced_tweets": [{"type": "replied_to", "id": "851"}],
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        proof = xbot_outbound.evaluate_reply_proof(
            stored, [exact], complete=True, errors=[], withheld=[], now=self.clock + 100
        )
        self.assertEqual(proof["outcome"], "unknown")
        self.assertEqual(proof["reason"], "missing_account_binding")

    def test_approval_audit_prune_uses_configured_limit(self):
        with patch.dict(os.environ, {"XBOT_APPROVAL_AUDIT_MAX": "2"}):
            for index in range(4):
                tweet_id = str(860 + index)
                rid = self.approved_reply_request(tweet_id)
                ledger, action = self.make_reply_action(rid, tweet_id)
                claimed = ledger.claim_dispatch(action["action_id"], "owner-a", now=self.clock)
                ledger.complete_external_result(
                    action["action_id"],
                    "owner-a",
                    claimed["lease_fencing_token"],
                    claimed["version"],
                    "dispatched",
                    now=self.clock,
                )
            conn = sqlite3.connect(os.path.join(self.td, "xbot.sqlite3"))
            count = conn.execute(
                "SELECT COUNT(*) FROM approval_audit WHERE profile_id=?",
                (xbot_store.open_store(profile_home=self.td).profile_id,),
            ).fetchone()[0]
            conn.close()
        self.assertEqual(count, 2)


class ReconcilerRegressionTest(OutboundRegressionBase):
    def _unknown_reply(self, tweet_id="901"):
        rid = self.approved_reply_request(tweet_id)
        ledger, action = self.make_reply_action(rid, tweet_id)
        claimed, bound = self.claim_and_bind(ledger, action)
        write_ts = self.clock
        self.clock += 500
        ledger.recover_expired(now=self.clock)
        stored = ledger.get_action(action["action_id"])
        self.assertEqual(stored["state"], "unknown")
        return ledger, stored, write_ts

    def test_malformed_read_payloads_never_prove_absence_or_resolve(self):
        malformed_payloads = [
            {},
            {"data": "not-a-list", "meta": {"result_count": 0}},
            {"data": []},
            {"data": [], "meta": {}},
            {"data": [], "meta": {"result_count": "1"}},
            {"data": [{"id": "1"}], "meta": {"result_count": 0}},
            {"data": [], "meta": {"result_count": 0}, "errors": [{"title": "err"}]},
            {"data": [], "meta": {"result_count": 0}, "withheld": {"tweet_ids": ["1"]}},
        ]
        ledger, action, write_ts = self._unknown_reply("901")
        for payload in malformed_payloads:
            with self.subTest(payload=payload):
                with patch.object(
                    xbot_xapi, "get_user_tweets_page", return_value=payload
                ), patch.object(
                    xbot_xapi, "post_tweet", side_effect=AssertionError("no write")
                ):
                    xbot_outbound.reconcile_once(
                        ledger=ledger,
                        profile_home=self.td,
                        run_now=self.clock,
                        owner="reconciler-test",
                        base_backoff=1,
                    )
                stored = ledger.get_action(action["action_id"])
                self.assertEqual(stored["state"], "unknown")
                self.assertEqual(self.broker.get_request(action["request_id"])["status"], "unknown")
                self.clock = int(stored.get("next_reconcile_at") or self.clock) + 1
        # Valid complete empty payload still proves absence -> failed.
        with patch.object(
            xbot_xapi,
            "get_user_tweets_page",
            return_value={"data": [], "meta": {"result_count": 0}},
        ):
            summary = xbot_outbound.reconcile_once(
                ledger=ledger,
                profile_home=self.td,
                run_now=self.clock,
                owner="reconciler-test",
            )
        self.assertEqual(summary["resolved"][0]["state"], "failed")

    def test_malformed_unlike_evidence_keeps_claim_optout_and_approval_untouched(self):
        ledger, action, write_ts = self._unknown_reply("902")
        # Use a standalone unlike operator action with a posted reaction claim.
        claim_ledger = xbot_reactions.ReactionLedger(profile_home=self.td)
        config = xbot_settings.PluginConfig(profile_home=self.td)
        with patch.dict(os.environ, {"XBOT_LIKE_MODE": "auto"}), patch.object(
            xbot_xapi, "get_tweet", return_value=_tweet_payload("903")
        ):
            claimed = claim_ledger.claim_like(
                _like_candidate("903"),
                "903",
                "42",
                "alice",
                tweet_text="A great benchmark release",
                config=config,
                rubric=xbot_reactions.load_rubric(config),
                now=self.clock,
            )
        self.assertTrue(claimed.get("claimed"))
        claim_ledger.mark_posted("903", self.clock, 86400)
        unlike_action = ledger.create_action(
            action_kind="unlike",
            action_source="operator_undo",
            request_id=None,
            account_id="999",
            claim_key="unlike:999:903",
            target_tweet_id="903",
            author_id="42",
            author_username="alice",
            conversation_id="903",
            scope={
                "kind": "outbound",
                "account_id": "999",
                "target_tweet_id": "903",
                "author_id": "42",
                "author_username": "alice",
                "conversation_id": "903",
            },
            args={"tweet_id": "903"},
            now=self.clock,
        )
        c = ledger.claim_dispatch(unlike_action["action_id"], "owner-u", now=self.clock)
        b = ledger.bind_args_and_begin_write(
            unlike_action["action_id"],
            "owner-u",
            c["lease_fencing_token"],
            c["version"],
            scope=unlike_action["scope"],
            args=unlike_action["args"],
            account_id="999",
            gate_revalidator=lambda _a: True,
            now=self.clock,
        )
        self.assertIsNotNone(b)
        self.clock += 500
        ledger.recover_expired(now=self.clock)
        stored = ledger.get_action(unlike_action["action_id"])
        self.assertEqual(stored["state"], "unknown")
        with patch(
            "xbot_oauth2.load_tokens",
            return_value={"scope": "tweet.read like.read users.read"},
        ), patch.object(
            xbot_xapi,
            "get_liked_tweets",
            return_value={},
        ), patch.object(xbot_api := xbot_xapi, "get_tweets_by_ids") as lookup:
            summary = xbot_outbound.reconcile_once(
                ledger=ledger,
                profile_home=self.td,
                run_now=self.clock,
                owner="reconciler-test",
            )
        self.assertEqual(stored["state"], "unknown")
        self.assertEqual(ledger.get_action(unlike_action["action_id"])["state"], "unknown")
        self.assertEqual(claim_ledger.get_claim("903")["status"], "posted")
        self.assertFalse(claim_ledger.optout_tweet("903"))
        lookup.assert_not_called()
        # No terminal unlike audit side effect from malformed evidence.
        conn = sqlite3.connect(os.path.join(self.td, "xbot.sqlite3"))
        rows = conn.execute(
            "SELECT action FROM reaction_audit WHERE tweet_id='903'"
        ).fetchall()
        conn.close()
        self.assertNotIn(("undone",), [(r[0],) for r in rows])

    def test_read_budget_store_failure_fails_closed_without_reads(self):
        ledger, action, _write_ts = self._unknown_reply("904")
        with patch.object(
            xbot_rate_limit, "peek", side_effect=RuntimeError("store down")
        ), patch.object(
            xbot_xapi,
            "get_user_tweets_page",
            side_effect=AssertionError("no read when budget unavailable"),
        ) as read:
            summary = xbot_outbound.reconcile_once(
                ledger=ledger,
                profile_home=self.td,
                run_now=self.clock,
                owner="reconciler-test",
            )
        read.assert_not_called()
        self.assertEqual(ledger.get_action(action["action_id"])["state"], "unknown")
        self.assertEqual(summary["deferred"][0]["reason"], "read_errors")
        with patch.object(
            xbot_rate_limit,
            "peek",
            return_value=xbot_rate_limit.PeekResult(allowed=False, ok=False, kind="rate_limited"),
        ), patch.object(
            xbot_xapi,
            "get_user_tweets_page",
            side_effect=AssertionError("no read when budget denied"),
        ) as read2:
            stored = ledger.get_action(action["action_id"])
            self.clock = int(stored["next_reconcile_at"]) + 1
            xbot_outbound.reconcile_once(
                ledger=ledger,
                profile_home=self.td,
                run_now=self.clock,
                owner="reconciler-test",
            )
        read2.assert_not_called()
        self.assertEqual(ledger.get_action(action["action_id"])["state"], "unknown")


class MentionDispatchRegressionTest(OutboundRegressionBase):
    def test_mention_dispatch_outbound_end_to_end_and_gate_rejection(self):
        rid = self.approved_reply_request("921")
        claimed = self.broker.claim_dispatch(rid, "gw-owner", now=self.clock)
        self.assertIsNotNone(claimed)
        request = self.broker.get_request(rid)
        store = xbot_store.open_store(profile_home=self.td)
        ledger = self.ledger()
        cfg = xbot_worker.load_config(profile_home=self.td)
        outbound = {
            "ledger": ledger,
            "request": request,
            "account_id": "999",
            "gate_revalidate": lambda _a: {"ok": True},
        }
        with patch.object(
            xbot_xapi, "post_tweet", return_value={"data": {"id": "7777"}}
        ) as post, patch.object(
            xbot_worker, "_fetch_tweet", side_effect=self._summoned_fetch
        ):
            result = xbot_dispatch.deliver_protected_reply(
                "Final reply to mention",
                target="921",
                cfg=cfg,
                store=store,
                author="alice",
                outbound=outbound,
            )
        self.assertTrue(result["success"], result)
        self.assertEqual(result["status"], "dispatched")
        post.assert_called_once_with("Final reply to mention", reply_to="921")
        action = ledger.list_actions(request_id=rid)[0]
        self.assertEqual(action["state"], "posted")
        self.assertEqual(action["args"]["text"], "Final reply to mention")
        self.assertEqual(action["account_id"], "999")
        self.assertEqual(self.broker.get_request(rid)["status"], "dispatched")
        # Pre-write gate change rejects with zero X calls.
        baseline_day = xbot_store._utc_day(store.now())
        baseline_global = store.usage_count("reply", "", baseline_day)
        baseline_alice = store.usage_count("reply", "alice", baseline_day)
        rid2 = self.approved_reply_request("922")
        claimed2 = self.broker.claim_dispatch(rid2, "gw-owner", now=self.clock)
        self.assertIsNotNone(claimed2)
        request2 = self.broker.get_request(rid2)
        outbound2 = {
            "ledger": ledger,
            "request": request2,
            "account_id": "999",
            "gate_revalidate": lambda _a: {"ok": False, "reason": "dry_run_enabled"},
        }
        with patch.object(
            xbot_xapi, "post_tweet", side_effect=AssertionError("no public write")
        ) as post2, patch.object(
            xbot_worker, "_fetch_tweet", side_effect=self._summoned_fetch
        ):
            rejected = xbot_dispatch.deliver_protected_reply(
                "Another final reply",
                target="922",
                cfg=cfg,
                store=store,
                author="alice",
                event_uuid="evt-922",
                outbound=outbound2,
            )
        self.assertFalse(rejected["success"])
        self.assertEqual(rejected["status"], "gate_rejected")
        post2.assert_not_called()
        action2 = ledger.list_actions(request_id=rid2)[0]
        self.assertEqual(action2["state"], "gate_rejected")
        self.assertIsNone(action2.get("write_started_at"))
        self.assertEqual(self.broker.get_request(rid2)["status"], "gate_rejected")
        claim2 = store.get_reply_claim("922")
        self.assertIsNotNone(claim2)
        self.assertEqual(claim2["status"], "failed")
        self.assertEqual(int(claim2["counted"]), 0)
        self.assertEqual(int(claim2["send_started"]), 0)
        self.assertIsNotNone(claim2.get("failed_at"))
        day2 = str(claim2["day"] or xbot_store._utc_day(self.clock))
        self.assertEqual(store.usage_count("reply", "", day2), baseline_global)
        self.assertEqual(store.usage_count("reply", "alice", day2), baseline_alice)
        self.assertFalse(store.has_event("evt-922"))


class DispatchSentinelRegressionTest(OutboundRegressionBase):
    def test_deliver_protected_reply_sanitized_sentinel_terminalizes(self):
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
            target = str(930 + index)
            event_uuid = f"evt-{target}"
            with self.subTest(content=content):
                store = xbot_store.open_store(profile_home=self.td)
                self.assertTrue(
                    store.claim_mention(
                        target,
                        author="alice",
                        author_id="42",
                        event_uuid=event_uuid,
                    ).ok
                )
                cfg = dict(
                    {
                        "allowlist": ["42"],
                        "dry_run": False,
                        "max_day": 20,
                        "max_user_day": 5,
                        "allow_urls": False,
                        "reply_signature": "",
                    },
                    **extra_cfg,
                )
                with patch.object(xbot_xapi, "post_tweet") as post:
                    result = xbot_dispatch.deliver_protected_reply(
                        content,
                        target=target,
                        cfg=cfg,
                        store=store,
                        author="alice",
                        author_id="42",
                        event_uuid=event_uuid,
                    )
                self.assertTrue(result["success"], result)
                self.assertEqual(result["status"], "gate_rejected")
                self.assertEqual(result["message_id"], "abstained")
                post.assert_not_called()
                claim = store.get_reply_claim(target)
                self.assertIsNotNone(claim)
                self.assertEqual(claim["status"], "abstained")
                self.assertEqual(int(claim["counted"]), 0)
                self.assertTrue(store.has_event(event_uuid))
                day = xbot_store.utc_day(store.now())
                self.assertEqual(store.usage_count("reply", "", day), 0)
                self.assertEqual(store.usage_count("reply", "42", day), 0)

    def test_deliver_protected_reply_refuses_abstain_on_attempted_claim(self):
        for index, mode in enumerate(("send_started", "failed")):
            target = str(932 + index)
            event_uuid = f"evt-{target}"
            with self.subTest(mode=mode):
                store = xbot_store.open_store(profile_home=self.td)
                self.assertTrue(
                    store.claim_mention(
                        target,
                        author="alice",
                        author_id="42",
                        event_uuid=event_uuid,
                    ).ok
                )
                if mode == "send_started":
                    self.assertTrue(store.mark_send_started(target).ok)
                else:
                    self.assertTrue(
                        store.fail_mention(target, error="x api down")
                    )
                day = xbot_store.utc_day(store.now())
                global_before = store.usage_count("reply", "", day)
                alice_before = store.usage_count("reply", "42", day)
                before = store.get_reply_claim(target)
                cfg = {
                    "allowlist": ["42"],
                    "dry_run": False,
                    "max_day": 20,
                    "max_user_day": 5,
                    "allow_urls": False,
                    "reply_signature": "",
                }
                with patch.object(xbot_xapi, "post_tweet") as post:
                    result = xbot_dispatch.deliver_protected_reply(
                        "NO_REPLY",
                        target=target,
                        cfg=cfg,
                        store=store,
                        author="alice",
                        author_id="42",
                        event_uuid=event_uuid,
                    )
                post.assert_not_called()
                self.assertFalse(result["success"], result)
                self.assertEqual(result["status"], "gate_rejected")
                self.assertIn("already attempted", result["error"])
                self.assertEqual(store.get_reply_claim(target), before)
                self.assertEqual(
                    store.usage_count("reply", "", day), global_before
                )
                self.assertEqual(
                    store.usage_count("reply", "42", day), alice_before
                )

    def test_deliver_protected_reply_resolves_profile_dotenv_signature(self):
        signature = "🤖 profile dispatch"
        Path(self.td, ".env").write_text(
            "XBOT_ALLOW_LIKES=1\nXBOT_DRY_RUN=0\n"
            f"XBOT_REPLY_SIGNATURE={signature}\n",
            encoding="utf-8",
        )
        store = xbot_store.open_store(profile_home=self.td)
        cfg = {
            "allowlist": ["42"],
            "dry_run": False,
            "max_day": 20,
            "max_user_day": 5,
            "allow_urls": False,
        }
        with tempfile.TemporaryDirectory() as other_home, patch.dict(
            os.environ, {"HERMES_HOME": other_home}, clear=False
        ):
            os.environ.pop("XBOT_REPLY_SIGNATURE", None)
            weighted = xbot_worker.xbot_reply_length
            self.assertEqual(weighted.reply_signature(), "")
            self.assertEqual(
                weighted.reply_signature(profile_home=self.td), signature
            )
            with patch.object(
                xbot_xapi,
                "post_tweet",
                return_value={"data": {"id": "940"}},
            ) as post, patch.object(
                xbot_worker, "_fetch_tweet", side_effect=self._summoned_fetch
            ):
                result = xbot_dispatch.deliver_protected_reply(
                    "word " * 100,
                    target="940",
                    cfg=cfg,
                    store=store,
                    author="alice",
                    author_id="42",
                    event_uuid="evt-940",
                )
        self.assertTrue(result["success"], result)
        posted = post.call_args.args[0]
        self.assertTrue(posted.endswith(" " + signature))
        self.assertLessEqual(weighted.weighted_length(posted), 280)
        core = posted[: -(len(signature) + 1)]
        self.assertLessEqual(
            weighted.weighted_length(core),
            weighted.reply_body_budget(signature=signature),
        )

    def test_deliver_protected_reply_dry_run_sanitized_sentinel_is_state_neutral(self):
        store = xbot_store.open_store(profile_home=self.td)
        cfg = {
            "allowlist": ["42"],
            "dry_run": True,
            "max_day": 20,
            "max_user_day": 5,
            "allow_urls": False,
            "reply_signature": "🤖 automated reply",
        }
        with patch.object(xbot_xapi, "post_tweet") as post:
            result = xbot_dispatch.deliver_protected_reply(
                "@evil NO_REPLY",
                target="931",
                cfg=cfg,
                store=store,
                author="alice",
                author_id="42",
                event_uuid="evt-931",
            )
        self.assertTrue(result["success"], result)
        self.assertEqual(result["message_id"], "abstained")
        post.assert_not_called()
        self.assertIsNone(store.get_reply_claim("931"))
        self.assertFalse(store.has_event("evt-931"))
        day = xbot_store.utc_day(store.now())
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "42", day), 0)


class ScopeAndBucketRegressionTest(OutboundRegressionBase):
    def test_liked_tweets_requires_full_scope_and_uses_75_per_15m_buckets(self):
        spec = xbot_rate_limit.classify("GET", "/users/42/liked_tweets")
        self.assertEqual(spec.endpoint_key, "liked_tweets_read")
        self.assertEqual(spec.action, "read")
        buckets = {
            (bucket.scope, bucket.window_seconds): bucket.limit
            for bucket in spec.buckets
        }
        self.assertEqual(buckets, {("app", 900): 75, ("user", 900): 75})
        ledger = self.ledger()
        action = ledger.create_action(
            action_kind="like",
            action_source="operator_undo",
            request_id=None,
            account_id="999",
            claim_key="like-scope-check:42:930",
            target_tweet_id="930",
            author_id="42",
            author_username="alice",
            conversation_id="930",
            scope={
                "kind": "outbound",
                "account_id": "999",
                "target_tweet_id": "930",
                "author_id": "42",
                "author_username": "alice",
                "conversation_id": "930",
            },
            args={"tweet_id": "930"},
            now=self.clock,
        )
        reader = xbot_outbound.OfficialXReader(
            profile_home=self.td, now=self.clock
        )
        for scope in ("like.read", "tweet.read like.read", None):
            with self.subTest(scope=scope):
                with patch(
                    "xbot_oauth2.load_tokens",
                    return_value={"scope": scope or ""},
                ), patch.object(
                    xbot_xapi,
                    "get_liked_tweets",
                    side_effect=AssertionError("no liked read without full scope"),
                ):
                    evidence = reader.fetch_like_evidence(
                        action, self.clock, max_pages=2
                    )
                self.assertFalse(evidence["complete"])
                self.assertFalse(evidence["target_readable"])
                self.assertTrue(evidence["errors"])
        # Full official scope proceeds to reads.
        with patch(
            "xbot_oauth2.load_tokens",
            return_value={"scope": "tweet.read like.read users.read"},
        ), patch.object(
            xbot_xapi,
            "get_liked_tweets",
            return_value={"data": [], "meta": {"result_count": 0}},
        ) as liked, patch.object(
            xbot_xapi,
            "get_tweets_by_ids",
            return_value={
                "data": [
                    {
                        "id": "930",
                        "author_id": "42",
                        "text": "x",
                        "conversation_id": "930",
                        "created_at": _iso(self.clock),
                        "referenced_tweets": [],
                        "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                    }
                ],
                "meta": {"result_count": 1},
            },
        ):
            evidence = reader.fetch_like_evidence(action, self.clock, max_pages=2)
        liked.assert_called_once()
        self.assertTrue(evidence["complete"])
        self.assertTrue(evidence["target_readable"])


class ReviewHardeningRegressionTest(OutboundRegressionBase):
    def _make_like_action(self, rid, tweet_id):
        request = self.broker.get_request(rid)
        return self.ledger().create_action(
            action_kind="like",
            action_source="approval",
            request_id=rid,
            account_id="999",
            claim_key=f"like:999:{tweet_id}",
            target_tweet_id=str(tweet_id),
            author_id=str(request.get("author_id") or "42"),
            author_username=str(request.get("author_username") or "alice"),
            conversation_id=str(request.get("conversation_id") or tweet_id),
            scope={
                "kind": "outbound",
                "account_id": "999",
                "target_tweet_id": str(tweet_id),
                "author_id": str(request.get("author_id") or "42"),
                "author_username": str(request.get("author_username") or "alice"),
                "conversation_id": str(request.get("conversation_id") or tweet_id),
            },
            args={"tweet_id": str(tweet_id)},
            now=self.clock,
        )

    def test_statusless_typed_pre_send_failures_and_ambiguous_exceptions(self):
        cases = [
            (xbot_rate_limit.RateLimitError("busy", kind="writer_lease_busy"), "failed", "writer_lease_busy", False),
            (xbot_rate_limit.RateLimitError("store", kind="store_unavailable"), "failed", "store_unavailable", False),
            (xbot_rate_limit.RateLimitError("lost", kind="writer_lease_lost"), "failed", "writer_lease_lost", False),
            (xbot_rate_limit.RateLimitError("endpoint", kind="unclassified_endpoint"), "failed", "unclassified_endpoint", False),
            (xbot_rate_limit.RateLimitError("rate", kind="rate_limited"), "failed", "rate_limited", False),
            (xbot_rate_limit.RateLimitError("paused", kind="quota_paused"), "failed", "quota_paused", False),
            (xbot_rate_limit.RateLimitError("cap", kind="usage_capped"), "failed", "usage_capped", False),
            (xbot_xapi.XApiError("missing credentials: set OAuth 2.0"), "failed", "missing_credentials", False),
            (xbot_xapi.XApiError("set XBOT_APP_BEARER_TOKEN"), "failed", "missing_credentials", False),
            (xbot_xapi.XApiError("HTTP 503", status=503, phase="after_send"), "unknown", "server_error", True),
            (RuntimeError("unclassified boom"), "unknown", "exception", True),
        ]
        for result, state, error_class, after_send in cases:
            with self.subTest(error_class=error_class, result=result):
                classified = xbot_outbound.classify_write_result(result)
                self.assertEqual(classified["state"], state, classified)
                self.assertEqual(classified["error_class"], error_class, classified)
                self.assertIs(classified["after_send"], after_send, classified)

    def test_bound_pre_send_failure_maps_dispatch_failed_and_releases_claims(self):
        cases = [
            (xbot_rate_limit.RateLimitError("busy", kind="writer_lease_busy"), "writer_lease_busy"),
            (xbot_rate_limit.RateLimitError("rate", kind="rate_limited"), "rate_limited"),
            (xbot_xapi.XApiError("missing credentials: set OAuth 2.0"), "missing_credentials"),
        ]
        for index, (result, expected_class) in enumerate(cases):
            with self.subTest(expected_class=expected_class):
                tweet_id = str(1001 + index)
                rid = self.approved_reply_request(tweet_id)
                ledger, action = self.make_reply_action(rid, tweet_id)
                store = xbot_store.open_store(profile_home=self.td)
                ok, reason = store.ensure_send_claim(
                    tweet_id,
                    author="alice",
                    author_id="42",
                    max_day=20,
                    max_user_day=5,
                    event_uuid="",
                    now=self.clock,
                    allowlist_generation=store.get_allowlist_generation(),
                )
                self.assertTrue(ok, reason)
                claimed, bound = self.claim_and_bind(ledger, action)
                completed = ledger.complete_write(
                    action["action_id"],
                    "owner-a",
                    bound["writer_fencing_token"],
                    bound["version"],
                    result,
                    now=self.clock,
                )
                self.assertEqual(completed["state"], "failed", completed)
                self.assertEqual(completed["error_class"], expected_class, completed)
                self.assertEqual(
                    self.broker.get_request(rid)["status"], "dispatch_failed"
                )
                claim = store.get_reply_claim(tweet_id)
                self.assertEqual(claim["status"], "failed")
                self.assertEqual(int(claim["counted"]), 0)
                self.assertEqual(int(claim["send_started"]), 0)
                day = xbot_store._utc_day(self.clock)
                self.assertEqual(store.usage_count("reply", "", day), 0)
                self.assertEqual(store.usage_count("reply", "alice", day), 0)
        # Like reservation is released on a pre-send bound failure too.
        rid_like = self.approved_like_request("1101")
        like_ledger = xbot_reactions.ReactionLedger(profile_home=self.td)
        config = xbot_settings.PluginConfig(profile_home=self.td)
        rubric = xbot_reactions.load_rubric(config)
        claimed_like = like_ledger.claim_like(
            _like_candidate("1101"),
            "1101",
            "42",
            "alice",
            tweet_text="A great benchmark release",
            config=config,
            rubric=rubric,
            now=self.clock,
        )
        self.assertTrue(claimed_like.get("claimed"), claimed_like)
        action_like = self._make_like_action(rid_like, "1101")
        ledger_like = self.ledger()
        claimed = ledger_like.claim_dispatch(
            action_like["action_id"], "owner-like", now=self.clock
        )
        bound = ledger_like.bind_args_and_begin_write(
            action_like["action_id"],
            "owner-like",
            claimed["lease_fencing_token"],
            claimed["version"],
            scope=action_like["scope"],
            args=action_like["args"],
            account_id="999",
            gate_revalidator=lambda _a: True,
            now=self.clock,
        )
        self.assertIsNotNone(bound)
        completed_like = ledger_like.complete_write(
            action_like["action_id"],
            "owner-like",
            bound["writer_fencing_token"],
            bound["version"],
            xbot_rate_limit.RateLimitError("busy", kind="writer_lease_busy"),
            now=self.clock,
        )
        self.assertEqual(completed_like["state"], "failed")
        self.assertEqual(self.broker.get_request(rid_like)["status"], "dispatch_failed")
        fresh_like_ledger = xbot_reactions.ReactionLedger(profile_home=self.td)
        self.assertEqual(fresh_like_ledger.get_claim("1101")["status"], "failed")
        self.assertEqual(
            xbot_store.open_store(profile_home=self.td).usage_count(
                "like", "", xbot_store._utc_day(self.clock)
            ),
            0,
        )

    def test_postwrite_definite_failure_keeps_reply_claim_and_counters_held(self):
        rid = self.approved_reply_request("1201")
        ledger, action = self.make_reply_action(rid, "1201")
        store = xbot_store.open_store(profile_home=self.td)
        ok, reason = store.ensure_send_claim(
            "1201",
            author="alice",
            author_id="42",
            max_day=20,
            max_user_day=5,
            event_uuid="",
            now=self.clock,
            allowlist_generation=store.get_allowlist_generation(),
        )
        self.assertTrue(ok, reason)
        _claimed, bound = self.claim_and_bind(ledger, action)
        completed = ledger.complete_write(
            action["action_id"],
            "owner-a",
            bound["writer_fencing_token"],
            bound["version"],
            {"status": 403, "headers": {}, "error": "forbidden"},
            now=self.clock,
        )
        self.assertEqual(completed["state"], "failed")
        self.assertEqual(completed["error_class"], "http_403")
        self.assertEqual(self.broker.get_request(rid)["status"], "post_failed")
        claim = store.get_reply_claim("1201")
        self.assertEqual(claim["status"], "failed")
        self.assertEqual(int(claim["counted"]), 1)
        self.assertEqual(int(claim["send_started"]), 1)
        day = xbot_store._utc_day(self.clock)
        self.assertEqual(store.usage_count("reply", "", day), 1)
        self.assertEqual(store.usage_count("reply", "42", day), 1)

    def test_stale_now_lease_expired_during_gate_rejects_zero_writes(self):
        rid = self.approved_reply_request("1301")
        ledger, action = self.make_reply_action(rid, "1301")
        old_now = self.clock
        writes = []

        def gate(_action):
            self.clock += 500
            return True

        def write(bound):
            writes.append(bound)
            return {"status": 200, "headers": {}, "data": {"id": "99"}}

        result = ledger.dispatch_action(
            action["action_id"],
            "owner-gate",
            write=write,
            gate_revalidate=gate,
            now=old_now,
        )
        self.assertEqual(writes, [])
        self.assertFalse(result.get("dispatched"))
        stored = ledger.get_action(action["action_id"])
        self.assertIsNone(stored.get("write_started_at"))
        self.assertEqual(stored["state"], "dispatching")
        recovered = ledger.recover_expired(now=old_now)
        self.assertEqual(recovered[0]["state"], "failed")
        self.assertEqual(
            self.broker.get_request(rid)["status"], "dispatch_failed"
        )

    def test_dispatch_ttl_expired_during_gate_fails_action_and_releases_claim(self):
        with patch.dict(os.environ, {"XBOT_APPROVAL_DISPATCH_TTL_SECONDS": "10"}):
            rid = self.approved_reply_request("1401")
            ledger, action = self.make_reply_action(rid, "1401")
            store = xbot_store.open_store(profile_home=self.td)
            ok, reason = store.ensure_send_claim(
                "1401",
                author="alice",
                author_id="42",
                max_day=20,
                max_user_day=5,
                event_uuid="",
                now=self.clock,
                allowlist_generation=store.get_allowlist_generation(),
            )
            self.assertTrue(ok, reason)
            claimed = ledger.claim_dispatch(
                action["action_id"], "owner-ttl", now=self.clock
            )
            self.assertIsNotNone(claimed)
            old_now = self.clock

            def gate(_action):
                self.clock += 20
                return True

            bound = ledger.bind_args_and_begin_write(
                action["action_id"],
                "owner-ttl",
                claimed["lease_fencing_token"],
                claimed["version"],
                scope=action["scope"],
                args=action["args"],
                account_id="999",
                gate_revalidator=gate,
                now=old_now,
            )
            self.assertIsNotNone(bound)
            self.assertEqual(bound["state"], "failed", bound)
            self.assertEqual(bound["error_class"], "dispatch_failed")
            self.assertIsNone(bound.get("write_started_at"))
            self.assertEqual(
                self.broker.get_request(rid)["status"], "dispatch_failed"
            )
            claim = store.get_reply_claim("1401")
            self.assertEqual(claim["status"], "failed")
            self.assertEqual(int(claim["counted"]), 0)
            day = xbot_store._utc_day(self.clock)
            self.assertEqual(store.usage_count("reply", "", day), 0)

    def test_recover_sweeps_approved_expired_actions_and_frees_claim_key(self):
        with patch.dict(os.environ, {"XBOT_APPROVAL_DISPATCH_TTL_SECONDS": "10"}):
            rid = self.approved_like_request("1501")
            action = self._make_like_action(rid, "1501")
            self.clock += 20
            ledger = self.ledger()
            recovered = ledger.recover_expired()
            found = [a for a in recovered if a["action_id"] == action["action_id"]]
            self.assertEqual(len(found), 1, recovered)
            self.assertEqual(found[0]["state"], "failed")
            self.assertEqual(found[0]["error_class"], "dispatch_failed")
            self.assertEqual(self.broker.get_request(rid)["status"], "expired")
            # The terminal failed action no longer holds the unique active claim key.
            with self.broker.store.transaction() as conn:
                conn.execute(
                    "DELETE FROM approval_dedupe WHERE profile_id=?"
                    " AND kind='like:tweet' AND value=?",
                    (self.broker.store.profile_id, "1501"),
                )
            rid2 = self.approved_like_request("1501")
            later = self._make_like_action(rid2, "1501")
            self.assertEqual(later["state"], "approved")
            self.assertNotEqual(later["action_id"], action["action_id"])

    def test_reconciler_rejects_malformed_tweet_items_and_item_withheld_as_unknown(self):
        def unknown_reply(tweet_id):
            rid = self.approved_reply_request(tweet_id)
            ledger, action = self.make_reply_action(rid, tweet_id)
            _claimed, _bound = self.claim_and_bind(ledger, action)
            write_ts = self.clock
            self.clock += 500
            ledger.recover_expired()
            stored = ledger.get_action(action["action_id"])
            self.assertEqual(stored["state"], "unknown")
            return ledger, stored, write_ts

        ledger, action, write_ts = unknown_reply("1601")
        base_item = {
            "id": "9001",
            "author_id": "999",
            "text": "Exact final reply.",
            "conversation_id": "1601",
            "created_at": _iso(write_ts + 5),
            "referenced_tweets": [{"type": "replied_to", "id": "1601"}],
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }

        def without(key):
            item = dict(base_item)
            item.pop(key, None)
            return item

        malformed_items = [
            without("created_at"),
            dict(base_item, created_at="not-a-date"),
            without("text"),
            dict(base_item, text=123),
            without("author_id"),
            dict(base_item, author_id=""),
            without("conversation_id"),
            dict(base_item, referenced_tweets="bad"),
            dict(base_item, referenced_tweets=[{"type": "replied_to"}]),
            {"id": "9001", "withheld": {"copyright": True}},
        ]
        for item in malformed_items:
            with self.subTest(item=item):
                with patch.object(
                    xbot_xapi,
                    "get_user_tweets_page",
                    return_value={"data": [item], "meta": {"result_count": 1}},
                ):
                    xbot_outbound.reconcile_once(
                        ledger=ledger,
                        profile_home=self.td,
                        run_now=self.clock,
                        owner="reconciler-test",
                        base_backoff=1,
                    )
                stored = ledger.get_action(action["action_id"])
                self.assertEqual(stored["state"], "unknown", stored)
                self.assertEqual(
                    self.broker.get_request(action["request_id"])["status"],
                    "unknown",
                )
                self.clock = int(stored.get("next_reconcile_at") or self.clock) + 1

    def test_target_item_withheld_or_malformed_is_unreadable_and_never_resolves_absence(self):
        rid = self.approved_like_request("1701")
        action = self._make_like_action(rid, "1701")
        ledger = self.ledger()
        claimed, bound = self.claim_and_bind(ledger, action, owner="owner-like")
        self.clock += 500
        ledger.recover_expired()
        stored = ledger.get_action(action["action_id"])
        self.assertEqual(stored["state"], "unknown")
        target_withheld = {
            "id": "1701",
            "withheld": {"copyright": True},
        }
        malformed_target = {
            "id": "1701",
            "author_id": "42",
            "text": "x",
            "conversation_id": "1701",
            "referenced_tweets": [],
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        for target_payload in (target_withheld, malformed_target):
            with self.subTest(target_payload=target_payload):
                with patch(
                    "xbot_oauth2.load_tokens",
                    return_value={"scope": "tweet.read like.read users.read"},
                ), patch.object(
                    xbot_xapi,
                    "get_liked_tweets",
                    return_value={"data": [], "meta": {"result_count": 0}},
                ), patch.object(
                    xbot_xapi,
                    "get_tweets_by_ids",
                    return_value={
                        "data": [target_payload],
                        "meta": {"result_count": 1},
                    },
                ):
                    xbot_outbound.reconcile_once(
                        ledger=ledger,
                        profile_home=self.td,
                        run_now=self.clock,
                        owner="reconciler-test",
                        base_backoff=1,
                    )
                stored = ledger.get_action(action["action_id"])
                self.assertEqual(stored["state"], "unknown", stored)
                self.clock = int(stored.get("next_reconcile_at") or self.clock) + 1
        reader = xbot_outbound.OfficialXReader(profile_home=self.td, now=self.clock)
        with patch(
            "xbot_oauth2.load_tokens",
            return_value={"scope": "tweet.read like.read users.read"},
        ), patch.object(
            xbot_xapi,
            "get_liked_tweets",
            return_value={"data": [], "meta": {"result_count": 0}},
        ), patch.object(
            xbot_xapi,
            "get_tweets_by_ids",
            return_value={
                "data": [target_withheld],
                "meta": {"result_count": 1},
            },
        ):
            evidence = reader.fetch_like_evidence(stored, self.clock)
        self.assertFalse(evidence["target_readable"])
        self.assertTrue(evidence["withheld"])

    def test_like_and_unlike_proof_prioritize_membership_even_when_target_unreadable(self):
        action = {"target_tweet_id": "1801", "account_id": "999"}
        liked = [{"id": "1801"}]
        full_scope = "tweet.read like.read users.read"
        for scope in (
            "tweet.read users.read",
            "like.read users.read",
            "tweet.read like.read",
        ):
            self.assertEqual(
                xbot_outbound.evaluate_like_proof(
                    action,
                    liked,
                    complete=True,
                    scope=scope,
                    target_readable=False,
                    errors=[],
                    now=self.clock,
                )["outcome"],
                "unknown",
                scope,
            )
            self.assertEqual(
                xbot_outbound.evaluate_unlike_proof(
                    action,
                    liked,
                    complete=True,
                    scope=scope,
                    target_readable=False,
                    errors=[],
                    now=self.clock,
                )["outcome"],
                "unknown",
                scope,
            )
        like_proof = xbot_outbound.evaluate_like_proof(
            action,
            liked,
            complete=True,
            scope=full_scope,
            target_readable=False,
            errors=[],
            now=self.clock,
        )
        self.assertEqual(like_proof["outcome"], "posted", like_proof)
        self.assertEqual(like_proof["reason"], "like_present")
        unlike_proof = xbot_outbound.evaluate_unlike_proof(
            action,
            liked,
            complete=True,
            scope=full_scope,
            target_readable=False,
            errors=[],
            now=self.clock,
        )
        self.assertEqual(unlike_proof["outcome"], "failed", unlike_proof)
        self.assertEqual(unlike_proof["reason"], "like_still_present")
        absent_like = xbot_outbound.evaluate_like_proof(
            action,
            [],
            complete=True,
            scope=full_scope,
            target_readable=False,
            errors=[],
            now=self.clock,
        )
        self.assertEqual(absent_like["outcome"], "unknown")
        self.assertEqual(absent_like["reason"], "target_unreadable")
        absent_unlike = xbot_outbound.evaluate_unlike_proof(
            action,
            [],
            complete=True,
            scope=full_scope,
            target_readable=False,
            errors=[],
            now=self.clock,
        )
        self.assertEqual(absent_unlike["outcome"], "unknown")
        self.assertEqual(absent_unlike["reason"], "target_unreadable")

    def test_outbound_ledger_inherits_profile_home_for_config_and_account_cache(self):
        with patch.dict(
            os.environ,
            {"XBOT_USER_ID": "", "XBOT_STATE_DIR": ""},
            clear=False,
        ), tempfile.TemporaryDirectory() as td_a, tempfile.TemporaryDirectory() as td_b:
            xbot_rate_limit.remember_account_id(td_a, "111", now=self.clock)
            xbot_rate_limit.remember_account_id(td_b, "222", now=self.clock)
            store_a = xbot_store.open_store(profile_home=td_a, now=lambda: self.clock)
            store_b = xbot_store.open_store(profile_home=td_b, now=lambda: self.clock)
            ledger_a = xbot_outbound.OutboundLedger(store=store_a)
            ledger_b = xbot_outbound.OutboundLedger(store=store_b)
            self.assertEqual(ledger_a.profile_home, td_a)
            self.assertEqual(ledger_b.profile_home, td_b)
            self.assertNotEqual(ledger_a.profile_home, ledger_b.profile_home)
            self.assertEqual(
                ledger_a._plugin_config().profile_home, td_a
            )
            self.assertEqual(
                ledger_b._plugin_config().profile_home, td_b
            )
            self.assertEqual(
                xbot_outbound.resolve_account_id(
                    ledger_a.profile_home, allow_network=False
                ),
                "111",
            )
            self.assertEqual(
                xbot_outbound.resolve_account_id(
                    ledger_b.profile_home, allow_network=False
                ),
                "222",
            )
            runtime = xbot_approval_gateway.ApprovalGatewayRuntime(
                profile_home=td_a, settings={}
            )
            runtime.broker = xbot_approval.ApprovalBroker(
                profile_home=td_a, now=lambda: self.clock
            )
            self.assertEqual(runtime.outbound.profile_home, td_a)

    def test_approved_operator_undo_survives_recovery_and_lease_expiry_still_recovers(self):
        ledger = self.ledger()
        action = ledger.create_action(
            action_kind="unlike",
            action_source="operator_undo",
            request_id=None,
            account_id="999",
            claim_key="unlike:999:2101",
            target_tweet_id="2101",
            author_id="42",
            author_username="alice",
            conversation_id="2101",
            scope={
                "kind": "outbound",
                "account_id": "999",
                "target_tweet_id": "2101",
                "author_id": "42",
                "author_username": "alice",
                "conversation_id": "2101",
            },
            args={"tweet_id": "2101"},
            now=self.clock,
        )
        self.assertEqual(action["state"], "approved")
        self.clock += 10000
        self.assertEqual(ledger.recover_expired(), [])
        stored = ledger.get_action(action["action_id"])
        self.assertEqual(stored["state"], "approved")
        claimed = ledger.claim_dispatch(
            action["action_id"], "owner-undo", now=self.clock
        )
        self.assertIsNotNone(claimed)
        bound = ledger.bind_args_and_begin_write(
            action["action_id"],
            "owner-undo",
            claimed["lease_fencing_token"],
            claimed["version"],
            scope=action["scope"],
            args=action["args"],
            account_id="999",
            gate_revalidator=lambda _a: True,
            now=self.clock,
        )
        self.assertIsNotNone(bound)
        self.clock += 10000
        recovered = ledger.recover_expired()
        found = [a for a in recovered if a["action_id"] == action["action_id"]]
        self.assertEqual(len(found), 1, recovered)
        self.assertEqual(found[0]["state"], "unknown")

    def test_expired_legacy_backfill_rows_are_skipped_as_non_dispatchable(self):
        with tempfile.TemporaryDirectory() as td:
            store = xbot_store.open_store(state_dir=td, now=lambda: self.clock)
            with store.transaction() as conn:
                conn.execute(
                    "INSERT INTO approval_requests(profile_id, id, request_id, kind,"
                    " status, tweet_id, author_id, author_username, conversation_id,"
                    " created_at, expires_at, decided_at, decided_action)"
                    " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        store.profile_id,
                        1,
                        "r-backfill-fresh",
                        "reply",
                        "approved",
                        "5001",
                        "42",
                        "alice",
                        "5001",
                        self.clock - 200,
                        self.clock + 3600,
                        self.clock - 100,
                        "approve",
                    ),
                )
                conn.execute(
                    "INSERT INTO approval_requests(profile_id, id, request_id, kind,"
                    " status, tweet_id, author_id, author_username, conversation_id,"
                    " created_at, expires_at, decided_at, decided_action)"
                    " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        store.profile_id,
                        2,
                        "r-backfill-expired",
                        "like",
                        "approved",
                        "5002",
                        "42",
                        "alice",
                        "5002",
                        self.clock - 2000,
                        self.clock + 3600,
                        self.clock - 1000,
                        "approve",
                    ),
                )
                conn.execute(
                    "INSERT INTO meta(profile_id, key, value) VALUES(?,?,?)",
                    (store.profile_id, "outbound_migration_backfill", "1"),
                )
            ledger = xbot_outbound.OutboundLedger(
                state_dir=td, now=lambda: self.clock
            )
            actions = ledger.list_actions()
            by_request = {a["request_id"]: a for a in actions}
            self.assertEqual(set(by_request), {"r-backfill-fresh"})
            self.assertEqual(by_request["r-backfill-fresh"]["state"], "approved")
            self.assertNotIn("r-backfill-expired", by_request)

    def test_legacy_backfill_resolves_account_outside_write_transaction(self):
        with tempfile.TemporaryDirectory() as td:
            store = xbot_store.open_store(state_dir=td, now=lambda: self.clock)
            with store.transaction() as conn:
                conn.execute(
                    "INSERT INTO approval_requests(profile_id, id, request_id, kind,"
                    " status, tweet_id, author_id, author_username, conversation_id,"
                    " created_at, expires_at, decided_at, decided_action)"
                    " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        store.profile_id,
                        1,
                        "r-backfill-txn",
                        "reply",
                        "approved",
                        "5101",
                        "42",
                        "alice",
                        "5101",
                        self.clock - 200,
                        self.clock + 3600,
                        self.clock - 100,
                        "approve",
                    ),
                )
                conn.execute(
                    "INSERT INTO meta(profile_id, key, value) VALUES(?,?,?)",
                    (store.profile_id, "outbound_migration_backfill", "1"),
                )
            in_tx = False
            orig_transaction = store.transaction
            orig_open_store = xbot_store.open_store

            @contextlib.contextmanager
            def tracked_transaction(*args, **kwargs):
                nonlocal in_tx
                with orig_transaction(*args, **kwargs) as conn:
                    previous = in_tx
                    in_tx = True
                    try:
                        yield conn
                    finally:
                        in_tx = previous

            def guarded_open_store(*args, **kwargs):
                if in_tx:
                    raise AssertionError("nested store open inside write transaction")
                return orig_open_store(*args, **kwargs)

            resolved_flags = []

            def fake_cached(profile_home, now=None):
                resolved_flags.append(("cached", in_tx))
                return ""

            def fake_whoami():
                resolved_flags.append(("whoami", in_tx))
                return {"data": {"id": "999"}}

            def fake_remember(profile_home, account_id, now=None):
                resolved_flags.append(("remember", in_tx))
                return account_id

            with patch.dict(
                os.environ,
                {"XBOT_USER_ID": "", "XBOT_STATE_DIR": td},
                clear=False,
            ), patch.object(
                store, "transaction", tracked_transaction
            ), patch.object(
                xbot_store, "open_store", guarded_open_store
            ), patch.object(
                xbot_rate_limit, "cached_account_id", fake_cached
            ), patch.object(
                xbot_rate_limit, "remember_account_id", fake_remember
            ), patch.object(
                xbot_xapi, "whoami", fake_whoami
            ):
                ledger = xbot_outbound.OutboundLedger(
                    store=store, profile_home=td, now=lambda: self.clock
                )
            self.assertTrue(resolved_flags)
            self.assertTrue(all(not flag for _name, flag in resolved_flags), resolved_flags)
            actions = ledger.list_actions(request_id="r-backfill-txn")
            self.assertEqual(len(actions), 1)
            self.assertEqual(actions[0]["account_id"], "999")

    def test_reconciliation_accepts_media_only_and_non_reply_items_with_exact_reply(self):
        rid = self.approved_reply_request("2201")
        ledger, action = self.make_reply_action(rid, "2201")
        _claimed, _bound = self.claim_and_bind(ledger, action)
        write_ts = self.clock
        self.clock += 500
        ledger.recover_expired()
        stored = ledger.get_action(action["action_id"])
        self.assertEqual(stored["state"], "unknown")
        exact = {
            "id": "9001",
            "author_id": "999",
            "text": "Exact final reply.",
            "conversation_id": "2201",
            "created_at": _iso(write_ts + 5),
            "referenced_tweets": [{"type": "replied_to", "id": "2201"}],
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        media_only = {
            "id": "9002",
            "author_id": "999",
            "text": "",
            "conversation_id": "2201",
            "created_at": _iso(write_ts + 2),
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        non_reply = {
            "id": "9003",
            "author_id": "999",
            "text": "ordinary post without references",
            "conversation_id": "2201",
            "created_at": _iso(write_ts + 3),
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        with patch.object(
            xbot_xapi,
            "get_user_tweets_page",
            return_value={
                "data": [media_only, non_reply, exact],
                "meta": {"result_count": 3},
            },
        ), patch.object(
            xbot_xapi, "post_tweet", side_effect=AssertionError("no public write")
        ):
            summary = xbot_outbound.reconcile_once(
                ledger=ledger,
                profile_home=self.td,
                run_now=self.clock,
                owner="reconciler-test",
            )
        self.assertEqual(summary["resolved"][0]["state"], "posted", summary)
        resolved = ledger.get_action(action["action_id"])
        self.assertEqual(resolved["state"], "posted")
        self.assertEqual(str(resolved["post_id"]), "9001")

    def test_operator_reply_blank_env_rejects_self_target_and_root_and_fails_closed(self):
        tweets = {
            "1901": (
                {
                    "id": "1901",
                    "author_id": "999",
                    "conversation_id": "1901",
                    "text": "self target",
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                },
                "alice",
                {},
            ),
            "1902": (
                {
                    "id": "1902",
                    "author_id": "42",
                    "conversation_id": "1903",
                    "text": "reply in bot-rooted thread",
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                },
                "alice",
                {},
            ),
            "1903": (
                {
                    "id": "1903",
                    "author_id": "999",
                    "conversation_id": "1903",
                    "text": "bot root",
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                },
                "testbot",
                {},
            ),
        }

        def fetch(tweet_id):
            return tweets[str(tweet_id)]

        with patch.dict(
            os.environ,
            {"XBOT_USER_ID": "", "XBOT_BOT_USERNAME": ""},
            clear=False,
        ), patch.object(
            xbot_xapi, "whoami", return_value={"data": {"id": "999"}}
        ), patch("xbot_worker._fetch_tweet", side_effect=fetch):
            self_target = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "1901", "text": "final text"},
                profile_home=self.td,
                now=self.clock,
            )
            self.assertEqual(self_target["status"], "rejected", self_target)
            self.assertEqual(self_target["reason"], "self_tweet")
            root_target = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "1902", "text": "final text"},
                profile_home=self.td,
                now=self.clock,
            )
            self.assertEqual(root_target["status"], "rejected", root_target)
            self.assertEqual(root_target["reason"], "self_tweet")
        test_store = xbot_store.open_store(profile_home=self.td)
        with test_store.transaction() as conn:
            conn.execute(
                "DELETE FROM meta WHERE profile_id=? AND key='rate_account_id'",
                (test_store.profile_id,),
            )
        with patch.dict(
            os.environ,
            {"XBOT_USER_ID": "", "XBOT_BOT_USERNAME": ""},
            clear=False,
        ), patch.object(
            xbot_xapi,
            "whoami",
            side_effect=xbot_xapi.XApiError("missing credentials"),
        ), patch("xbot_worker._fetch_tweet", side_effect=fetch):
            unknown_identity = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "1902", "text": "final text"},
                profile_home=self.td,
                now=self.clock,
            )
            self.assertEqual(unknown_identity["status"], "rejected", unknown_identity)
            self.assertEqual(
                unknown_identity["reason"], "bot_identity_unavailable"
            )


class PresendDeferralRegressionTest(OutboundRegressionBase):
    def test_defer_prewrite_dispatch_fences_and_never_after_write_started(self):
        rid = self.approved_reply_request("1910")
        ledger, action = self.make_reply_action(rid, "1910")
        claimed_req = self.broker.claim_dispatch(rid, "gw-owner", now=self.clock)
        self.assertIsNotNone(claimed_req)
        claimed = ledger.claim_dispatch(
            action["action_id"], "gw-owner", now=self.clock
        )
        self.assertIsNotNone(claimed)
        store = xbot_store.open_store(profile_home=self.td)
        ok, reason = store.ensure_send_claim(
            "1910",
            author="alice",
            author_id="42",
            max_day=20,
            max_user_day=5,
            event_uuid="",
            now=self.clock,
            allowlist_generation=store.get_allowlist_generation(),
        )
        self.assertTrue(ok, reason)
        self.assertIsNone(
            ledger.defer_prewrite_dispatch(
                action["action_id"],
                "gw-owner",
                claimed["lease_fencing_token"] + 99,
                claimed["version"],
                error="Connection timed out",
                attempts=1,
                now=self.clock,
            )
        )
        self.assertEqual(
            ledger.get_action(action["action_id"])["state"], "dispatching"
        )
        deferred = ledger.defer_prewrite_dispatch(
            action["action_id"],
            "gw-owner",
            claimed["lease_fencing_token"],
            claimed["version"],
            error="Connection timed out",
            attempts=1,
            now=self.clock,
        )
        self.assertIsNotNone(deferred)
        self.assertEqual(deferred["state"], "approved")
        self.assertEqual(deferred["resolution_source"], "pre_send_deferred")
        self.assertIsNone(deferred["write_started_at"])
        self.assertEqual(self.broker.get_request(rid)["status"], "approved")
        self.assertIsNone(store.get_reply_claim("1910"))
        day = xbot_store._utc_day(self.clock)
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertIn(
            "dispatch_deferred",
            [event["event"] for event in ledger.events(action["action_id"])],
        )

        rid2 = self.approved_reply_request("1911")
        ledger2, action2 = self.make_reply_action(rid2, "1911")
        self.broker.claim_dispatch(rid2, "gw-owner", now=self.clock)
        claimed2, bound2 = self.claim_and_bind(
            ledger2, action2, owner="gw-owner"
        )
        self.assertIsNone(
            ledger2.defer_prewrite_dispatch(
                action2["action_id"],
                "gw-owner",
                bound2.get("writer_fencing_token")
                or claimed2["lease_fencing_token"],
                bound2["version"],
                error="Connection timed out",
                attempts=1,
                now=self.clock,
            )
        )
        still = ledger2.get_action(action2["action_id"])
        self.assertEqual(still["state"], "dispatching")
        self.assertIsNotNone(still["write_started_at"])

    def test_defer_prewrite_dispatch_exhaustion_terminal_failed(self):
        rid = self.approved_reply_request("1912")
        ledger, action = self.make_reply_action(rid, "1912")
        self.broker.claim_dispatch(rid, "gw-owner", now=self.clock)
        claimed = ledger.claim_dispatch(
            action["action_id"], "gw-owner", now=self.clock
        )
        self.assertIsNotNone(claimed)
        store = xbot_store.open_store(profile_home=self.td)
        ok, reason = store.ensure_send_claim(
            "1912",
            author="alice",
            author_id="42",
            max_day=20,
            max_user_day=5,
            event_uuid="",
            now=self.clock,
            allowlist_generation=store.get_allowlist_generation(),
        )
        self.assertTrue(ok, reason)
        with store.transaction() as conn:
            cur = conn.execute(
                "UPDATE approval_requests SET presend_attempts=2,"
                " presend_next_attempt_at=0"
                " WHERE profile_id=? AND request_id=?",
                (store.profile_id, rid),
            )
            self.assertEqual(cur.rowcount, 1)
        exhausted = ledger.defer_prewrite_dispatch(
            action["action_id"],
            "gw-owner",
            claimed["lease_fencing_token"],
            claimed["version"],
            error="Connection timed out",
            attempts=2,
            now=self.clock,
        )
        self.assertIsNotNone(exhausted)
        self.assertEqual(exhausted["state"], "failed")
        self.assertEqual(exhausted["error_class"], "dispatch_failed")
        self.assertEqual(exhausted["resolution_source"], "pre_send_exhausted")
        self.assertIsNone(exhausted["write_started_at"])
        self.assertEqual(self.broker.get_request(rid)["status"], "dispatch_failed")
        claim = store.get_reply_claim("1912")
        self.assertEqual(claim["status"], "failed")
        self.assertEqual(int(claim["counted"]), 0)
        self.assertEqual(int(claim["send_started"]), 0)
        day = xbot_store._utc_day(self.clock)
        self.assertEqual(store.usage_count("reply", "", day), 0)

    def test_deferred_request_concurrent_claim_single_winner(self):
        rid = self.approved_reply_request("1913")
        ledger, action = self.make_reply_action(rid, "1913")
        self.broker.claim_dispatch(rid, "gw-owner", now=self.clock)
        claimed = ledger.claim_dispatch(
            action["action_id"], "gw-owner", now=self.clock
        )
        self.assertIsNotNone(claimed)
        store = xbot_store.open_store(profile_home=self.td)
        deferred = ledger.defer_prewrite_dispatch(
            action["action_id"],
            "gw-owner",
            claimed["lease_fencing_token"],
            claimed["version"],
            error="Connection timed out",
            attempts=1,
            now=self.clock,
        )
        self.assertIsNotNone(deferred)
        self.assertEqual(deferred["state"], "approved")
        retry_now = self.clock + 10
        barrier = threading.Barrier(2)
        results = []
        lock = threading.Lock()

        def worker(owner):
            broker = xbot_approval.ApprovalBroker(
                state_dir=self.td, now=lambda: retry_now
            )
            try:
                barrier.wait(timeout=5)
                got = broker.claim_dispatch(rid, owner, now=retry_now)
            except Exception as exc:  # noqa: BLE001
                got = exc
            with lock:
                results.append(got)

        threads = [
            threading.Thread(target=worker, args=(f"retry-{index}",))
            for index in range(2)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(10)
        winners = [item for item in results if isinstance(item, dict)]
        self.assertEqual(len(winners), 1, results)
        winner_owner = str(winners[0].get("dispatch_owner") or "")
        self.assertTrue(winner_owner)
        self.assertEqual(self.broker.get_request(rid)["status"], "dispatching")
        # The released action lease also admits exactly one concurrent claimer.
        action_barrier = threading.Barrier(2)
        action_results = []

        def action_worker():
            local_ledger = self.ledger()
            try:
                action_barrier.wait(timeout=5)
                got = local_ledger.claim_dispatch(
                    action["action_id"], winner_owner, now=retry_now
                )
            except Exception as exc:  # noqa: BLE001
                got = exc
            with lock:
                action_results.append(got)

        action_threads = [threading.Thread(target=action_worker) for _ in range(2)]
        for thread in action_threads:
            thread.start()
        for thread in action_threads:
            thread.join(10)
        action_winners = [item for item in action_results if isinstance(item, dict)]
        self.assertEqual(len(action_winners), 1, action_results)
        self.assertEqual(
            self.ledger().get_action(action["action_id"])["state"], "dispatching"
        )

    def test_gate_retry_renews_lease_and_blocks_recover_expired_race(self):
        rid = self.approved_reply_request("1914")
        ledger, action = self.make_reply_action(rid, "1914")
        self.broker.claim_dispatch(rid, "gw-owner", now=self.clock)
        claimed = ledger.claim_dispatch(
            action["action_id"], "gw-owner", now=self.clock
        )
        self.assertIsNotNone(claimed)
        recovered_during_gate = []

        def gate(_action):
            # Simulate a worst-case slow pre-send gate: sleep past half the
            # original lease, renew, then sleep past the original lease TTL.
            self.clock += 80
            xbot_outbound.renew_gate_lease_if_active()
            self.clock += 80
            recovered_during_gate.extend(
                self.ledger().recover_expired(now=self.clock)
            )
            return {
                "ok": False,
                "reason": "Connection timed out",
                "retryable": True,
                "attempts": 1,
            }

        deferred = ledger.bind_args_and_begin_write(
            action["action_id"],
            "gw-owner",
            claimed["lease_fencing_token"],
            claimed["version"],
            scope=action["scope"],
            args=action["args"],
            account_id=action["account_id"],
            gate_revalidator=gate,
            now=self.clock,
        )
        self.assertEqual(recovered_during_gate, [])
        self.assertIsNotNone(deferred)
        self.assertEqual(deferred["state"], "approved")
        self.assertEqual(deferred["resolution_source"], "pre_send_deferred")
        self.assertIsNone(deferred["write_started_at"])
        self.assertEqual(self.broker.get_request(rid)["status"], "approved")

    def test_pre_send_deferred_action_ttl_alignment_terminalizes_both(self):
        rid = self.approved_reply_request("1915")
        ledger, action = self.make_reply_action(rid, "1915")
        self.broker.claim_dispatch(rid, "gw-owner", now=self.clock)
        claimed = ledger.claim_dispatch(
            action["action_id"], "gw-owner", now=self.clock
        )
        self.assertIsNotNone(claimed)
        store = xbot_store.open_store(profile_home=self.td)
        ok, reason = store.ensure_send_claim(
            "1915",
            author="alice",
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
            claimed["lease_fencing_token"],
            claimed["version"],
            error="Connection timed out",
            attempts=1,
            now=self.clock,
        )
        self.assertIsNotNone(deferred)
        self.assertEqual(deferred["resolution_source"], "pre_send_deferred")
        self.assertEqual(self.broker.get_request(rid)["status"], "approved")
        self.clock += 301
        recovered = ledger.recover_expired(now=self.clock)
        self.assertEqual(len(recovered), 1)
        failed = recovered[0]
        self.assertEqual(failed["action_id"], action["action_id"])
        self.assertEqual(failed["state"], "failed")
        self.assertEqual(failed["error_class"], "dispatch_failed")
        self.assertEqual(failed["resolution_source"], "approval_state")
        self.assertIn("dispatch_failed", failed["error_detail"])
        self.assertIsNone(failed["write_started_at"])
        request = self.broker.get_request(rid)
        self.assertEqual(request["status"], "dispatch_failed")
        self.assertIn("ttl_expired=true", request["error"])
        claim = store.get_reply_claim("1915")
        if claim is not None:
            self.assertEqual(claim["status"], "failed")
            self.assertEqual(int(claim["counted"]), 0)
            self.assertEqual(int(claim["send_started"]), 0)
        day = xbot_store._utc_day(self.clock)
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "42", day), 0)


if __name__ == "__main__":
    unittest.main()
