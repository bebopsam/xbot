"""Offline integration tests for outbound reconciliation, xapi read helpers, and CLI surfacing."""
from __future__ import annotations

import io
import json
import os
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_approval
import xbot_outbound
import xbot_xapi


def _env(td):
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
        "XBOT_APPROVAL_MAX_PENDING": "20",
        "XBOT_APPROVAL_AUDIT_MAX": "100",
        "XBOT_BOT_USERNAME": "testbot",
        "XBOT_USER_ID": "999",
        "XBOT_DRY_RUN": "0",
        "XBOT_ALLOWLIST": "alice",
    }


def _iso(ts):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(int(ts)))


class OutboundIntegrationBase(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self.clock = 1700000000
        self._env = patch.dict(os.environ, _env(self.td), clear=False)
        self._env.start()
        self.broker = xbot_approval.ApprovalBroker(
            state_dir=self.td, now=lambda: self.clock
        )

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def _approved_request(self, kind, tweet_id):
        created = self.broker.create_request(
            kind,
            tweet_id,
            event_uuid=f"evt-{tweet_id}",
            author_id="42",
            author_username="alice",
            conversation_id=tweet_id,
            trigger="poll",
            now=self.clock,
        )
        rid = created["request"]["request_id"]
        self.broker.claim_delivery(rid, "test", now=self.clock)
        self.broker.attach_deliveries(
            rid,
            [
                {
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": f"$evt-{tweet_id}",
                    "status": "sent",
                }
            ],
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
                    "message_id": f"$evt-{tweet_id}",
                },
                now=self.clock,
            )["ok"]
        )
        return rid

    def _unknown_reply_action(self, tweet_id="701", text="Exact final reply."):
        rid = self._approved_request("reply", tweet_id)
        ledger = xbot_outbound.OutboundLedger(state_dir=self.td, now=lambda: self.clock)
        action = ledger.create_action(
            action_kind="mention_reply",
            action_source="approval",
            request_id=rid,
            account_id="999",
            claim_key=f"reply:{rid}:{tweet_id}",
            target_tweet_id=tweet_id,
            author_id="42",
            author_username="alice",
            conversation_id=tweet_id,
            scope={
                "kind": "outbound",
                "account_id": "999",
                "target_tweet_id": tweet_id,
                "author_id": "42",
                "author_username": "alice",
                "conversation_id": tweet_id,
            },
            args={"text": text, "tweet_id": tweet_id},
            now=self.clock,
        )
        claimed = ledger.claim_dispatch(action["action_id"], "owner-a", now=self.clock)
        self.assertIsNotNone(claimed)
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
        write_ts = self.clock
        self.clock += 10000
        ledger.recover_expired(now=self.clock)
        stored = ledger.get_action(action["action_id"])
        self.assertEqual(stored["state"], "unknown")
        return ledger, stored, write_ts

    def _unknown_like_action(self, tweet_id="2011", kind="like"):
        rid = self._approved_request("like", tweet_id)
        ledger = xbot_outbound.OutboundLedger(state_dir=self.td, now=lambda: self.clock)
        action = ledger.create_action(
            action_kind=kind,
            action_source="approval",
            request_id=rid,
            account_id="999",
            claim_key=f"{kind}:999:{tweet_id}",
            target_tweet_id=tweet_id,
            author_id="42",
            author_username="alice",
            conversation_id=tweet_id,
            scope={
                "kind": "outbound",
                "account_id": "999",
                "target_tweet_id": tweet_id,
                "author_id": "42",
                "author_username": "alice",
                "conversation_id": tweet_id,
            },
            args={"tweet_id": tweet_id},
            now=self.clock,
        )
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
        self.clock += 10000
        ledger.recover_expired(now=self.clock)
        stored = ledger.get_action(action["action_id"])
        self.assertEqual(stored["state"], "unknown")
        return ledger, stored


class ReconcilerTest(OutboundIntegrationBase):
    def test_reply_reconciliation_resolves_posted_from_complete_official_read(self):
        ledger, action, write_ts = self._unknown_reply_action("701", "Exact final reply.")
        tweet = {
            "id": "9001",
            "author_id": "999",
            "text": "Exact final reply.",
            "conversation_id": "701",
            "created_at": _iso(write_ts + 5),
            "referenced_tweets": [{"type": "replied_to", "id": "701"}],
        }
        with patch.object(
            xbot_xapi,
            "get_user_tweets_page",
            return_value={"data": [tweet], "meta": {"result_count": 1}},
        ) as read, patch.object(
            xbot_xapi, "post_tweet", side_effect=AssertionError("reconciler must never write")
        ):
            summary = xbot_outbound.reconcile_once(
                ledger=ledger,
                profile_home=self.td,
                run_now=self.clock,
                owner="reconciler-test",
            )
        self.assertEqual(read.call_count, 1)
        query = read.call_args.kwargs
        self.assertNotIn("exclude", query)
        self.assertEqual(summary["checked"], 1)
        self.assertEqual(summary["resolved"][0]["state"], "posted")
        stored = ledger.get_action(action["action_id"])
        self.assertEqual(stored["state"], "posted")
        self.assertEqual(str(stored["post_id"]), "9001")
        request_id = stored["request_id"]
        self.assertEqual(self.broker.get_request(request_id)["status"], "dispatched")

    def test_partial_reply_read_stays_unknown_and_backs_off(self):
        ledger, action, _write_ts = self._unknown_reply_action("702", "Final.")
        with patch.object(
            xbot_xapi,
            "get_user_tweets_page",
            side_effect=xbot_xapi.XApiError("HTTP 429", status=429),
        ) as read:
            summary = xbot_outbound.reconcile_once(
                ledger=ledger,
                profile_home=self.td,
                run_now=self.clock,
                owner="reconciler-test",
                base_backoff=30,
            )
        self.assertEqual(read.call_count, 1)
        self.assertEqual(summary["checked"], 1)
        self.assertEqual(summary["deferred"][0]["reason"], "read_errors")
        stored = ledger.get_action(action["action_id"])
        self.assertEqual(stored["state"], "unknown")
        self.assertGreater(stored["next_reconcile_at"], self.clock)
        # Not eligible again until after the recorded backoff.
        self.assertEqual(ledger.list_reconcilable(now=self.clock), [])
        self.assertEqual(ledger.list_reconcilable(now=stored["next_reconcile_at"] + 1)[0]["action_id"], action["action_id"])

    def test_like_reconciliation_requires_like_read_scope_and_target_readability(self):
        ledger, action = self._unknown_like_action("2011")
        with patch("xbot_oauth2.load_tokens", return_value={"scope": "tweet.read"}), patch.object(
            xbot_xapi, "get_liked_tweets", side_effect=AssertionError("no read without like.read")
        ):
            summary = xbot_outbound.reconcile_once(
                ledger=ledger,
                profile_home=self.td,
                run_now=self.clock,
                owner="reconciler-test",
            )
        self.assertEqual(summary["deferred"][0]["reason"], "missing_like_read_scope")
        self.assertEqual(ledger.get_action(action["action_id"])["state"], "unknown")
        # Complete like.read evidence with readable target resolves posted.
        self.clock = ledger.get_action(action["action_id"])["next_reconcile_at"] + 1
        with patch(
            "xbot_oauth2.load_tokens",
            return_value={"scope": "tweet.read like.read users.read"},
        ), patch.object(
            xbot_xapi,
            "get_liked_tweets",
            return_value={
                "data": [
                    {
                        "id": "2011",
                        "author_id": "42",
                        "text": "liked tweet",
                        "conversation_id": "2011",
                        "created_at": _iso(self.clock),
                        "referenced_tweets": [],
                    }
                ],
                "meta": {"result_count": 1},
            },
        ), patch.object(
            xbot_xapi,
            "get_tweets_by_ids",
            return_value={
                "data": [
                    {
                        "id": "2011",
                        "author_id": "42",
                        "text": "liked tweet",
                        "conversation_id": "2011",
                        "created_at": _iso(self.clock),
                        "referenced_tweets": [],
                    }
                ],
                "meta": {"result_count": 1},
            },
        ):
            summary2 = xbot_outbound.reconcile_once(
                ledger=ledger,
                profile_home=self.td,
                run_now=self.clock,
                owner="reconciler-test",
            )
        self.assertEqual(summary2["resolved"][0]["state"], "posted")
        self.assertEqual(ledger.get_action(action["action_id"])["state"], "posted")


class XApiHelperTest(unittest.TestCase):
    def test_read_helper_queries_and_error_structure(self):
        seen = []

        def fake_request(method, path, query=None, json_body=None, **opts):
            seen.append((method, path, dict(query or {}), opts))
            return {"data": [], "meta": {}}

        with patch.object(xbot_xapi, "request", fake_request):
            xbot_xapi.get_user_tweets_page(
                "42", max_results=100, since_id="9", start_time="2026-01-01T00:00:00Z",
                end_time="2026-01-01T01:00:00Z", pagination_token="next",
            )
            xbot_xapi.get_liked_tweets("42", max_results=50, pagination_token="p2")
            xbot_xapi.get_tweets_by_ids(["1", "2"])
            xbot_xapi.search_recent("from:bot", max_results=10)
        path0, query0 = seen[0][1], seen[0][2]
        self.assertEqual(path0, "/users/42/tweets")
        self.assertNotIn("exclude", query0)
        self.assertEqual(query0["since_id"], "9")
        self.assertEqual(query0["pagination_token"], "next")
        self.assertIn("created_at", query0["tweet.fields"])
        self.assertIn("entities", query0["tweet.fields"])
        self.assertEqual(seen[1][1], "/users/42/liked_tweets")
        self.assertEqual(seen[1][2]["pagination_token"], "p2")
        self.assertEqual(seen[2][1], "/tweets")
        self.assertEqual(seen[2][2]["ids"], "1,2")
        self.assertEqual(seen[3][1], "/tweets/search/recent")
        self.assertEqual(seen[3][2]["max_results"], 10)
        with self.assertRaises(xbot_xapi.XApiError):
            xbot_xapi.get_tweets_by_ids([])
        with self.assertRaises(xbot_xapi.XApiError):
            xbot_xapi.get_tweets_by_ids([str(i) for i in range(101)])

        err = xbot_xapi.XApiError(
            "HTTP 503",
            status=503,
            body="secret access_token=abc123456789",
            x_request_id="req-1",
            retry_after=12,
            headers={"X-Request-Id": "req-1", "Retry-After": "12"},
            phase="after_send",
            action="post",
            mutating=True,
        )
        self.assertEqual(err.status, 503)
        self.assertEqual(err.headers["x-request-id"], "req-1")
        self.assertEqual(err.x_request_id, "req-1")
        self.assertEqual(err.retry_after, 12)
        self.assertNotIn("abc123456789", str(err.body))
        self.assertTrue(err.after_send)


class UnknownCliDisplayTest(OutboundIntegrationBase):
    def test_cli_show_surfaces_unknown_outbound_and_no_replay_notice(self):
        ledger, action, _write_ts = self._unknown_reply_action("801", "Final.")
        rid = action["request_id"]
        out = io.StringIO()
        with redirect_stdout(out), redirect_stderr(out):
            code = xbot_approval.main(["--state-dir", self.td, "show", rid])
        self.assertEqual(code, 0)
        text = out.getvalue()
        self.assertIn("status: unknown", text)
        self.assertIn("outbound:", text)
        self.assertIn("state=unknown", text)
        self.assertIn("reconciliation:", text)
        self.assertIn("never auto-replayed", text)
        listed = io.StringIO()
        with redirect_stdout(listed), redirect_stderr(listed):
            code2 = xbot_outbound.main(["--state-dir", self.td, "--json", "list", "--state", "unknown"])
        self.assertEqual(code2, 0)
        rows = json.loads(listed.getvalue())
        self.assertEqual(rows[0]["action_id"], action["action_id"])


if __name__ == "__main__":
    unittest.main()
