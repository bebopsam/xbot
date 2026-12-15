"""Tests for xbot_events: normalization and the enforcement gates."""
import os
import sys
import unittest
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_events  # noqa: E402


def event(etype, user, tweet_id="111"):
    return {
        "data": {
            "event_type": etype,
            "event_uuid": "evt-1",
            "filter": {"user_id": "1"},
            "payload": {"id": tweet_id, "author_id": "42", "text": "@bot hi"},
            "includes": {"users": [{"id": "42", "username": user}]},
        }
    }


class StreamParserTest(unittest.TestCase):
    def test_parses_sse_and_ndjson(self):
        lines = [
            b": keepalive\n",
            b"\n",
            b'data: {"event_type":"post.mention.create"}\n',
            b"data: [DONE]\n",
            b'{"event_type":"post.reply.create"}\n',
            b"not json\n",
        ]
        self.assertEqual(
            list(xbot_events.iter_stream_events(lines)),
            [
                {"event_type": "post.mention.create"},
                {"event_type": "post.reply.create"},
            ],
        )

    def test_event_mentions_data_flattens_wrapped_includes(self):
        raw = event("post.mention.create", "alice")
        raw["data"]["includes"]["users"] = [{"data": {"id": "42", "username": "alice"}}]
        data = xbot_events.event_mentions_data(raw)
        self.assertEqual(data["data"][0]["id"], "111")
        self.assertEqual(data["includes"]["users"][0]["username"], "alice")


class NormalizeTest(unittest.TestCase):
    def test_extracts_fields(self):
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        self.assertEqual(n["event_type"], "post.mention.create")
        self.assertEqual(n["tweet_id"], "111")
        self.assertEqual(n["author_username"], "alice")
        self.assertEqual(n["author_id"], "42")

    def test_survives_garbage(self):
        n = xbot_events.normalize_event({"nonsense": True})
        self.assertEqual(n["event_type"], "")
        self.assertEqual(n["tweet_id"], "")

    def test_reads_documented_payload_and_includes(self):
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        self.assertEqual(n["tweet_id"], "111")
        self.assertEqual(n["author_username"], "alice")

    def test_accepts_wrapped_user_objects(self):
        raw = event("post.mention.create", "alice")
        raw["data"]["includes"]["users"] = [{"data": {"id": "42", "username": "alice"}}]
        n = xbot_events.normalize_event(raw)
        self.assertEqual(n["author_username"], "alice")

    def test_extracts_parent_post_from_includes(self):
        raw = event("post.reply.create", "alice")
        raw["data"]["payload"]["conversation_id"] = "1"
        raw["data"]["payload"]["referenced_tweets"] = [
            {"type": "replied_to", "id": "999"}
        ]
        raw["data"]["includes"]["tweets"] = [
            {"id": "999", "author_id": "77", "text": "the parent post"}
        ]
        raw["data"]["includes"]["users"].append({"id": "77", "username": "parentuser"})
        n = xbot_events.normalize_event(raw)
        self.assertEqual(n["parent_tweet_id"], "999")
        self.assertEqual(n["parent_author"], "parentuser")
        self.assertEqual(n["parent_text"], "the parent post")

    def test_missing_includes_is_not_actionable(self):
        raw = event("post.mention.create", "alice")
        del raw["data"]["includes"]
        n = xbot_events.normalize_event(raw)
        self.assertEqual(n["author_username"], "")
        ok, reason = xbot_events.is_actionable(n, {"allowlist": ["alice"]})
        self.assertFalse(ok)
        self.assertIn("author", reason)


class EnforcementTest(unittest.TestCase):
    def test_empty_allowlist_replies_to_nobody(self):
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        ok, reason = xbot_events.is_actionable(n, {"allowlist": []})
        self.assertFalse(ok)
        self.assertIn("allowlist", reason)

    def test_allowlisted_author_is_actionable(self):
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        ok, _ = xbot_events.is_actionable(n, {"allowlist": ["alice"]})
        self.assertTrue(ok)

    def test_other_author_is_rejected(self):
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        ok, _ = xbot_events.is_actionable(n, {"allowlist": ["someoneelse"]})
        self.assertFalse(ok)

    def test_reply_event_is_actionable(self):
        n = xbot_events.normalize_event(event("post.reply.create", "alice"))
        ok, _ = xbot_events.is_actionable(n, {"allowlist": ["alice"]})
        self.assertTrue(ok)

    def test_plain_post_is_not_actionable(self):
        n = xbot_events.normalize_event(event("post.create", "alice"))
        ok, reason = xbot_events.is_actionable(n, {"allowlist": ["alice"]})
        self.assertFalse(ok)
        self.assertIn("event type", reason)

    def test_parent_context_is_passed_to_draft(self):
        raw = event("post.reply.create", "alice")
        raw["data"]["payload"]["conversation_id"] = "1"
        raw["data"]["payload"]["referenced_tweets"] = [
            {"type": "replied_to", "id": "999"}
        ]
        raw["data"]["includes"]["tweets"] = [
            {"id": "999", "author_id": "77", "text": "the parent post"}
        ]
        raw["data"]["includes"]["users"].append({"id": "77", "username": "parentuser"})
        n = xbot_events.normalize_event(raw)
        cfg = {
            "allowlist": ["alice"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": True,
            "allow_urls": False,
        }
        state = {
            "counts": {},
            "per_user_day": {},
            "replied_ids": [],
            "seen_event_uuids": [],
        }
        seen = {}

        def fake(text, author, thread=None, media=None):
            seen.update(text=text, author=author, thread=thread, media=media)
            return "ok"

        with patch.object(xbot_events.xbot_worker, "generate_reply", fake), patch.object(
            xbot_events.xbot_worker,
            "_fetch_tweet",
            return_value=({"id": "1"}, "alice", {}),
        ), patch.object(xbot_events.xbot_state, "save", lambda state: None):
            result = xbot_events.handle_event(n, cfg, state=state)
        self.assertTrue(result["handled"])
        self.assertEqual(seen["thread"][0]["text"], "the parent post")
        self.assertEqual(seen["thread"][0]["author"], "parentuser")
        self.assertEqual(seen["media"], [])

    def test_owner_thread_gate_is_enforced_on_event_path(self):
        raw = event("post.reply.create", "alice")
        raw["data"]["payload"]["conversation_id"] = "999"
        raw["data"]["payload"]["referenced_tweets"] = [{"type": "replied_to", "id": "999"}]
        n = xbot_events.normalize_event(raw)
        cfg = {
            "allowlist": ["alice"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": True,
            "allow_urls": False,
        }
        state = {
            "counts": {},
            "per_user_day": {},
            "replied_ids": [],
            "seen_event_uuids": [],
        }
        with patch.object(
            xbot_events.xbot_worker,
            "_fetch_tweet",
            return_value=({"id": "999"}, "stranger", {}),
        ):
            result = xbot_events.handle_event(n, cfg, state=state)
        self.assertFalse(result["handled"])
        self.assertIn("not the operator", result["reason"])

    def test_event_path_honors_allow_urls(self):
        raw = event("post.mention.create", "alice")
        n = xbot_events.normalize_event(raw)
        state = {
            "counts": {},
            "per_user_day": {},
            "replied_ids": [],
            "seen_event_uuids": [],
        }
        for allow, expected in ((False, None), (True, "https://example.com/x")):
            cfg = {
                "allowlist": ["alice"],
                "max_day": 20,
                "max_user_day": 1,
                "dry_run": True,
                "allow_urls": allow,
            }
            fresh_state = {
                "counts": {},
                "per_user_day": {},
                "replied_ids": [],
                "seen_event_uuids": [],
            }
            with patch.object(
                xbot_events.xbot_worker,
                "generate_reply",
                return_value="link https://example.com/x",
            ), patch.object(xbot_events.xbot_state, "save", lambda state: None):
                result = xbot_events.handle_event(n, cfg, state=fresh_state)
            self.assertTrue(result["handled"])
            if allow:
                self.assertIn(expected, result["text"])
            else:
                self.assertNotIn("https://", result["text"])

    def test_daily_ceiling_blocks_event_path(self):
        cfg = {
            "allowlist": ["alice"],
            "max_day": 1,
            "max_user_day": 1,
            "dry_run": True,
            "allow_urls": False,
        }
        state = {
            "counts": {"replies": 1},
            "per_user_day": {},
            "replied_ids": [],
            "seen_event_uuids": [],
        }
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        res = xbot_events.handle_event(n, cfg, state=state)
        self.assertFalse(res["handled"])
        self.assertIn("daily", res["reason"])


class ApprovalEventTest(unittest.TestCase):
    def test_non_allowlisted_event_records_pending_without_llm_or_post(self):
        import os
        import tempfile

        import xbot_approvals

        raw = event("post.mention.create", "stranger", tweet_id="901")
        raw["data"]["payload"]["text"] = "untrusted body"
        norm = xbot_events.normalize_event(raw)
        with tempfile.TemporaryDirectory() as td:
            cfg = {
                "allowlist": ["alice"],
                "max_day": 20,
                "max_user_day": 1,
                "dry_run": False,
                "allow_urls": False,
                "approval_enabled": True,
                "approval_config": {
                    "mode": "on",
                    "enabled": True,
                    "valid": True,
                    "errors": [],
                    "targets": ("matrix",),
                    "identities": {
                        "matrix": {
                            "platform": "matrix",
                            "user_id": "@operator:test",
                            "chat_id": "!ops:test",
                        }
                    },
                    "ttl": 60,
                    "max_pending": 20,
                    "max_records": 1000,
                    "max_audit": 5000,
                },
            }
            state = {
                "counts": {},
                "per_user_day": {},
                "replied_ids": [],
                "seen_event_uuids": [],
                "claims": {},
            }
            delivered = []

            def delivery(request, prompt):
                delivered.append(prompt)
                return {"ok": True}

            with patch.dict(os.environ, {"XBOT_STATE_DIR": td}, clear=False), patch.object(
                xbot_events.xbot_worker, "generate_reply"
            ) as llm, patch.object(
                xbot_events.xbot_worker.xbot_xapi, "post_tweet"
            ) as post:
                result = xbot_events.handle_event(
                    norm, cfg, state=state, approval_delivery=delivery
                )
            self.assertFalse(result["handled"])
            self.assertEqual(result["reason"], "approval requested")
            llm.assert_not_called()
            post.assert_not_called()
            self.assertEqual(state["counts"], {})
            self.assertEqual(state["per_user_day"], {})
            self.assertEqual(state["replied_ids"], [])
            self.assertEqual(state["seen_event_uuids"], [])
            self.assertEqual(len(delivered), 1)
            self.assertIn("UNTRUSTED TWEET TEXT", delivered[0])
            records = xbot_approvals.ApprovalBroker(
                config=cfg["approval_config"],
                db_path=os.path.join(td, "approvals.sqlite3"),
            ).list_requests(limit=10)
            self.assertEqual(len(records), 1)
            self.assertEqual(records[0]["status"], "pending")
            self.assertEqual(records[0]["text"], "untrusted body")

    def test_event_path_without_live_transport_fails_closed(self):
        import os
        import tempfile

        import xbot_approvals

        raw = event("post.mention.create", "stranger", tweet_id="902")
        norm = xbot_events.normalize_event(raw)
        with tempfile.TemporaryDirectory() as td:
            cfg = {
                "allowlist": ["alice"],
                "max_day": 20,
                "max_user_day": 1,
                "dry_run": False,
                "allow_urls": False,
                "approval_enabled": True,
                "approval_config": {
                    "mode": "on",
                    "enabled": True,
                    "valid": True,
                    "errors": [],
                    "targets": ("matrix",),
                    "identities": {
                        "matrix": {
                            "platform": "matrix",
                            "user_id": "@operator:test",
                            "chat_id": "!ops:test",
                        }
                    },
                    "ttl": 60,
                    "max_pending": 20,
                    "max_records": 1000,
                    "max_audit": 5000,
                },
            }
            state = {
                "counts": {},
                "per_user_day": {},
                "replied_ids": [],
                "seen_event_uuids": [],
                "claims": {},
            }
            with patch.dict(os.environ, {"XBOT_STATE_DIR": td}, clear=False), patch.object(
                xbot_events.xbot_worker, "generate_reply"
            ) as llm, patch.object(
                xbot_events.xbot_worker.xbot_xapi, "post_tweet"
            ) as post:
                result = xbot_events.handle_event(norm, cfg, state=state)
            self.assertFalse(result["handled"])
            self.assertEqual(result["reason"], "approval delivery failed")
            llm.assert_not_called()
            post.assert_not_called()
            self.assertEqual(state["counts"], {})
            records = xbot_approvals.ApprovalBroker(
                config=cfg["approval_config"],
                db_path=os.path.join(td, "approvals.sqlite3"),
            ).list_requests(limit=10)
            self.assertEqual(len(records), 1)
            self.assertEqual(records[0]["status"], "delivery_failed")


if __name__ == "__main__":
    unittest.main()
