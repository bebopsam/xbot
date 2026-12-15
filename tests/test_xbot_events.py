"""Tests for xbot_events: normalization and the enforcement gates."""
import os
import sys
import tempfile
import unittest
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_events  # noqa: E402
import xbot_store  # noqa: E402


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
    """Keep handle_event off the real ~/.hermes state and lock files."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = self._tmp.name
        self.fake_home = os.path.join(self.tmp, "home")
        self.state_dir = os.path.join(self.tmp, "state")
        os.makedirs(self.fake_home)
        self._env = patch.dict(
            os.environ,
            {
                "HOME": self.fake_home,
                "HERMES_HOME": os.path.join(self.fake_home, ".hermes"),
                "XBOT_STATE_DIR": self.state_dir,
            },
            clear=False,
        )
        self._env.start()
        self._profile = patch.object(
            xbot_events.xbot_settings,
            "default_profile_home",
            return_value=os.path.join(self.fake_home, ".hermes"),
        )
        self._profile.start()

    def tearDown(self):
        self._profile.stop()
        self._env.stop()
        self._tmp.cleanup()

    def test_handle_event_keeps_state_under_the_isolated_state_dir(self):
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        cfg = {
            "allowlist": ["alice"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": True,
            "allow_urls": False,
        }
        with patch.object(
            xbot_events.xbot_worker, "generate_reply", return_value="ok"
        ):
            result = xbot_events.handle_event(n, cfg)
        self.assertTrue(result["handled"])
        self.assertTrue(os.path.exists(os.path.join(self.state_dir, "xbot.sqlite3")))
        self.assertFalse(os.path.exists(os.path.join(self.state_dir, "state.json")))
        self.assertFalse(os.path.exists(os.path.join(self.fake_home, ".hermes")))
        store = xbot_store.open_store(
            profile_home=os.path.join(self.fake_home, ".hermes")
        )
        with store.read() as conn:
            self.assertEqual(
                conn.execute(
                    "SELECT count(*) FROM reply_claims WHERE profile_id=?",
                    (store.profile_id,),
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                conn.execute(
                    "SELECT count(*) FROM usage_counters WHERE profile_id=?",
                    (store.profile_id,),
                ).fetchone()[0],
                0,
            )

    def test_handle_event_honors_direct_replies_and_claims_dedupe(self):
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        cfg = {
            "allowlist": ["alice"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": True,
            "allow_urls": False,
        }
        for kind, expected in (
            ("replied", "already replied"),
            ("claimed", "already claimed"),
        ):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as td:
                store = xbot_store.open_store(state_dir=td)
                if kind == "replied":
                    store.record_reply("111", author="alice", reply_id="9")
                else:
                    store.claim_mention(
                        "111",
                        author="alice",
                        event_uuid="",
                        max_day=20,
                        max_user_day=5,
                    )
                with patch.object(
                    xbot_events.xbot_worker, "owner_thread_check"
                ) as owner:
                    result = xbot_events.handle_event(n, cfg, store=store)
                self.assertFalse(result["handled"])
                self.assertEqual(result["reason"], expected)
                owner.assert_not_called()

    def test_non_allowlisted_direct_reply_path_skips_approval_request(self):
        raw = event("post.mention.create", "stranger")
        n = xbot_events.normalize_event(raw)
        cfg = {"allowlist": ["alice"], "max_day": 20, "max_user_day": 1, "dry_run": False}
        with tempfile.TemporaryDirectory() as td:
            store = xbot_store.open_store(state_dir=td)
            store.record_reply("111", author="stranger", reply_id="9")
            with patch.object(
                xbot_events.xbot_approval, "submit_reply_request"
            ) as submit, patch.object(
                xbot_events.xbot_worker, "owner_thread_check"
            ) as owner:
                result = xbot_events.handle_event(n, cfg, store=store)
        self.assertFalse(result["handled"])
        self.assertEqual(result["reason"], "already replied")
        submit.assert_not_called()
        owner.assert_not_called()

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
        seen = {}

        def fake(text, author, thread=None, media=None, quoted=None):
            seen.update(text=text, author=author, thread=thread, media=media, quoted=quoted)
            return "ok"

        with patch.object(xbot_events.xbot_worker, "generate_reply", fake), patch.object(
            xbot_events.xbot_worker,
            "_fetch_tweet",
            return_value=({"id": "1"}, "alice", {}),
        ):
            result = xbot_events.handle_event(
                n, cfg, store=xbot_store.open_store(state_dir=tempfile.mkdtemp())
            )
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
        with patch.object(
            xbot_events.xbot_worker,
            "_fetch_tweet",
            return_value=({"id": "999"}, "stranger", {}),
        ):
            result = xbot_events.handle_event(
                n, cfg, store=xbot_store.open_store(state_dir=tempfile.mkdtemp())
            )
        self.assertFalse(result["handled"])
        self.assertIn("not the operator", result["reason"])

    def test_event_path_honors_allow_urls(self):
        raw = event("post.mention.create", "alice")
        n = xbot_events.normalize_event(raw)
        for allow, expected in ((False, None), (True, "https://example.com/x")):
            cfg = {
                "allowlist": ["alice"],
                "max_day": 20,
                "max_user_day": 1,
                "dry_run": True,
                "allow_urls": allow,
            }
            with patch.object(
                xbot_events.xbot_worker,
                "generate_reply",
                return_value="link https://example.com/x",
            ):
                result = xbot_events.handle_event(
                    n, cfg, store=xbot_store.open_store(state_dir=tempfile.mkdtemp())
                )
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
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        store = xbot_store.open_store(state_dir=tempfile.mkdtemp())
        seed = store.claim_mention(
            "seed-id",
            author="other",
            event_uuid="seed-evt",
            max_day=10,
            max_user_day=10,
        )
        self.assertTrue(seed.ok)
        res = xbot_events.handle_event(n, cfg, store=store)
        self.assertFalse(res["handled"])
        self.assertIn("daily", res["reason"])


class ApprovalCandidatesDedupeTest(unittest.TestCase):
    def setUp(self):
        self.cfg = {"allowlist": ["alice"]}
        self.data = {
            "data": [
                {
                    "id": "111",
                    "author_id": "42",
                    "conversation_id": "111",
                    "text": "hi @bot",
                }
            ],
            "includes": {"users": [{"id": "42", "username": "stranger"}]},
        }

    def test_taken_mentions_skip_owner_check_and_submission(self):
        for kind in ("replied", "claim", "direct"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as td:
                store = xbot_store.open_store(state_dir=td)
                if kind == "replied":
                    store.record_reply("111", author="stranger", reply_id="9")
                elif kind == "claim":
                    store.claim_mention(
                        "111",
                        author="stranger",
                        event_uuid="",
                        max_day=20,
                        max_user_day=5,
                    )
                else:
                    self.assertEqual(
                        store.claim_operator_reply(
                            "111",
                            author="stranger",
                            request_id="r-direct",
                            max_day=20,
                            max_user_day=5,
                            cooldown_seconds=0,
                        ),
                        "",
                    )
                    store.complete_operator_reply("111", "9", author="stranger")
                with patch.object(
                    xbot_events.xbot_worker, "owner_thread_check"
                ) as owner:
                    candidates = xbot_events.approval_candidates(
                        self.cfg, store, self.data, bot_username="testbot"
                    )
                self.assertEqual(candidates, [])
                owner.assert_not_called()

    def test_taken_allowlisted_mention_in_third_party_thread_is_skipped(self):
        data = {
            "data": [
                {
                    "id": "112",
                    "author_id": "42",
                    "conversation_id": "999",
                    "referenced_tweets": [{"type": "replied_to", "id": "999"}],
                    "text": "hi @bot",
                }
            ],
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }
        for kind in ("direct", "claim", "replied"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as td:
                store = xbot_store.open_store(state_dir=td)
                if kind == "direct":
                    store.claim_operator_reply(
                        "112",
                        author="alice",
                        request_id="r-direct",
                        max_day=20,
                        max_user_day=5,
                        cooldown_seconds=0,
                    )
                    store.complete_operator_reply("112", "9", author="alice")
                elif kind == "claim":
                    store.claim_operator_reply(
                        "112",
                        author="alice",
                        request_id="r-claim",
                        max_day=20,
                        max_user_day=5,
                        cooldown_seconds=0,
                    )
                else:
                    store.record_reply("112", author="alice", reply_id="9")
                with patch.object(
                    xbot_events.xbot_worker, "owner_thread_check"
                ) as owner:
                    candidates = xbot_events.approval_candidates(
                        self.cfg, store, data, bot_username="testbot"
                    )
                self.assertEqual(candidates, [])
                owner.assert_not_called()

    def test_untaken_non_allowlisted_mention_still_submits(self):
        with tempfile.TemporaryDirectory() as td:
            store = xbot_store.open_store(state_dir=td)
            with patch.object(
                xbot_events.xbot_worker, "owner_thread_check", return_value=(True, "")
            ) as owner:
                candidates = xbot_events.approval_candidates(
                    self.cfg, store, self.data, bot_username="testbot"
                )
        self.assertEqual(len(candidates), 1)
        self.assertEqual(candidates[0]["tweet_id"], "111")
        self.assertEqual(candidates[0]["approval_reason"], "non_allowlisted_mention")
        owner.assert_called_once()


if __name__ == "__main__":
    unittest.main()
