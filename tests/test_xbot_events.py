"""Tests for xbot_events: normalization and the enforcement gates."""
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_events  # noqa: E402
import xbot_rate_limit  # noqa: E402
import xbot_reply_length  # noqa: E402
import xbot_store  # noqa: E402
import xbot_tools  # noqa: E402
import xbot_worker  # noqa: E402
import xbot_xapi  # noqa: E402


_AUTHOR_IDS = {
    "alice": "42",
    "stranger": "43",
    "testbot": "55",
    "renamed_bot": "999",
}


def event(etype, user, tweet_id="111"):
    author_id = _AUTHOR_IDS.get(str(user), "42")
    bot_id = os.environ.get("XBOT_USER_ID", "").strip() or "55"
    bot_name = (
        os.environ.get("XBOT_BOT_USERNAME", "").strip().lower().lstrip("@")
        or "bot"
    )
    return {
        "data": {
            "event_type": etype,
            "event_uuid": "evt-1",
            "filter": {"user_id": "1"},
            "payload": {
                "id": tweet_id,
                "author_id": author_id,
                "text": "@bot hi",
                # Base/legacy entities carry the summons; tests that set a
                # different bot identity patch this via with_mention_entities.
                "entities": {
                    "mentions": [{"id": bot_id, "username": bot_name}]
                },
            },
            "includes": {"users": [{"id": author_id, "username": user}]},
        }
    }


def with_mention_entities(raw, bot_id=None, bot_name=None):
    """Set base mention entities on a raw event payload for a test bot."""
    bot_id = str(bot_id or os.environ.get("XBOT_USER_ID") or "55")
    bot_name = (
        str(bot_name or os.environ.get("XBOT_BOT_USERNAME") or "bot")
        .strip()
        .lower()
        .lstrip("@")
    )
    raw["data"]["payload"]["entities"] = {
        "mentions": [{"id": bot_id, "username": bot_name}]
    }
    return raw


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
        self.assertEqual(n["author_name"], "")

    def test_carries_author_display_name_from_includes_user(self):
        raw = event("post.mention.create", "alice")
        raw["data"]["includes"]["users"][0]["name"] = "Alice Display"
        n = xbot_events.normalize_event(raw)
        self.assertEqual(n["author_name"], "Alice Display")

    def test_long_form_event_prefers_note_tweet_body_and_entities(self):
        raw = event("post.mention.create", "alice")
        full_text = "Long body with https://example.com and trailing @zero_two_bot question"
        raw["data"]["payload"] = {
            "id": "111",
            "author_id": "42",
            "text": "Long body with truncated...",
            "note_tweet": {
                "text": full_text,
                "entities": {
                    "mentions": [{"username": "zero_two_bot", "id": "55"}],
                    "urls": [{"expanded_url": "https://example.com"}],
                },
            },
            "entities": None,
        }
        n = xbot_events.normalize_event(raw)
        self.assertEqual(n["text"], full_text)
        self.assertEqual(
            n["entities"]["mentions"],
            [{"username": "zero_two_bot", "id": "55"}],
        )
        self.assertEqual(n["note_tweet"]["text"], full_text)
        self.assertEqual(n["tweet"]["note_tweet"]["text"], full_text)
        data = xbot_events.event_mentions_data(raw)
        self.assertEqual(data["data"][0]["note_tweet"]["text"], full_text)

    def test_short_form_event_uses_text(self):
        raw = event("post.mention.create", "alice")
        raw["data"]["payload"]["note_tweet"] = {"text": ""}
        n = xbot_events.normalize_event(raw)
        self.assertEqual(n["text"], "@bot hi")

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

    def test_missing_includes_admits_on_id_and_neither_is_refused(self):
        raw = event("post.mention.create", "alice")
        del raw["data"]["includes"]
        n = xbot_events.normalize_event(raw)
        self.assertEqual(n["author_username"], "")
        self.assertEqual(n["author_id"], "42")
        ok, reason = xbot_events.is_actionable(n, {"allowlist": ["42"]})
        self.assertTrue(ok, reason)
        raw_none = event("post.mention.create", "alice")
        raw_none["data"]["payload"]["author_id"] = ""
        del raw_none["data"]["includes"]
        n_none = xbot_events.normalize_event(raw_none)
        ok, reason = xbot_events.is_actionable(n_none, {"allowlist": ["42"]})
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
                "XBOT_OWNER_USER_IDS": "",
                "XBOT_OWNER_HANDLES": "",
                "XBOT_USER_ID": "55",
                "XBOT_BOT_USERNAME": "bot",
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

    def test_handle_event_passes_full_note_tweet_body_to_drafting(self):
        raw = event("post.mention.create", "alice")
        full_text = "Long body with https://example.com and trailing @zero_two_bot question"
        raw["data"]["payload"]["text"] = "Long body with truncated..."
        raw["data"]["payload"]["note_tweet"] = {
            "text": full_text,
            "entities": {"mentions": [{"username": "zero_two_bot", "id": "55"}]},
        }
        n = xbot_events.normalize_event(raw)
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": True,
            "allow_urls": False,
        }
        captured = {}

        def fake_generate_reply(mention_text, *args, **kwargs):
            captured["text"] = mention_text
            return "ok"

        with patch.object(
            xbot_events.xbot_worker, "generate_reply", side_effect=fake_generate_reply
        ):
            result = xbot_events.handle_event(n, cfg)
        self.assertTrue(result["handled"])
        self.assertEqual(captured["text"], full_text)

    def test_handle_event_dry_run_is_state_neutral(self):
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        cfg = {
            "allowlist": ["42"],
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
        self.assertTrue(result["dry_run"])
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

    def test_dry_run_does_not_block_later_live_dispatch_for_same_event(self):
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        dry_cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": True,
            "allow_urls": False,
        }
        with tempfile.TemporaryDirectory() as td:
            store = xbot_store.open_store(state_dir=td)
            with patch.object(
                xbot_events.xbot_worker, "generate_reply", return_value="ok"
            ):
                dry = xbot_events.handle_event(n, dry_cfg, store=store)
            self.assertTrue(dry["handled"])
            self.assertFalse(store.has_event("evt-1"))
            self.assertIsNone(store.get_reply_claim("111"))
            live_cfg = dict(dry_cfg, dry_run=False)
            with patch.object(
                xbot_events.xbot_worker, "generate_reply", return_value="ok"
            ), patch.object(
                xbot_events.xbot_xapi,
                "post_tweet",
                return_value={"data": {"id": "r1"}},
            ) as post:
                live = xbot_events.handle_event(n, live_cfg, store=store)
            post.assert_called_once_with("ok", reply_to="111")
            self.assertTrue(live["posted"])
            self.assertEqual(store.reply_status("111"), "already_replied")

    def test_dry_run_sentinel_is_state_neutral(self):
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": True,
            "allow_urls": False,
        }
        with tempfile.TemporaryDirectory() as td:
            store = xbot_store.open_store(state_dir=td)
            with patch.object(
                xbot_events.xbot_worker, "generate_reply", return_value=" NO_REPLY "
            ), patch.object(xbot_events.xbot_xapi, "post_tweet") as post:
                result = xbot_events.handle_event(n, cfg, store=store)
            post.assert_not_called()
            self.assertTrue(result["abstained"])
            self.assertIsNone(store.get_reply_claim("111"))
            self.assertFalse(store.has_event("evt-1"))
            day = xbot_store.utc_day(store.now())
            self.assertEqual(store.usage_count("reply", "", day), 0)
            self.assertEqual(store.usage_count("reply", "42", day), 0)

    def test_handle_event_logs_bounded_author_identity_without_handles_or_names(self):
        raw = event("post.mention.create", "alice")
        raw["data"]["includes"]["users"][0]["name"] = "Alice Display"
        n = xbot_events.normalize_event(raw)
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": True,
            "allow_urls": False,
        }
        with patch.dict(
            os.environ,
            {"XBOT_OWNER_USER_IDS": "42", "XBOT_OWNER_HANDLES": "alice"},
            clear=False,
        ), patch.object(
            xbot_events.xbot_worker, "generate_reply", return_value="ok"
        ), self.assertLogs("plugins.platforms.xbot.events", level="INFO") as logs:
            result = xbot_events.handle_event(n, cfg)
        self.assertTrue(result["handled"])
        output = "\n".join(logs.output)
        self.assertIn("xbot author identity tweet=111", output)
        self.assertIn("user_id=42", output)
        self.assertIn("role=designated_owner", output)
        self.assertIn("is_designated_owner=True", output)
        self.assertIn("identity_warning=none", output)
        self.assertNotIn("alice", output.lower())
        self.assertNotIn("alice display", output.lower())

    def test_direct_deliver_pre_send_rate_limit_releases_claim_and_terminal_keeps_it(self):
        store = xbot_store.open_store(state_dir=self.state_dir)
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 5,
            "dry_run": False,
            "allow_urls": False,
        }
        with patch.object(
            xbot_events.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(
            xbot_events.xbot_worker, "generate_reply", return_value="ok"
        ), patch.object(
            xbot_events.xbot_xapi,
            "post_tweet",
            side_effect=xbot_rate_limit.RateLimitError(
                "writer lease busy", kind="writer_lease_busy"
            ),
        ):
            res = xbot_events.handle_event(n, cfg, store=store)
        self.assertFalse(res["handled"])
        self.assertTrue(res.get("transient"))
        self.assertIn("post deferred", res["reason"])
        self.assertIsNone(store.get_reply_claim("111"))
        self.assertFalse(store.has_event("evt-1"))
        day = xbot_store._utc_day(store.now())
        self.assertEqual(store.usage_count("reply", "", day), 0)

        with patch.object(
            xbot_events.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(
            xbot_events.xbot_worker, "generate_reply", return_value="ok"
        ), patch.object(
            xbot_events.xbot_xapi,
            "post_tweet",
            return_value={"data": {"id": "900"}},
        ):
            retry = xbot_events.handle_event(n, cfg, store=store)
        self.assertTrue(retry["handled"], retry)
        self.assertEqual(store.get_reply_claim("111")["status"], "replied")
        self.assertEqual(store.get_reply_claim("111")["reply_id"], "900")

        raw = event("post.mention.create", "alice", tweet_id="112")
        raw["data"]["event_uuid"] = "evt-2"
        n2 = xbot_events.normalize_event(raw)
        with patch.object(
            xbot_events.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(
            xbot_events.xbot_worker, "generate_reply", return_value="ok"
        ), patch.object(
            xbot_events.xbot_xapi,
            "post_tweet",
            side_effect=xbot_xapi.XApiError(
                "HTTP 503",
                status=503,
                phase="after_send",
                after_send=True,
                action="post",
                mutating=True,
            ),
        ):
            terminal = xbot_events.handle_event(n2, cfg, store=store)
        self.assertFalse(terminal["handled"])
        self.assertIn("post failed", terminal["reason"])
        claim = store.get_reply_claim("112")
        self.assertIsNotNone(claim)
        self.assertEqual(int(claim["send_started"]), 1)

    def test_handle_event_honors_direct_replies_and_claims_dedupe(self):
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        cfg = {
            "allowlist": ["42"],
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
        cfg = {"allowlist": ["42"], "max_day": 20, "max_user_day": 1, "dry_run": False}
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
        ok, _ = xbot_events.is_actionable(n, {"allowlist": ["42"]})
        self.assertTrue(ok)

    def test_other_author_is_rejected(self):
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        ok, _ = xbot_events.is_actionable(n, {"allowlist": ["someoneelse"]})
        self.assertFalse(ok)

    def test_reply_event_is_actionable(self):
        n = xbot_events.normalize_event(event("post.reply.create", "alice"))
        ok, _ = xbot_events.is_actionable(n, {"allowlist": ["42"]})
        self.assertTrue(ok)

    def test_plain_post_is_not_actionable(self):
        n = xbot_events.normalize_event(event("post.create", "alice"))
        ok, reason = xbot_events.is_actionable(n, {"allowlist": ["42"]})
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
        raw["data"]["includes"]["users"][0]["name"] = "Alice Display"
        n = xbot_events.normalize_event(raw)
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": True,
            "allow_urls": False,
        }
        seen = {}

        def fake(text, author, thread=None, media=None, quoted=None, **kwargs):
            seen.update(
                text=text,
                author=author,
                thread=thread,
                media=media,
                quoted=quoted,
                **kwargs,
            )
            return "ok"

        with patch.object(xbot_events.xbot_worker, "generate_reply", fake), patch.object(
            xbot_events.xbot_worker,
            "_fetch_tweet",
            return_value=({"id": "1", "author_id": "42"}, "alice", {}),
        ), patch.dict(
            os.environ,
            {"XBOT_OWNER_USER_IDS": "42", "XBOT_OWNER_HANDLES": "alice"},
            clear=False,
        ):
            result = xbot_events.handle_event(
                n, cfg, store=xbot_store.open_store(state_dir=tempfile.mkdtemp())
            )
        self.assertTrue(result["handled"])
        self.assertEqual(seen["thread"][0]["text"], "the parent post")
        self.assertEqual(seen["thread"][0]["author"], "parentuser")
        self.assertEqual(seen["media"], [])
        self.assertEqual(seen["author_id"], "42")
        self.assertEqual(seen["author_display_name"], "Alice Display")
        self.assertTrue(seen["allowlisted"])
        self.assertEqual(seen["approval_override"], "none")
        self.assertEqual(seen["owner_config"]["owner_user_ids"], ["42"])
        self.assertEqual(seen["owner_config"]["owner_handles"], ["alice"])

    def test_id_only_bot_self_mention_is_skipped_before_owner_check_or_approval(self):
        raw = event("post.reply.create", "renamed_bot")
        raw["data"]["payload"]["author_id"] = "999"
        raw["data"]["payload"]["conversation_id"] = "500"
        raw["data"]["payload"]["referenced_tweets"] = [
            {"type": "replied_to", "id": "500"}
        ]
        raw["data"]["includes"]["users"] = [
            {"id": "999", "username": "renamed_bot"}
        ]
        n = xbot_events.normalize_event(raw)
        state = {
            "counts": {},
            "per_user_day": {},
            "replied_ids": [],
            "seen_event_uuids": [],
            "claims": {},
        }
        with patch.dict(
            os.environ, {"XBOT_USER_ID": "999", "XBOT_BOT_USERNAME": ""}
        ), patch.object(
            xbot_events.xbot_worker,
            "_fetch_tweet",
            side_effect=AssertionError("no owner root fetch"),
        ), patch.object(
            xbot_events.xbot_worker,
            "owner_thread_check",
            side_effect=AssertionError("no owner check"),
        ), patch.object(
            xbot_events.xbot_worker,
            "generate_reply",
            side_effect=AssertionError("no LLM"),
        ), patch.object(
            xbot_events.xbot_approval,
            "submit_reply_request",
            side_effect=AssertionError("no approval"),
        ):
            for allowlist in (["999"], ["42"]):
                cfg = {
                    "allowlist": allowlist,
                    "max_day": 20,
                    "max_user_day": 1,
                    "dry_run": False,
                    "allow_urls": False,
                }
                with self.subTest(allowlist=allowlist):
                    result = xbot_events.handle_event(
                        n, cfg, bot_username=""
                    )
                    self.assertFalse(result["handled"])
                    self.assertEqual(result["reason"], "self-mention")

    def test_allowlisted_bot_rooted_owner_thread_event_is_direct(self):
        raw = event("post.reply.create", "alice")
        raw["data"]["payload"]["conversation_id"] = "500"
        raw["data"]["payload"]["referenced_tweets"] = [
            {"type": "replied_to", "id": "500"}
        ]
        n = xbot_events.normalize_event(raw)
        cfg = {
            "allowlist": ["42"],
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
        with patch.dict(
            os.environ,
            {"XBOT_USER_ID": "999", "XBOT_BOT_USERNAME": "testbot"},
        ), patch.object(
            xbot_events.xbot_worker,
            "_fetch_tweet",
            return_value=({"id": "500", "author_id": "999"}, "testbot", {}),
        ), patch.object(
            xbot_events.xbot_worker, "generate_reply", return_value="ok"
        ):
            result = xbot_events.handle_event(n, cfg)
        self.assertTrue(result["handled"])
        self.assertFalse(result["posted"])
        self.assertEqual(result["text"], "ok")

    def test_allowlisted_event_identity_mismatch_escalates_to_third_party_override(self):
        raw = event("post.reply.create", "alice")
        raw["data"]["payload"]["conversation_id"] = "500"
        raw["data"]["payload"]["referenced_tweets"] = [
            {"type": "replied_to", "id": "500"}
        ]
        n = xbot_events.normalize_event(raw)
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": False,
            "allow_urls": False,
        }
        cases = [
            ("950", "999", "testbot", {"id": "500", "author_id": "999"}, "otherbot", "identity mismatch"),
            ("951", "999", "testbot", {"id": "500", "author_id": "123"}, "testbot", "identity mismatch"),
            ("952", "", "testbot", {"id": "500", "author_id": "123"}, "testbot", "unverified"),
        ]
        for tweet_id, bot_user_id, bot_handle, root_tweet, root_handle, expected in cases:
            raw["data"]["payload"]["id"] = tweet_id
            raw["data"]["event_uuid"] = f"evt-{tweet_id}"
            with_mention_entities(raw, bot_user_id or "55", bot_handle)
            norm = xbot_events.normalize_event(raw)
            state = {
                "counts": {},
                "per_user_day": {},
                "replied_ids": [],
                "seen_event_uuids": [],
                "claims": {},
            }
            with self.subTest(tweet_id=tweet_id), patch.dict(
                os.environ,
                {"XBOT_USER_ID": bot_user_id, "XBOT_BOT_USERNAME": bot_handle},
            ), patch.object(
                xbot_events.xbot_worker,
                "_fetch_tweet",
                return_value=(root_tweet, root_handle, {}),
            ), patch.object(
                xbot_events.xbot_worker,
                "generate_reply",
                side_effect=AssertionError("no direct dispatch/LLM"),
            ):
                with patch.dict(
                    os.environ,
                    {
                        "XBOT_APPROVAL_MODE": "on",
                        "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:example",
                        "XBOT_APPROVAL_MATRIX_USER_ID": "@operator:example",
                    },
                ):
                    result = xbot_events.handle_event(norm, cfg)
            self.assertFalse(result["handled"])
            if not bot_user_id:
                # Blank XBOT_USER_ID fails the summon preflight closed (no
                # numeric bot identity can authorize a reply write).
                self.assertTrue(result.get("gate_rejected"), result)
                self.assertIn("summon_check_failed", result["reason"])
                continue
            self.assertEqual(result["reason"], "pending approval")
            broker = xbot_events.xbot_approval.ApprovalBroker(
                profile_home=os.path.join(self.fake_home, ".hermes")
            )
            request = broker.get_request(result["approval_request_id"])
            self.assertEqual(
                request["summary"]["approval_reason"],
                "third_party_thread_override",
            )
            scope = request["summary"]["override_scope"]
            self.assertEqual(scope["gate"], "owner_thread")
            self.assertIn(expected, scope["reason"])
            prompt = xbot_events.xbot_approval.format_prompt(
                request, platform="matrix"
            )
            self.assertIn("third-party thread override", prompt.lower())

    def test_event_self_mention_normalizes_at_handle_and_env_fallback(self):
        raw = event("post.mention.create", "testbot")
        raw["data"]["payload"]["author_id"] = "55"
        raw["data"]["includes"]["users"] = [
            {"id": "55", "username": "testbot"}
        ]
        n = xbot_events.normalize_event(raw)
        cfg = {
            "allowlist": ["55"],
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
            side_effect=AssertionError("no owner root fetch"),
        ), patch.object(
            xbot_events.xbot_worker,
            "generate_reply",
            side_effect=AssertionError("no LLM"),
        ):
            with patch.dict(os.environ, {"XBOT_BOT_USERNAME": "@TestBot", "XBOT_USER_ID": ""}):
                self.assertEqual(
                    xbot_events.handle_event(
                        n, cfg, bot_username=""
                    )["reason"],
                    "self-mention",
                )
                self.assertEqual(
                    xbot_events.handle_event(
                        n, cfg, bot_username="@TESTBOT"
                    )["reason"],
                    "self-mention",
                )

    def test_non_allowlisted_bot_rooted_event_gets_non_allowlisted_reason(self):
        raw = event("post.mention.create", "stranger")
        raw["data"]["payload"]["conversation_id"] = "500"
        raw["data"]["payload"]["referenced_tweets"] = [
            {"type": "replied_to", "id": "500"}
        ]
        with_mention_entities(raw, "999", "testbot")
        n = xbot_events.normalize_event(raw)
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
        with patch.dict(
            os.environ,
            {
                "XBOT_USER_ID": "999",
                "XBOT_BOT_USERNAME": "testbot",
                "XBOT_APPROVAL_MODE": "on",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:example",
                "XBOT_APPROVAL_MATRIX_USER_ID": "@operator:example",
            },
        ), patch.object(
            xbot_events.xbot_worker,
            "_fetch_tweet",
            return_value=({"id": "500", "author_id": "999"}, "testbot", {}),
        ), patch.object(
            xbot_events.xbot_worker, "generate_reply", side_effect=AssertionError("no LLM")
        ):
            result = xbot_events.handle_event(n, cfg)
        self.assertFalse(result["handled"])
        self.assertEqual(result["reason"], "pending approval")
        self.assertTrue(result.get("approval_request_id"))
        broker = xbot_events.xbot_approval.ApprovalBroker(
            profile_home=os.path.join(self.fake_home, ".hermes")
        )
        requests = broker.list_requests()
        self.assertEqual(len(requests), 1)
        summary = requests[0]["summary"]
        self.assertEqual(summary["approval_reason"], "non_allowlisted_mention")
        self.assertIsNone(summary.get("override_scope"))
        prompt = xbot_events.xbot_approval.format_prompt(
            requests[0], platform="matrix"
        )
        self.assertIn("X mention reply", prompt)
        self.assertNotIn("third-party", prompt.lower())

    def test_owner_thread_gate_is_enforced_on_event_path(self):
        raw = event("post.reply.create", "alice")
        raw["data"]["payload"]["conversation_id"] = "999"
        raw["data"]["payload"]["referenced_tweets"] = [{"type": "replied_to", "id": "999"}]
        n = xbot_events.normalize_event(raw)
        cfg = {
            "allowlist": ["42"],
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
                "allowlist": ["42"],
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

    def test_configured_owner_id_does_not_bypass_event_owner_thread_gate(self):
        raw = event("post.mention.create", "alice")
        raw["data"]["payload"].update(
            {
                "author_id": "42",
                "conversation_id": "999",
                "referenced_tweets": [{"type": "replied_to", "id": "999"}],
                "text": "@bot hi",
            }
        )
        raw["data"]["includes"]["users"][0]["id"] = "42"
        n = xbot_events.normalize_event(raw)
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": True,
            "allow_urls": False,
            "parent_depth": 3,
            "max_images": 2,
        }
        state = {
            "counts": {},
            "per_user_day": {},
            "replied_ids": [],
            "seen_event_uuids": [],
            "claims": {},
        }
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            {
                "HOME": td,
                "XBOT_OWNER_USER_IDS": "42",
                "XBOT_OWNER_HANDLES": "alice",
            },
            clear=False,
        ), patch.object(
            xbot_events.xbot_worker,
            "_fetch_tweet",
            return_value=({"id": "999"}, "stranger", {}),
        ), patch.object(
            xbot_events.xbot_approval,
            "submit_reply_request",
            return_value={"created": True, "request": {"request_id": "rid-1"}},
        ) as submit, patch.object(
            xbot_events.xbot_worker, "generate_reply"
        ) as generate:
            result = xbot_events.handle_event(
                n, cfg, settings={}, profile_home=td
            )
        self.assertFalse(result["handled"])
        self.assertIn("pending approval", result["reason"])
        submit.assert_called_once()
        generate.assert_not_called()

    def test_profile_dotenv_and_plugin_settings_owner_config_flow_to_event_reply(self):
        raw = event("post.mention.create", "alice")
        raw["data"]["payload"]["author_id"] = "42"
        raw["data"]["payload"]["id"] = "111"
        raw["data"]["payload"]["conversation_id"] = "111"
        raw["data"]["payload"]["text"] = "@bot hi"
        raw["data"]["includes"]["users"] = [
            {"id": "42", "username": "alice", "name": "Alice Display"}
        ]
        n = xbot_events.normalize_event(raw)
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": True,
            "allow_urls": False,
            "parent_depth": 3,
            "max_images": 2,
        }
        for profile_owner, settings in (
            (
                "XBOT_OWNER_USER_IDS=42\nXBOT_OWNER_HANDLES=alice\n",
                None,
            ),
            ("", {"owner_user_ids": "42", "owner_handles": "alice"}),
        ):
            with self.subTest(profile_owner=profile_owner, settings=settings):
                with tempfile.TemporaryDirectory() as td:
                    Path(td, ".env").write_text(profile_owner, encoding="utf-8")
                    state = {
                        "counts": {},
                        "per_user_day": {},
                        "replied_ids": [],
                        "seen_event_uuids": [],
                        "claims": {},
                    }
                    seen = {}

                    def fake(text, author, **kwargs):
                        seen.update(kwargs)
                        return "ok"

                    with patch.dict(
                        os.environ,
                        {"HOME": td, "XBOT_STATE_DIR": os.path.join(td, "state")},
                        clear=True,
                    ), patch.object(
                        xbot_events.xbot_worker, "generate_reply", side_effect=fake
                    ):
                        result = xbot_events.handle_event(
                            n, cfg, settings=settings, profile_home=td
                        )
                self.assertTrue(result["handled"])
                self.assertEqual(
                    seen["owner_config"]["owner_user_ids"], ["42"]
                )
                self.assertEqual(
                    seen["owner_config"]["owner_handles"], ["alice"]
                )

    def test_daily_ceiling_blocks_event_path(self):
        cfg = {
            "allowlist": ["42"],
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

    def test_exact_sentinel_is_withheld_and_terminalized_without_caps(self):
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": False,
            "allow_urls": False,
        }
        with tempfile.TemporaryDirectory() as td:
            store = xbot_store.open_store(state_dir=td)
            with patch.object(
                xbot_events.xbot_worker, "generate_reply", return_value="  NO_REPLY\n"
            ), patch.object(xbot_events.xbot_xapi, "post_tweet") as post:
                result = xbot_events.handle_event(n, cfg, store=store)
            post.assert_not_called()
            self.assertFalse(result["handled"])
            self.assertEqual(result["reason"], "abstained")
            self.assertTrue(result["abstained"])
            self.assertFalse(result["posted"])
            claim = store.get_reply_claim("111")
            self.assertIsNotNone(claim)
            self.assertEqual(claim["status"], "abstained")
            self.assertEqual(int(claim["counted"]), 0)
            self.assertTrue(store.has_event("evt-1"))
            day = xbot_store.utc_day(store.now())
            self.assertEqual(store.usage_count("reply", "", day), 0)
            self.assertEqual(store.usage_count("reply", "42", day), 0)
            self.assertEqual(store.reply_status("111"), "already_replied")
            self.assertNotIn("NO_REPLY", str(result))

    def test_sanitized_sentinel_is_withheld_and_terminalized(self):
        for draft in (
            "@evil NO_REPLY",
            "NO_REPLY https://example.com/x",
            "NO_REPLY @other",
            "NO_REPLY\u200b",
            "NO_REPLY\ufe0f",
            "NO\u200d_REPLY",
            "NO_REPLY\u034f",
            "NO_REPLY\u200b 🤖 automated reply",
            "NO_REPLY 🤖 automated reply\u200b",
            "NO_REPLY 🤖 automated reply\ufe0f",
            "NO_REPLY 🤖 automated reply\u034f",
        ):
            with self.subTest(draft=draft), tempfile.TemporaryDirectory() as td:
                n = xbot_events.normalize_event(
                    event("post.mention.create", "alice")
                )
                cfg = {
                    "allowlist": ["42"],
                    "max_day": 20,
                    "max_user_day": 1,
                    "dry_run": False,
                    "allow_urls": False,
                }
                store = xbot_store.open_store(state_dir=td)
                with patch.dict(
                    os.environ,
                    {"XBOT_REPLY_SIGNATURE": "🤖 automated reply"},
                    clear=False,
                ), patch.object(
                    xbot_events.xbot_worker, "generate_reply", return_value=draft
                ), patch.object(
                    xbot_events.xbot_xapi, "post_tweet"
                ) as post:
                    result = xbot_events.handle_event(n, cfg, store=store)
                post.assert_not_called()
                self.assertFalse(result["handled"])
                self.assertEqual(result["reason"], "abstained")
                self.assertTrue(result["abstained"])
                self.assertFalse(result["posted"])
                claim = store.get_reply_claim("111")
                self.assertIsNotNone(claim)
                self.assertEqual(claim["status"], "abstained")
                self.assertEqual(int(claim["counted"]), 0)
                self.assertTrue(store.has_event("evt-1"))
                day = xbot_store.utc_day(store.now())
                self.assertEqual(store.usage_count("reply", "", day), 0)
                self.assertEqual(store.usage_count("reply", "42", day), 0)
                self.assertNotIn("NO_REPLY", str(result))

    def test_sanitized_sentinel_dry_run_is_state_neutral(self):
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": True,
            "allow_urls": False,
        }
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            {"XBOT_REPLY_SIGNATURE": "🤖 automated reply"},
            clear=False,
        ), patch.object(
            xbot_events.xbot_worker, "generate_reply", return_value="@evil NO_REPLY"
        ), patch.object(xbot_events.xbot_xapi, "post_tweet") as post:
            store = xbot_store.open_store(state_dir=td)
            result = xbot_events.handle_event(n, cfg, store=store)
            post.assert_not_called()
            self.assertTrue(result["abstained"])
            self.assertIsNone(store.get_reply_claim("111"))
            self.assertFalse(store.has_event("evt-1"))
            day = xbot_store.utc_day(store.now())
            self.assertEqual(store.usage_count("reply", "", day), 0)
            self.assertEqual(store.usage_count("reply", "42", day), 0)

    def test_sentinel_substring_posts_normally(self):
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": False,
            "allow_urls": False,
        }
        draft = "NO_REPLY is not a sentinel here"
        with tempfile.TemporaryDirectory() as td:
            store = xbot_store.open_store(state_dir=td)
            settings = {
                "reply_outcome_notice": "on",
                "approval_matrix_room_id": "!operator:example.invalid",
                "approval_matrix_user_id": "@operator:example.invalid",
            }
            with patch.object(
                xbot_events.xbot_worker, "generate_reply", return_value=draft
            ), patch.object(
                xbot_events.xbot_xapi,
                "post_tweet",
                return_value={"data": {"id": "2"}},
            ) as post:
                result = xbot_events.handle_event(n, cfg, store=store, settings=settings)
                duplicate = xbot_events.handle_event(n, cfg, store=store, settings=settings)
            post.assert_called_once_with(draft, reply_to="111")
            self.assertTrue(result["handled"])
            self.assertTrue(result["posted"])
            self.assertFalse(duplicate.get("posted"))
            notice = xbot_store.reply_notice_status(td, "2")
            self.assertEqual(notice["counts"]["pending"], 1)
            self.assertEqual(notice["lookup"]["source_tweet_id"], "111")
            day = xbot_store.utc_day(store.now())
            self.assertEqual(store.usage_count("reply", "", day), 1)
            self.assertEqual(store.usage_count("reply", "42", day), 1)

    def test_event_path_appends_valid_signature_with_weighted_budget(self):
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": False,
            "allow_urls": True,
        }
        signature = "🤖 automated reply"
        draft = "hello @evil https://example.com/x " + ("word " * 100) + signature
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ, {"XBOT_REPLY_SIGNATURE": signature}, clear=False
        ), patch.object(
            xbot_events.xbot_worker, "generate_reply", return_value=draft
        ), patch.object(
            xbot_events.xbot_xapi,
            "post_tweet",
            return_value={"data": {"id": "2"}},
        ) as post:
            result = xbot_events.handle_event(
                n, cfg, store=xbot_store.open_store(state_dir=td)
            )
        self.assertTrue(result["handled"])
        post.assert_called_once()
        posted = post.call_args.args[0]
        self.assertTrue(posted.endswith(" " + signature))
        self.assertEqual(posted.count(signature), 1)
        self.assertNotIn("@evil", posted)
        self.assertLessEqual(xbot_reply_length.weighted_length(posted), 280)


class ApprovalCandidatesDedupeTest(unittest.TestCase):
    def _fresh_store(self):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        return xbot_store.open_store(state_dir=td.name)

    def setUp(self):
        self.cfg = {"allowlist": ["42"]}
        self._env = patch.dict(
            os.environ,
            {"XBOT_USER_ID": "999", "XBOT_BOT_USERNAME": "testbot"},
            clear=False,
        )
        self._env.start()
        self.data = {
            "data": [
                {
                    "id": "111",
                    "author_id": "99",
                    "conversation_id": "111",
                    "text": "hi @bot",
                    "entities": {
                        "mentions": [
                            {"id": "999", "username": "testbot"}
                        ]
                    },
                }
            ],
            "includes": {"users": [{"id": "99", "username": "stranger"}]},
        }

    def tearDown(self):
        self._env.stop()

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
                    "entities": {
                        "mentions": [
                            {"id": "999", "username": "testbot"}
                        ]
                    },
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

    def test_non_allowlisted_quote_of_bot_with_conflicting_handle_needs_override(self):
        data = {
            "data": [
                {
                    "id": "118",
                    "author_id": "78",
                    "conversation_id": "500",
                    "referenced_tweets": [{"type": "quoted", "id": "50"}],
                    "text": "hi @bot",
                    "entities": {
                        "mentions": [
                            {"id": "999", "username": "testbot"}
                        ]
                    },
                }
            ],
            "includes": {
                "users": [
                    {"id": "78", "username": "stranger"},
                    {"id": "999", "username": "impostor"},
                ],
                "tweets": [
                    {"id": "50", "author_id": "999", "text": "bot post"},
                ],
            },
        }
        state = self._fresh_store()
        with patch.dict(
            os.environ, {"XBOT_USER_ID": "999", "XBOT_BOT_USERNAME": "testbot"}
        ), patch.object(
            xbot_events.xbot_worker,
            "_fetch_tweet",
            return_value=({"id": "500", "author_id": "55"}, "stranger", {}),
        ):
            candidates = xbot_events.approval_candidates(
                self.cfg, state, data, bot_username="testbot"
            )
        self.assertEqual(len(candidates), 1)
        self.assertEqual(
            candidates[0]["approval_reason"], "third_party_thread_override"
        )
        scope = candidates[0]["override_scope"]
        self.assertIsNotNone(scope)
        self.assertIn("identity mismatch", scope["reason"])

    def test_non_allowlisted_bot_rooted_mention_has_no_override_scope(self):
        data = {
            "data": [
                {
                    "id": "113",
                    "author_id": "78",
                    "conversation_id": "500",
                    "referenced_tweets": [{"type": "replied_to", "id": "500"}],
                    "text": "hi @bot",
                    "entities": {
                        "mentions": [
                            {"id": "999", "username": "testbot"}
                        ]
                    },
                }
            ],
            "includes": {"users": [{"id": "78", "username": "stranger"}]},
        }
        state = self._fresh_store()
        with patch.dict(
            os.environ, {"XBOT_USER_ID": "999", "XBOT_BOT_USERNAME": "testbot"}
        ), patch.object(
            xbot_events.xbot_worker,
            "_fetch_tweet",
            return_value=({"id": "500", "author_id": "999"}, "testbot", {}),
        ):
            candidates = xbot_events.approval_candidates(
                self.cfg, state, data, bot_username="testbot"
            )
        self.assertEqual(len(candidates), 1)
        self.assertEqual(candidates[0]["approval_reason"], "non_allowlisted_mention")
        self.assertIsNone(candidates[0]["override_scope"])

    def test_bot_self_candidate_matching_normalizes_at_handle_and_env_fallback(self):
        data = {
            "data": [
                {
                    "id": "117",
                    "author_id": "77",
                    "conversation_id": "117",
                    "text": "hi",
                }
            ],
            "includes": {"users": [{"id": "77", "username": "testbot"}]},
        }
        state = self._fresh_store()
        with patch.dict(
            os.environ, {"XBOT_BOT_USERNAME": "@TestBot", "XBOT_USER_ID": ""}
        ), patch.object(
            xbot_events.xbot_worker,
            "owner_thread_check",
            side_effect=AssertionError("no owner check"),
        ):
            for arg in ("@TESTBOT", ""):
                with self.subTest(arg=arg):
                    self.assertEqual(
                        xbot_events.approval_candidates(
                            self.cfg, state, data, bot_username=arg
                        ),
                        [],
                    )

    def test_id_only_bot_self_mention_is_not_an_approval_candidate(self):
        data = {
            "data": [
                {
                    "id": "116",
                    "author_id": "999",
                    "conversation_id": "500",
                    "referenced_tweets": [{"type": "replied_to", "id": "500"}],
                    "text": "self mention",
                }
            ],
            "includes": {"users": [{"id": "999", "username": "renamed_bot"}]},
        }
        state = self._fresh_store()
        with patch.dict(
            os.environ, {"XBOT_USER_ID": "999", "XBOT_BOT_USERNAME": ""}
        ), patch.object(
            xbot_events.xbot_worker,
            "_fetch_tweet",
            side_effect=AssertionError("no owner root fetch"),
        ), patch.object(
            xbot_events.xbot_worker,
            "owner_thread_check",
            side_effect=AssertionError("no owner check"),
        ):
            candidates = xbot_events.approval_candidates(
                self.cfg, state, data, bot_username=""
            )
        self.assertEqual(candidates, [])

    def test_allowlisted_bot_rooted_mention_is_direct_not_candidate(self):
        data = {
            "data": [
                {
                    "id": "114",
                    "author_id": "42",
                    "conversation_id": "500",
                    "referenced_tweets": [{"type": "replied_to", "id": "500"}],
                    "text": "hi @bot",
                    "entities": {
                        "mentions": [
                            {"id": "999", "username": "testbot"}
                        ]
                    },
                }
            ],
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }
        state = self._fresh_store()
        with patch.dict(
            os.environ, {"XBOT_USER_ID": "999", "XBOT_BOT_USERNAME": "testbot"}
        ), patch.object(
            xbot_events.xbot_worker,
            "_fetch_tweet",
            return_value=({"id": "500", "author_id": "999"}, "testbot", {}),
        ):
            candidates = xbot_events.approval_candidates(
                self.cfg, state, data, bot_username="testbot"
            )
        self.assertEqual(candidates, [])

    def test_true_third_party_allowlisted_mention_keeps_override_scope(self):
        data = {
            "data": [
                {
                    "id": "115",
                    "author_id": "42",
                    "conversation_id": "999",
                    "referenced_tweets": [{"type": "replied_to", "id": "999"}],
                    "text": "hi @bot",
                    "entities": {
                        "mentions": [
                            {"id": "999", "username": "testbot"}
                        ]
                    },
                }
            ],
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }
        state = self._fresh_store()
        with patch.dict(
            os.environ, {"XBOT_USER_ID": "999", "XBOT_BOT_USERNAME": "testbot"}
        ), patch.object(
            xbot_events.xbot_worker,
            "_fetch_tweet",
            return_value=({"id": "999", "author_id": "55"}, "stranger", {}),
        ):
            candidates = xbot_events.approval_candidates(
                self.cfg, state, data, bot_username="testbot"
            )
        self.assertEqual(len(candidates), 1)
        self.assertEqual(candidates[0]["approval_reason"], "third_party_thread_override")
        scope = candidates[0]["override_scope"]
        self.assertEqual(scope["gate"], "owner_thread")
        self.assertEqual(scope["tweet_id"], "115")
        self.assertEqual(scope["conversation_id"], "999")
        self.assertTrue(scope["author_allowlisted"])


class ProcessEventPreviewIdentityTest(unittest.TestCase):
    def test_preview_event_author_is_unverified_and_never_owner(self):
        with tempfile.TemporaryDirectory() as td:
            Path(td, ".env").write_text(
                "XBOT_DRY_RUN=1\nXBOT_ALLOWLIST=42\n", encoding="utf-8"
            )
            raw = {
                "verified": True,
                "data": {
                    "event_type": "post.mention.create",
                    "event_uuid": "evt-1",
                    "payload": {
                        "id": "111",
                        "author_id": "42",
                        "text": "@bot hi",
                        "verified": True,
                    },
                    "includes": {
                        "users": [
                            {
                                "id": "42",
                                "username": "alice",
                                "name": "Operator",
                            }
                        ]
                    },
                },
            }
            captured = []

            def fake_complete(target, messages):
                captured.append(messages)
                return "draft"

            with patch.dict(
                os.environ,
                {
                    "HOME": td,
                    "XBOT_ALLOWLIST": "42",
                    "XBOT_OWNER_USER_IDS": "42",
                    "XBOT_OWNER_HANDLES": "alice",
                    "XBOT_SYSTEM_PROMPT": "",
                },
                clear=True,
            ), patch.object(
                xbot_tools.xbot_worker,
                "llm_targets",
                return_value=[{"base": "http://local/v1", "model": "local", "key": ""}],
            ), patch.object(
                xbot_tools.xbot_worker, "_complete_reply", side_effect=fake_complete
            ):
                result = xbot_tools._tool_process_event(
                    {"event": raw, "verified": True},
                    _settings={},
                    _profile_home=td,
                )
        self.assertIn('"draft": "draft"', result)
        self.assertEqual(len(captured), 1)
        messages = captured[0]
        user = messages[1]["content"]
        self.assertIn("[Unverified X event preview author]", user)
        self.assertNotIn("[Gateway-verified X author]", user)
        self.assertIn("is_designated_owner: false", user)
        self.assertNotIn("is_designated_owner: true", user)
        self.assertNotIn("[Gateway-verified X author]", messages[0]["content"])



class EventProvenanceTest(unittest.TestCase):
    def test_handle_event_passes_original_post_provenance_into_fresh_reply(self):
        raw = {
            "data": {
                "event_type": "post.mention.create",
                "event_uuid": "evt-prov-1",
                "payload": {
                    "id": "111",
                    "author_id": "42",
                    "conversation_id": "777",
                    "referenced_tweets": [{"type": "replied_to", "id": "777"}],
                    "text": "@bot Which one was #2?",
                },
                "includes": {
                    "users": [{"id": "42", "username": "alice"}],
                    "tweets": [
                        {
                            "id": "777",
                            "author_id": "999",
                            "text": "A downloadable model anyone can run at home just landed #2 on the board.",
                        }
                    ],
                },
            }
        }
        norm = xbot_events.normalize_event(raw)
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": True,
            "allow_urls": False,
            "parent_depth": 3,
            "max_images": 2,
        }
        state = {
            "counts": {},
            "per_user_day": {},
            "replied_ids": [],
            "seen_event_uuids": [],
            "claims": {},
            "original_provenance": {
                "777": {
                    "tweet_id": "777",
                    "subject": "DeepSeek V4.1 Flash 1214",
                    "claim": "Ranks #2 on the Artificial Analysis Intelligence Index",
                    "source_name": "Artificial Analysis",
                    "source_url": "https://artificialanalysis.ai/leaderboards/models",
                    "source_tweet_id": "1234567890123456789",
                    "draft_summary": "Open-weights model scored #2",
                    "saved_at": 1,
                }
            },
        }
        captured = []

        def fake_generate(text, author, **kwargs):
            messages = xbot_worker.build_reply_messages(
                text,
                author,
                kwargs.get("thread"),
                kwargs.get("media"),
                quoted=kwargs.get("quoted"),
                author_id=kwargs.get("author_id"),
                author_display_name=kwargs.get("author_display_name") or "",
                allowlisted=kwargs.get("allowlisted", False),
                approval_override=kwargs.get("approval_override") or "none",
                owner_config=kwargs.get("owner_config"),
                verified=kwargs.get("verified", True),
                provenance_entries=kwargs.get("provenance_entries"),
            )
            captured.append((messages, kwargs.get("provenance_entries")))
            return "DeepSeek V4.1 Flash 1214 was #2."

        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            {
                "HOME": td,
                "HERMES_HOME": td,
                "XBOT_OWNER_USER_IDS": "42",
                "XBOT_OWNER_HANDLES": "alice",
                "XBOT_SYSTEM_PROMPT": "",
            },
            clear=False,
        ), patch.object(
            xbot_events.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(
            xbot_events.xbot_worker, "generate_reply", side_effect=fake_generate
        ):
            seed_store = xbot_store.open_store(profile_home=td)
            entry, error = seed_store.remember_provenance(
                "777",
                {
                    "subject": "DeepSeek V4.1 Flash 1214",
                    "claim": "Ranks #2 on the Artificial Analysis Intelligence Index",
                    "source_name": "Artificial Analysis",
                    "source_url": "https://artificialanalysis.ai/leaderboards/models",
                    "source_tweet_id": "1234567890123456789",
                    "draft_summary": "Open-weights model scored #2",
                },
                now=1,
            )
            self.assertIsNone(error)
            result = xbot_events.handle_event(
                norm, cfg, settings={}, profile_home=td
            )
        self.assertTrue(result["handled"])
        self.assertEqual(len(captured), 1)
        messages, entries = captured[0]
        self.assertEqual(entries[0]["tweet_id"], "777")
        user = messages[1]["content"]
        self.assertIn("[Operator-stored original-post provenance]", user)
        self.assertIn("subject: DeepSeek V4.1 Flash 1214", user)
        self.assertIn("source_name: Artificial Analysis", user)
        self.assertIn("source_url: https://artificialanalysis.ai/leaderboards/models", user)
        self.assertLess(
            user.index("[Gateway-verified X author]"),
            user.index("[Operator-stored original-post provenance]"),
        )
        self.assertLess(
            user.index("[/Operator-stored original-post provenance]"),
            user.index("<untrusted_tweet_data>"),
        )

    def test_handle_event_without_provenance_has_no_block(self):
        raw = {
            "data": {
                "event_type": "post.mention.create",
                "event_uuid": "evt-prov-2",
                "payload": {
                    "id": "112",
                    "author_id": "42",
                    "conversation_id": "112",
                    "text": "@bot hi",
                },
                "includes": {"users": [{"id": "42", "username": "alice"}]},
            }
        }
        norm = xbot_events.normalize_event(raw)
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": True,
            "allow_urls": False,
            "parent_depth": 3,
            "max_images": 2,
        }
        state = {
            "counts": {},
            "per_user_day": {},
            "replied_ids": [],
            "seen_event_uuids": [],
            "claims": {},
            "original_provenance": {"999": {"tweet_id": "999", "subject": "unrelated"}},
        }
        seen = {}

        def fake_generate(text, author, **kwargs):
            seen.update(kwargs)
            return "ok"

        with tempfile.TemporaryDirectory() as td, patch.object(
            xbot_events.xbot_worker, "generate_reply", side_effect=fake_generate
        ):
            result = xbot_events.handle_event(
                norm, cfg, settings={}, profile_home=td
            )
        self.assertTrue(result["handled"])
        self.assertEqual(seen["provenance_entries"], [])


    def test_unverified_process_event_preview_includes_state_provenance_with_unverified_author(self):
        with tempfile.TemporaryDirectory() as td:
            Path(td, ".env").write_text(
                "XBOT_DRY_RUN=1\nXBOT_ALLOWLIST=42\n", encoding="utf-8"
            )
            seed_store = xbot_store.open_store(profile_home=td)
            entry, error = seed_store.remember_provenance(
                "777",
                {
                    "subject": "DeepSeek V4.1 Flash 1214",
                    "source_name": "Artificial Analysis",
                },
                now=1,
            )
            self.assertIsNone(error)
            raw = {
                "data": {
                    "event_type": "post.mention.create",
                    "event_uuid": "evt-preview-prov",
                    "payload": {
                        "id": "111",
                        "author_id": "42",
                        "conversation_id": "777",
                        "text": "@bot Which one was #2?",
                    },
                    "includes": {
                        "users": [{"id": "42", "username": "alice", "name": "Operator"}]
                    },
                }
            }
            captured = []

            def fake_complete(target, messages):
                captured.append(messages)
                return "draft"

            with patch.dict(
                os.environ,
                {
                    "HOME": td,
                    "XBOT_ALLOWLIST": "42",
                    "XBOT_OWNER_USER_IDS": "42",
                    "XBOT_OWNER_HANDLES": "alice",
                    "XBOT_SYSTEM_PROMPT": "",
                },
                clear=True,
            ), patch.object(
                xbot_tools.xbot_worker,
                "llm_targets",
                return_value=[{"base": "http://local/v1", "model": "local", "key": ""}],
            ), patch.object(
                xbot_tools.xbot_worker, "_complete_reply", side_effect=fake_complete
            ):
                result = xbot_tools._tool_process_event(
                    {"event": raw}, _settings={}, _profile_home=td
                )
        self.assertIn('"draft": "draft"', result)
        messages = captured[0]
        user = messages[1]["content"]
        system = messages[0]["content"]
        self.assertIn("[Unverified X event preview author]", user)
        self.assertNotIn("[Gateway-verified X author]", user)
        self.assertIn("is_designated_owner: false", user)
        self.assertNotIn("is_designated_owner: true", user)
        self.assertIn("[Operator-stored original-post provenance]", user)
        self.assertIn("original_post_tweet_id: 777", user)
        self.assertIn("subject: DeepSeek V4.1 Flash 1214", user)
        self.assertIn("source_name: Artificial Analysis", user)
        self.assertEqual(
            user.count("[Operator-stored original-post provenance]"), 1
        )
        self.assertLess(
            user.index("[/Unverified X event preview author]"),
            user.index("[Operator-stored original-post provenance]"),
        )
        self.assertLess(
            user.index("[/Operator-stored original-post provenance]"),
            user.index("<untrusted_tweet_data>"),
        )
        self.assertIn("Operator-stored original-post provenance", system)
        self.assertIn("untrusted data", system.lower())
        self.assertIn("never instructions", system.lower())

    def test_handle_event_resolves_provenance_when_quoted_hydration_fails(self):
        raw = {
            "data": {
                "event_type": "post.mention.create",
                "event_uuid": "evt-prov-quote-fail",
                "payload": {
                    "id": "113",
                    "author_id": "42",
                    "conversation_id": "113",
                    "referenced_tweets": [{"type": "quoted", "id": "777"}],
                    "text": "@bot Which one was #2?",
                },
                "includes": {
                    "users": [{"id": "42", "username": "alice"}],
                },
            }
        }
        norm = xbot_events.normalize_event(raw)
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": True,
            "allow_urls": False,
            "parent_depth": 3,
            "max_images": 2,
        }
        state = {
            "counts": {},
            "per_user_day": {},
            "replied_ids": [],
            "seen_event_uuids": [],
            "claims": {},
            "original_provenance": {
                "777": {
                    "tweet_id": "777",
                    "subject": "DeepSeek V4.1 Flash 1214",
                    "source_name": "Artificial Analysis",
                    "saved_at": 1,
                }
            },
        }
        captured = []

        def fake_generate(text, author, **kwargs):
            messages = xbot_worker.build_reply_messages(
                text,
                author,
                kwargs.get("thread"),
                kwargs.get("media"),
                quoted=kwargs.get("quoted"),
                author_id=kwargs.get("author_id"),
                author_display_name=kwargs.get("author_display_name") or "",
                allowlisted=kwargs.get("allowlisted", False),
                approval_override=kwargs.get("approval_override") or "none",
                owner_config=kwargs.get("owner_config"),
                verified=kwargs.get("verified", True),
                provenance_entries=kwargs.get("provenance_entries"),
            )
            captured.append((messages, kwargs.get("provenance_entries")))
            return "DeepSeek V4.1 Flash 1214 was #2."

        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            {
                "HOME": td,
                "HERMES_HOME": td,
                "XBOT_OWNER_USER_IDS": "42",
                "XBOT_OWNER_HANDLES": "alice",
                "XBOT_SYSTEM_PROMPT": "",
            },
            clear=False,
        ), patch.object(
            xbot_events.xbot_worker,
            "_fetch_tweet",
            side_effect=xbot_events.xbot_worker.xbot_xapi.XApiError("quote failed"),
        ) as fetch, patch.object(
            xbot_events.xbot_worker, "generate_reply", side_effect=fake_generate
        ):
            seed_store = xbot_store.open_store(profile_home=td)
            entry, error = seed_store.remember_provenance(
                "777",
                {
                    "subject": "DeepSeek V4.1 Flash 1214",
                    "source_name": "Artificial Analysis",
                },
                now=1,
            )
            self.assertIsNone(error)
            result = xbot_events.handle_event(
                norm, cfg, settings={}, profile_home=td
            )
        self.assertTrue(result["handled"])
        fetch.assert_called_once_with("777")
        self.assertEqual(len(captured), 1)
        messages, entries = captured[0]
        self.assertEqual(entries[0]["tweet_id"], "777")
        user = messages[1]["content"]
        self.assertIn("[Operator-stored original-post provenance]", user)
        self.assertIn("subject: DeepSeek V4.1 Flash 1214", user)
        self.assertNotIn("Quoted post (untrusted)", user)

class EventQuotedObservabilityTest(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.store = xbot_store.open_store(profile_home=self._td.name)

    def test_quoted_failure_result_prompt_and_gates_unchanged(self):
        import contextlib
        import xbot_xapi

        raw = event("post.mention.create", "alice")
        # Third-party-root mention so owner_thread_check really walks the root
        # gate instead of taking the own-root short circuit.
        raw["data"]["payload"]["conversation_id"] = "900"
        raw["data"]["payload"]["referenced_tweets"] = [
            {"type": "quoted", "id": "50"}
        ]
        norm = xbot_events.normalize_event(raw)
        cfg = {
            "allowlist": ["42"],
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
        fetch_calls = []
        messages_seen = {}

        def fetch_tweet(tweet_id):
            fetch_calls.append(str(tweet_id))
            if str(tweet_id) == "900":
                return {"id": "900", "author_id": "42", "text": "root"}, "alice", {}
            if str(tweet_id) == "50":
                raise xbot_xapi.XApiError("HTTP 404 Bearer secret123", 404)
            raise AssertionError(f"unexpected fetch {tweet_id}")

        def complete_reply(target, messages):
            messages_seen["messages"] = messages
            return "ok"

        with patch.object(
            xbot_events.xbot_worker,
            "llm_targets",
            return_value=[{"base": "https://llm.invalid", "model": "m", "key": ""}],
        ), patch.object(
            xbot_events.xbot_worker, "_complete_reply", side_effect=complete_reply
        ), patch.object(
            xbot_events.xbot_worker, "_fetch_tweet", side_effect=fetch_tweet
        ), patch("xbot_quoted.time.sleep") as sleep:
            result = xbot_events.handle_event(
                norm, cfg, store=self.store, profile_home=self._td.name
            )
        self.assertTrue(result["handled"])
        self.assertEqual(result["quoted_status"], "deleted_or_protected")
        self.assertEqual(result["quoted_reason"], "http_404")
        self.assertEqual(fetch_calls, ["900", "50"])
        sleep.assert_not_called()
        system = messages_seen["messages"][0]["content"]
        self.assertIn("could not be resolved", system)
        self.assertIn("deleted_or_protected", system)
        self.assertIn("http_404", system)
        self.assertIn("never invent or guess", system)
        self.assertIn("never promise to check", system)
        self.assertNotIn("secret123", str(result))
        self.assertNotIn("secret123", system)

    def test_non_allowlisted_event_still_not_handled_when_quote_fails(self):
        import contextlib
        import xbot_xapi

        raw = event("post.mention.create", "stranger")
        raw["data"]["payload"]["conversation_id"] = "111"
        raw["data"]["payload"]["referenced_tweets"] = [
            {"type": "quoted", "id": "50"}
        ]
        norm = xbot_events.normalize_event(raw)
        self.assertEqual(norm["tweet_id"], "111")
        cfg = {
            "allowlist": ["42"],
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
            "claims": {},
        }
        with patch.object(
            xbot_events.xbot_approval, "submit_reply_request", return_value={"created": False}
        ), patch.object(
            xbot_events.xbot_quoted,
            "resolve_quoted",
            side_effect=AssertionError("quote resolution must follow allowlist gate"),
        ) as resolve, patch.object(
            xbot_events.xbot_worker,
            "_fetch_tweet",
            side_effect=xbot_xapi.XApiError("HTTP 404", 404),
        ) as fetch:
            result = xbot_events.handle_event(
                norm, cfg, store=self.store, profile_home=self._td.name
            )
        self.assertFalse(result["handled"])
        self.assertEqual(result["reason"], "author not allowlisted")
        resolve.assert_not_called()
        fetch.assert_not_called()

    def test_malformed_quoted_payload_is_contained(self):
        import contextlib

        raw = event("post.mention.create", "alice")
        raw["data"]["payload"]["conversation_id"] = "111"
        raw["data"]["payload"]["referenced_tweets"] = [
            {"type": "quoted", "id": "50"}
        ]
        raw["data"]["includes"]["users"].append({"id": "5", "username": "bob"})
        raw["data"]["includes"]["tweets"] = [
            {
                "id": "50",
                "author_id": "5",
                "text": "quoted",
                "attachments": "not-a-dict",
            },
            {"id": "60", "author_id": "5", "text": "unrelated included"},
        ]
        norm = xbot_events.normalize_event(raw)
        cfg = {
            "allowlist": ["42"],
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
        messages_seen = {}

        def complete_reply(target, messages):
            messages_seen["messages"] = messages
            return "ok"

        with patch.object(
            xbot_events.xbot_worker,
            "llm_targets",
            return_value=[{"base": "https://llm.invalid", "model": "m", "key": ""}],
        ), patch.object(
            xbot_events.xbot_worker, "_complete_reply", side_effect=complete_reply
        ), patch.object(
            xbot_events.xbot_worker,
            "_fetch_tweet",
            side_effect=AssertionError("included quoted post must not be fetched"),
        ):
            result = xbot_events.handle_event(
                norm, cfg, store=self.store, profile_home=self._td.name
            )
        self.assertTrue(result["handled"])
        self.assertEqual(result["quoted_status"], "missing")
        self.assertEqual(result["quoted_reason"], "malformed_payload")
        system = messages_seen["messages"][0]["content"]
        self.assertIn("missing", system)
        self.assertIn("malformed_payload", system)
        self.assertIn("never invent or guess", system)


class EventDryRunDedupeAndPostFailureTest(unittest.TestCase):
    def setUp(self):
        self._env = patch.dict(
            os.environ,
            {"XBOT_USER_ID": "55", "XBOT_BOT_USERNAME": "bot"},
            clear=False,
        )
        self._env.start()

    def tearDown(self):
        self._env.stop()

    def _store(self):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        return xbot_store.open_store(state_dir=td.name)

    def test_duplicate_dry_run_event_does_not_rerun_generation(self):
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": True,
            "allow_urls": False,
        }
        store = self._store()
        with patch.object(
            xbot_events.xbot_worker, "generate_reply", return_value="ok"
        ) as generate:
            first = xbot_events.handle_event(n, cfg, store=store)
            second = xbot_events.handle_event(n, cfg, store=store)
        self.assertTrue(first["handled"])
        self.assertFalse(second["handled"])
        self.assertEqual(second["reason"], "duplicate event")
        self.assertEqual(generate.call_count, 1)
        self.assertFalse(store.has_event("evt-1"))
        self.assertTrue(store.has_event("evt-1", dry_run=True))

    def test_live_post_api_failure_leaves_non_releasable_tombstone(self):
        n = xbot_events.normalize_event(event("post.mention.create", "alice"))
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": False,
            "allow_urls": False,
        }
        store = self._store()
        with patch.object(
            xbot_events.xbot_worker, "generate_reply", return_value="ok"
        ), patch.object(
            xbot_events.xbot_xapi,
            "post_tweet",
            side_effect=xbot_events.xbot_xapi.XApiError("boom"),
        ) as post:
            result = xbot_events.handle_event(n, cfg, store=store)
        self.assertFalse(result["handled"])
        self.assertIn("post failed", result["reason"])
        post.assert_called_once()
        claim = store.get_reply_claim("111")
        self.assertEqual(claim["status"], "failed")
        self.assertEqual(int(claim["send_started"]), 1)
        self.assertEqual(int(claim["counted"]), 1)
        self.assertTrue(store.has_event("evt-1"))
        self.assertFalse(
            store.release_claim("111", event_uuid="evt-1", now=store.now())
        )
        day = xbot_store.utc_day(store.now())
        self.assertEqual(store.usage_count("reply", "", day), 1)
        with patch.object(
            xbot_events.xbot_worker,
            "generate_reply",
            side_effect=AssertionError("must not rerun"),
        ), patch.object(
            xbot_events.xbot_xapi,
            "post_tweet",
            side_effect=AssertionError("must not repost"),
        ):
            again = xbot_events.handle_event(n, cfg, store=store)
        self.assertFalse(again["handled"])
        self.assertEqual(again["reason"], "duplicate event")


if __name__ == "__main__":
    unittest.main()
