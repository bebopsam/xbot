"""Tests for the gated xbot_reply operator direct-reply path."""
import json
import os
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
import xbot_operator_reply  # noqa: E402
import xbot_optout  # noqa: E402
import xbot_rate_limit  # noqa: E402
import xbot_settings  # noqa: E402
import xbot_store  # noqa: E402
import xbot_worker  # noqa: E402


class OperatorReplyTest(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self.env = {
            "HERMES_HOME": self.td,
            "XBOT_ALLOWLIST": "1001",
            "XBOT_DRY_RUN": "0",
            "XBOT_APPROVAL_MODE": "on",
            "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
            "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
            "XBOT_ALLOW_OPERATOR_REPLIES": "1",
            "XBOT_USER_ID": "999",
            "XBOT_BOT_USERNAME": "zero_two_bot",
        }
        self._env = patch.dict(os.environ, self.env, clear=True)
        self._env.start()
        self.tweets: dict[str, tuple[dict, str, dict]] = {
            "100": (
                {
                    "id": "100",
                    "author_id": "1001",
                    "conversation_id": "100",
                    "text": "my operator tweet",
                    "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
                },
                "alice",
                {},
            ),
            "200": (
                {
                    "id": "200",
                    "author_id": "1001",
                    "conversation_id": "200",
                    "text": "thread root",
                    "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
                },
                "alice",
                {},
            ),
            "201": (
                {
                    "id": "201",
                    "author_id": "1001",
                    "conversation_id": "200",
                    "text": "operator reply in own thread",
                    "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
                },
                "alice",
                {},
            ),
            "300": (
                {
                    "id": "300",
                    "author_id": "1002",
                    "conversation_id": "300",
                    "text": "third party tweet",
                    "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
                },
                "stranger",
                {},
            ),
            "301": (
                {
                    "id": "301",
                    "author_id": "1001",
                    "conversation_id": "300",
                    "text": "operator reply in third-party thread",
                    "referenced_tweets": [{"type": "replied_to", "id": "300"}],
                    "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
                },
                "alice",
                {},
            ),
            "400": (
                {
                    "id": "400",
                    "author_id": "999",
                    "conversation_id": "400",
                    "text": "bot tweet",
                    "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
                },
                "zero_two_bot",
                {},
            ),
            "402": (
                {
                    "id": "402",
                    "author_id": "1001",
                    "conversation_id": "400",
                    "text": "operator reply inside bot-rooted thread",
                    "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
                },
                "alice",
                {},
            ),
        }

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def _fetch(self, tweet_id):
        if str(tweet_id) not in self.tweets:
            raise RuntimeError("tweet not found")
        return self.tweets[str(tweet_id)]

    def _handle(self, tweet_id="100", text="hello there", **extra):
        ti = {"tweet_id": tweet_id, "text": text}
        ti.update(extra)
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch):
            return xbot_operator_reply.handle_tool_request(ti, profile_home=self.td)

    def _request(self, rid):
        return xbot_approval.ApprovalBroker(profile_home=self.td).get_request(rid)

    def _store(self):
        return xbot_store.open_store(
            profile_home=self.td, now=lambda: int(time.time())
        )

    def _seed_cooldown(self, at):
        store = self._store()
        with store.transaction() as conn:
            store.set_cooldown_tx(conn, "operator_reply", "", int(at))

    def _approve_and_claim(self, rid, now=None, message_id="$evt"):
        now = int(time.time()) if now is None else int(now)
        broker = xbot_approval.ApprovalBroker(profile_home=self.td)
        self.assertIsNotNone(broker.claim_delivery(rid, "test", now=now))
        attached = broker.attach_deliveries(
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
        decided = broker.decide(
            rid,
            "approve",
            {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
            expected_delivery={
                "platform": "matrix",
                "chat_id": "!room:s",
                "message_id": message_id,
            },
            now=now,
        )
        self.assertTrue(decided.get("ok"), decided)
        claimed = broker.claim_dispatch(rid, "gw-owner", now=now)
        self.assertIsNotNone(claimed)
        self.assertEqual(claimed["status"], "dispatching")
        return claimed

    def test_parse_tweet_target_accepts_id_and_status_urls_only(self):
        self.assertEqual(xbot_operator_reply.parse_tweet_target(" 12345 "), "12345")
        self.assertEqual(
            xbot_operator_reply.parse_tweet_target(
                "https://x.com/alice/status/12345?s=20"
            ),
            "12345",
        )
        self.assertEqual(
            xbot_operator_reply.parse_tweet_target(
                "https://twitter.com/alice/status/12345/photo/1"
            ),
            "12345",
        )
        self.assertEqual(
            xbot_operator_reply.parse_tweet_target(
                "https://mobile.x.com/i/web/status/12345"
            ),
            "12345",
        )
        for bad in (
            "https://t.co/abc",
            "https://x.com.evil.example/alice/status/12345",
            "https://example.com/alice/status/12345",
            "https://x.com/alice/status/abc",
            "12345/../",
            "",
        ):
            self.assertEqual(xbot_operator_reply.parse_tweet_target(bad), "", bad)

    def test_disabled_by_default_fails_closed(self):
        os.environ.pop("XBOT_ALLOW_OPERATOR_REPLIES", None)
        result = self._handle()
        self.assertFalse(result["ok"])
        self.assertEqual(result["reason"], "operator_replies_disabled")

    def test_requires_approval_target_and_allowlist(self):
        os.environ.pop("XBOT_APPROVAL_MATRIX_ROOM_ID", None)
        result = self._handle()
        self.assertEqual(result["reason"], "no_approval_delivery_target")
        os.environ["XBOT_ALLOWLIST"] = ""
        result = self._handle()
        self.assertEqual(result["reason"], "empty_allowlist")

    def test_dry_run_previews_without_request_or_post(self):
        os.environ["XBOT_DRY_RUN"] = "1"
        with patch("xbot_xapi.post_tweet") as post:
            result = self._handle(text="a clean reply")
        self.assertTrue(result["ok"])
        self.assertEqual(result["status"], "dry_run")
        self.assertEqual(result["text"], "a clean reply")
        post.assert_not_called()
        store = self._store()
        self.assertEqual(store.get_reply_claim("100"), None)
        self.assertEqual(
            xbot_approval.ApprovalBroker(profile_home=self.td).list_requests(), []
        )
        self.assertFalse(
            os.path.exists(os.path.join(self.td, "xbot", "approvals.sqlite3"))
        )

    def test_dry_run_and_context_preview_do_not_create_optout_ledger(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_DRY_RUN": "1",
                "XBOT_OPTOUT_KEYWORDS": "stop",
            },
            clear=False,
        ), patch("xbot_xapi.post_tweet") as post, patch(
            "xbot_worker._fetch_tweet", side_effect=self._fetch
        ):
            preview = self._handle(text="a clean reply")
            context = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "100"}, profile_home=self.td
            )
        post.assert_not_called()
        self.assertEqual(preview["status"], "dry_run")
        self.assertEqual(context["status"], "context_only")
        self.assertFalse(
            os.path.exists(os.path.join(self.td, "xbot", "optout.sqlite3"))
        )

    def test_dry_run_sentinel_and_signature_preview_are_state_neutral(self):
        with patch.dict(
            os.environ,
            {"XBOT_DRY_RUN": "1", "XBOT_REPLY_SIGNATURE": "🤖 automated reply"},
            clear=False,
        ), patch("xbot_xapi.post_tweet") as post:
            preview = self._handle(text="a clean reply")
            abstained = self._handle(text="NO_REPLY")
        post.assert_not_called()
        self.assertEqual(preview["status"], "dry_run")
        self.assertEqual(preview["text"], "a clean reply 🤖 automated reply")
        self.assertEqual(abstained["status"], "abstained")
        self.assertEqual(
            xbot_approval.ApprovalBroker(profile_home=self.td).list_requests(), []
        )
        store = self._store()
        self.assertIsNone(store.get_reply_claim("100"))
        day = xbot_store.utc_day(store.now())
        self.assertEqual(store.usage_count("reply", "", day), 0)

    def test_prompt_displays_exact_final_text_including_signature_and_posts_same(self):
        signature = "🤖 automated reply"
        url = "https://example.com/" + "a" * 500
        body = "see " + url
        with patch.dict(
            os.environ,
            {"XBOT_ALLOW_URLS": "1", "XBOT_REPLY_SIGNATURE": signature},
            clear=False,
        ):
            result = self._handle(text=body)
            self.assertTrue(result["ok"], result)
            final_text = body + " " + signature
            request = self._request(result["request_id"])
            self.assertEqual(request["summary"]["reply_text"], final_text)
            self.assertEqual(request["meta"]["reply_text"], final_text)
            import hashlib

            digest = hashlib.sha256(final_text.encode("utf-8")).hexdigest()
            self.assertEqual(request["summary"]["reply_text_sha256"], digest)
            self.assertEqual(request["meta"]["reply_text_sha256"], digest)
            self.assertEqual(request["summary"]["reply_signature"], signature)
            self.assertEqual(request["meta"]["reply_signature"], signature)
            prompt = xbot_approval.format_prompt(
                request, platform="telegram", telegram_buttons=True
            )
            self.assertLessEqual(len(prompt), 4096)
            self.assertIn(f"```\n{final_text}\n```", prompt)
            matrix_prompt = xbot_approval.format_prompt(request, platform="matrix")
            self.assertIn(f"~~~text\n{final_text}\n~~~", matrix_prompt)
            claimed = self._approve_and_claim(result["request_id"])
            with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
                "xbot_xapi.post_tweet", return_value={"data": {"id": "999"}}
            ) as post:
                executed = xbot_operator_reply.execute_approved_reply(
                    claimed, profile_home=self.td
                )
        self.assertEqual(executed["status"], "dispatched", executed)
        post.assert_called_once_with(final_text, reply_to="100")

    def test_execution_rejects_signature_config_change(self):
        with patch.dict(
            os.environ, {"XBOT_REPLY_SIGNATURE": "sig one"}, clear=False
        ):
            result = self._handle(text="hello")
            self.assertTrue(result["ok"], result)
            request = self._approve_and_claim(result["request_id"])
            with patch.dict(
                os.environ, {"XBOT_REPLY_SIGNATURE": "sig two"}, clear=False
            ), patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
                "xbot_xapi.post_tweet"
            ) as post:
                changed = xbot_operator_reply.execute_approved_reply(
                    request, profile_home=self.td
                )
            self.assertEqual(changed["status"], "gate_rejected")
            self.assertIn("signature", changed["error"])
            post.assert_not_called()
            with patch.dict(
                os.environ, {"XBOT_REPLY_SIGNATURE": ""}, clear=False
            ), patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
                "xbot_xapi.post_tweet"
            ) as post2:
                removed = xbot_operator_reply.execute_approved_reply(
                    request, profile_home=self.td
                )
            self.assertEqual(removed["status"], "gate_rejected")
            self.assertIn("signature", removed["error"])
            post2.assert_not_called()
            store = self._store()
            self.assertIsNone(store.get_reply_claim("100"))
            day = xbot_store.utc_day(store.now())
            self.assertEqual(store.usage_count("reply", "", day), 0)

    def test_raw_reply_and_combining_payload_bounds(self):
        with patch.dict(os.environ, {"XBOT_ALLOW_URLS": "1"}, clear=False):
            too_long_url = self._handle(
                text="https://example.com/" + "a" * 1100
            )
        self.assertFalse(too_long_url["ok"])
        self.assertEqual(too_long_url["reason"], "text_too_long")
        too_long_combining = self._handle(text="a" + "\u0301" * 1100)
        self.assertFalse(too_long_combining["ok"])
        self.assertEqual(too_long_combining["reason"], "text_too_long")
        over_budget_combining = self._handle(text="a" + "\u0301" * 500)
        self.assertFalse(over_budget_combining["ok"])
        self.assertEqual(over_budget_combining["reason"], "text_over_280")
        combining = "a" + "\u0301" * 200
        with patch.dict(
            os.environ, {"XBOT_REPLY_SIGNATURE": "🤖 automated reply"}, clear=False
        ):
            accepted = self._handle(text=combining)
            self.assertTrue(accepted["ok"], accepted)
            request = self._request(accepted["request_id"])
            expected = combining + " 🤖 automated reply"
            self.assertEqual(request["summary"]["reply_text"], expected)
            prompt = xbot_approval.format_prompt(request, platform="matrix")
            self.assertIn(f"~~~text\n{expected}\n~~~", prompt)

    def test_secret_looking_and_control_reply_text_are_rejected(self):
        cases = [
            ("my secret token: abcdef123456", "text_contains_secret"),
            ("to\u200dken: abc123456", "text_contains_secret"),
            ("sk-\u200dabcdefghijklmnop", "text_contains_secret"),
            ("to\u034fken: abc123456", "text_contains_secret"),
            ("pass\ufe0fword: abcdef123456", "text_contains_secret"),
            ("sk-\U000E0100abcdefghijklmnop", "text_contains_secret"),
            ("a\u200dtoken: abcdef123456", "text_contains_secret"),
            ("a\u200dsk-abcdefghijklmnop", "text_contains_secret"),
            ("line1\nline2", "text_contains_control"),
            ("control \u202e bidi", "text_contains_control"),
            ("invisible\u034f text", "text_contains_control"),
            ("variation\ufe0f text", "text_contains_control"),
            ("tag\U000E0100 text", "text_contains_control"),
        ]
        for text, reason in cases:
            with self.subTest(reason=reason), patch("xbot_xapi.post_tweet") as post:
                result = self._handle(text=text)
            self.assertFalse(result["ok"])
            self.assertEqual(result["reason"], reason)
            post.assert_not_called()
        self.assertEqual(
            xbot_approval.ApprovalBroker(profile_home=self.td).list_requests(), []
        )

    def test_emoji_variation_selector_direct_reply_accepted(self):
        for text in (
            "Love it ❤️",
            "⚠️ important",
            "1️⃣ first",
            "☺︎ quiet",
        ):
            with self.subTest(text=text):
                self.assertEqual(
                    xbot_operator_reply._exact_text_error(text), ""
                )
        with patch("xbot_xapi.post_tweet") as post:
            result = self._handle(text="Love it ❤️")
        post.assert_not_called()
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "pending_approval")

    def test_zwj_family_emoji_and_nbsp_preserved_end_to_end(self):
        signature = "👨‍👩‍👧‍👦\u00a0automated reply"
        body = "hello\u00a0👨‍👩‍👧‍👦 world"
        final_text = body + " " + signature
        import hashlib

        with patch.dict(
            os.environ, {"XBOT_REPLY_SIGNATURE": signature}, clear=False
        ):
            result = self._handle(text=body)
            self.assertTrue(result["ok"], result)
            request = self._request(result["request_id"])
            self.assertEqual(request["summary"]["reply_text"], final_text)
            self.assertEqual(request["meta"]["reply_text"], final_text)
            self.assertEqual(request["summary"]["reply_signature"], signature)
            self.assertEqual(request["meta"]["reply_signature"], signature)
            digest = hashlib.sha256(final_text.encode("utf-8")).hexdigest()
            self.assertEqual(request["summary"]["reply_text_sha256"], digest)
            self.assertEqual(request["meta"]["reply_text_sha256"], digest)
            prompt = xbot_approval.format_prompt(
                request, platform="telegram", telegram_buttons=True
            )
            self.assertIn(f"```\n{final_text}\n```", prompt)
            claimed = self._approve_and_claim(result["request_id"])
            with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
                "xbot_xapi.post_tweet", return_value={"data": {"id": "999"}}
            ) as post:
                executed = xbot_operator_reply.execute_approved_reply(
                    claimed, profile_home=self.td
                )
        self.assertEqual(executed["status"], "dispatched", executed)
        post.assert_called_once_with(final_text, reply_to="100")

    def test_multi_space_signature_is_preserved_exactly(self):
        signature = "🤖  automated   reply"
        final_text = "hello " + signature
        with patch.dict(
            os.environ, {"XBOT_REPLY_SIGNATURE": signature}, clear=False
        ):
            result = self._handle(text="hello")
            self.assertTrue(result["ok"], result)
            request = self._request(result["request_id"])
            self.assertEqual(request["summary"]["reply_text"], final_text)
            self.assertEqual(request["summary"]["reply_signature"], signature)
            prompt = xbot_approval.format_prompt(request, platform="matrix")
            self.assertIn(f"~~~text\n{final_text}\n~~~", prompt)
            claimed = self._approve_and_claim(result["request_id"])
            with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
                "xbot_xapi.post_tweet", return_value={"data": {"id": "999"}}
            ) as post:
                executed = xbot_operator_reply.execute_approved_reply(
                    claimed, profile_home=self.td
                )
        self.assertEqual(executed["status"], "dispatched", executed)
        post.assert_called_once_with(final_text, reply_to="100")

    def test_telegram_prompt_over_limit_fails_closed_without_clipping(self):
        long_reply = "x" * 5000
        now = int(time.time())
        request = {
            "request_id": "r-test",
            "kind": "reply",
            "expires_at": now + 60,
            "summary": {
                "direct_reply": True,
                "tweet_id": "100",
                "author_username": "alice",
                "tweet_text": "hi",
                "reply_text": long_reply,
            },
        }
        with self.assertRaises(ValueError):
            xbot_approval.format_prompt(
                request, now=now, platform="telegram", telegram_buttons=True
            )
        matrix_prompt = xbot_approval.format_prompt(
            request, now=now, platform="matrix"
        )
        self.assertIn(f"~~~text\n{long_reply}\n~~~", matrix_prompt)

    def test_tampered_reply_hash_is_gate_rejected(self):
        result = self._handle(text="hello")
        rid = result["request_id"]
        broker = xbot_approval.ApprovalBroker(profile_home=self.td)
        stored = broker.get_request(rid)
        summary = json.loads(json.dumps(stored["summary"]))
        meta = json.loads(json.dumps(stored["meta"]))
        summary["reply_text"] = "tampered"
        meta["reply_text"] = "tampered"
        with broker._tx() as conn:
            conn.execute(
                "UPDATE approval_requests SET summary_json=?, meta_json=?"
                " WHERE profile_id=? AND request_id=?",
                (json.dumps(summary), json.dumps(meta), broker.profile_id, rid),
            )
        request = self._approve_and_claim(rid)
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet"
        ) as post:
            executed = xbot_operator_reply.execute_approved_reply(
                request, profile_home=self.td
            )
        self.assertEqual(executed["status"], "gate_rejected")
        self.assertIn("binding", executed["error"])
        post.assert_not_called()

    def test_context_mode_returns_thread_quoted_and_media_without_request(self):
        self.tweets["500"] = (
            {
                "id": "500",
                "author_id": "1001",
                "conversation_id": "502",
                "text": "what do you think of this chain?",
                "referenced_tweets": [
                    {"type": "replied_to", "id": "501"},
                    {"type": "quoted", "id": "503"},
                ],
                "attachments": {"media_keys": ["m1"]},
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {
                "m1": {
                    "media_key": "m1",
                    "type": "photo",
                    "url": "https://pbs.twimg.com/media/example.jpg",
                    "alt_text": "diagram alt text",
                }
            },
        )
        self.tweets["501"] = (
            {
                "id": "501",
                "author_id": "1001",
                "conversation_id": "502",
                "text": "nearest parent",
                "referenced_tweets": [{"type": "replied_to", "id": "502"}],
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {},
        )
        self.tweets["502"] = (
            {
                "id": "502",
                "author_id": "1001",
                "conversation_id": "502",
                "text": "thread root",
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {},
        )
        self.tweets["503"] = (
            {
                "id": "503",
                "author_id": "1003",
                "conversation_id": "503",
                "text": "quoted post text",
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "bob",
            {},
        )
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch):
            result = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "500"}, profile_home=self.td
            )
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "context_only")
        self.assertNotIn("request_id", result)
        self.assertEqual(result["target"]["text"], "what do you think of this chain?")
        self.assertEqual([item["tweet_id"] for item in result["thread"]], ["501", "502"])
        self.assertEqual(result["thread"][0]["text"], "nearest parent")
        self.assertEqual(result["quoted"]["tweet_id"], "503")
        self.assertEqual(result["quoted"]["text"], "quoted post text")
        self.assertEqual(result["target"]["media"][0]["alt"], "diagram alt text")
        self.assertIn(
            "https://pbs.twimg.com/media/example.jpg",
            result["target"]["media"][0]["url"],
        )
        created = self._handle(tweet_id="500", text="my composed reply")
        self.assertTrue(created["ok"], created)
        self.assertEqual(created["status"], "pending_approval")

    def test_valid_request_creates_one_shot_approval_without_posting(self):
        with patch("xbot_xapi.post_tweet") as post:
            result = self._handle(text="a clean reply")
            post.assert_not_called()
        self.assertTrue(result["ok"])
        self.assertEqual(result["status"], "pending_approval")
        request = self._request(result["request_id"])
        self.assertIsNotNone(request)
        assert request is not None
        self.assertEqual(request["kind"], "reply")
        self.assertEqual(request["status"], "pending_delivery")
        self.assertTrue(request["summary"]["direct_reply"])
        self.assertEqual(request["summary"]["reply_text"], "a clean reply")
        self.assertTrue(request["meta"]["direct_reply"])
        self.assertEqual(request["meta"]["reply_text"], "a clean reply")
        prompt = xbot_approval.format_prompt(request, platform="matrix")
        self.assertIn("X operator direct reply", prompt)
        self.assertNotIn("third-party thread override", prompt.lower())
        self.assertIn("a clean reply", prompt)
        self.assertIn("UNTRUSTED TWEET CONTENT", prompt)

    def test_accepts_url_target_and_operator_thread_reply(self):
        result = self._handle(
            tweet_id="https://x.com/alice/status/201",
            text="in-thread reply",
        )
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["target_tweet_id"], "201")

    def test_exact_sentinel_abstains_without_request_or_post(self):
        with patch("xbot_xapi.post_tweet") as post:
            result = self._handle(text="  NO_REPLY \n")
        post.assert_not_called()
        self.assertTrue(result["ok"])
        self.assertEqual(result["status"], "abstained")
        self.assertTrue(result["abstained"])
        self.assertEqual(
            xbot_approval.ApprovalBroker(profile_home=self.td).list_requests(), []
        )
        # Exactness: a substring is an ordinary reply.
        normal = self._handle(text="NO_REPLY is not a sentinel")
        self.assertTrue(normal["ok"])
        self.assertEqual(normal["status"], "pending_approval")

    def test_signed_no_reply_abstains_at_request_and_dry_run_preview(self):
        for dry_run in ("1", "0"):
            for text in (
                "NO_REPLY AI",
                "NO_REPLY\u200b AI",
                "NO\u200d_REPLY AI",
                "NO_REPLY\ufe0f AI",
                "NO_REPLY\u034f AI",
                "NO_REPLY AI\u200b",
                "NO_REPLY AI\ufe0f",
                "NO_REPLY AI\u034f",
                "NO_REPLY\u200b AI\u0301",
                "NO_REPLY\ufe0f AI\u0301",
                "NO_REPL\u0301Y AI\u0301",
            ):
                with self.subTest(dry_run=dry_run, text=repr(text)), patch.dict(
                    os.environ,
                    {
                        "XBOT_DRY_RUN": dry_run,
                        "XBOT_REPLY_SIGNATURE": "AI",
                    },
                    clear=False,
                ), patch("xbot_xapi.post_tweet") as post:
                    result = self._handle(text=text)
                post.assert_not_called()
                self.assertTrue(result["ok"], result)
                self.assertEqual(result["status"], "abstained")
                self.assertTrue(result["abstained"])
                self.assertEqual(result["text"], "")
                self.assertNotIn("NO_REPLY", str(result))
                self.assertEqual(
                    xbot_approval.ApprovalBroker(profile_home=self.td).list_requests(),
                    [],
                )

    def test_signed_no_reply_with_emoji_vs_abstains_and_dedupes_reply(self):
        signature = "⚠️ important"
        for text in (
            "NO_REPLY ⚠️ important",
            "NO_REPLY ⚠︎ important\u200b",
            "NO_REPLY ⚠️ important\ufe0f",
        ):
            with self.subTest(text=repr(text)), patch.dict(
                os.environ,
                {"XBOT_DRY_RUN": "0", "XBOT_REPLY_SIGNATURE": signature},
                clear=False,
            ), patch("xbot_xapi.post_tweet") as post:
                result = self._handle(text=text)
            post.assert_not_called()
            self.assertTrue(result["ok"], result)
            self.assertEqual(result["status"], "abstained")
            self.assertEqual(
                xbot_approval.ApprovalBroker(profile_home=self.td).list_requests(),
                [],
            )
        with patch.dict(
            os.environ,
            {"XBOT_DRY_RUN": "0", "XBOT_REPLY_SIGNATURE": signature},
            clear=False,
        ), patch("xbot_xapi.post_tweet") as post:
            result = self._handle(text="hello ⚠︎ important")
        post.assert_not_called()
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "pending_approval")
        request = self._request(result["request_id"])
        self.assertEqual(request["summary"]["reply_text"], "hello " + signature)
        self.assertEqual(request["meta"]["reply_text"], "hello " + signature)

    def test_approved_sentinel_execution_is_gate_rejected_without_charge(self):
        result = self._handle(text="hello")
        rid = result["request_id"]
        broker = xbot_approval.ApprovalBroker(profile_home=self.td)
        stored = broker.get_request(rid)
        summary = json.loads(json.dumps(stored["summary"]))
        meta = json.loads(json.dumps(stored["meta"]))
        summary["reply_text"] = "NO_REPLY"
        meta["reply_text"] = "NO_REPLY"
        with broker._tx() as conn:
            conn.execute(
                "UPDATE approval_requests SET summary_json=?, meta_json=?"
                " WHERE profile_id=? AND request_id=?",
                (json.dumps(summary), json.dumps(meta), broker.profile_id, rid),
            )
        request = self._approve_and_claim(rid)
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet"
        ) as post:
            executed = xbot_operator_reply.execute_approved_reply(
                request, profile_home=self.td
            )
        post.assert_not_called()
        self.assertEqual(executed["status"], "gate_rejected")
        self.assertIn("sentinel", executed["error"])
        store = self._store()
        self.assertIsNone(store.get_reply_claim("100"))
        day = xbot_store.utc_day(store.now())
        self.assertEqual(store.usage_count("reply", "", day), 0)

    def test_operator_reply_appends_signature_and_uses_weighted_budget(self):
        signature = "🤖 automated reply"
        with patch.dict(
            os.environ, {"XBOT_REPLY_SIGNATURE": signature}, clear=False
        ):
            too_long = self._handle(text="你" * 140)
            self.assertFalse(too_long["ok"])
            self.assertEqual(too_long["reason"], "text_over_280")
            result = self._handle(text="hello")
            self.assertTrue(result["ok"], result)
            request = self._approve_and_claim(result["request_id"])
            with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
                "xbot_xapi.post_tweet", return_value={"data": {"id": "999"}}
            ) as post:
                executed = xbot_operator_reply.execute_approved_reply(
                    request, profile_home=self.td
                )
        self.assertEqual(executed["status"], "dispatched", executed)
        post.assert_called_once_with("hello " + signature, reply_to="100")

    def test_rejects_invalid_target_and_text_cases(self):
        cases = [
            ("300", "hi", "target_author_not_allowlisted"),
            ("400", "hi", "self_tweet"),
            ("100", "@stranger hi", "text_contains_disallowed_content"),
            ("100", "https://example.com", "text_empty_after_sanitize"),
            ("100", "x" * 281, "text_over_280"),
            ("100", "   ", "text_required"),
            ("not-an-id", "hi", "tweet_id_or_url_required"),
        ]
        for tweet_id, text, reason in cases:
            with self.subTest(tweet_id=tweet_id, reason=reason):
                result = self._handle(tweet_id=tweet_id, text=text)
                self.assertFalse(result["ok"])
                self.assertEqual(result["reason"], reason)

    def test_failed_owner_thread_request_dedupe_recovery_via_xbot_reply(self):
        now = int(time.time())
        broker = xbot_approval.ApprovalBroker(
            profile_home=self.td, now=lambda: now
        )
        created = broker.create_request(
            "reply",
            "402",
            event_uuid="evt-402",
            author_id="1001",
            author_username="alice",
            conversation_id="400",
            trigger="stream",
            summary={
                "tweet_id": "402",
                "author_username": "alice",
                "tweet_text": "operator reply inside bot-rooted thread",
                "approval_reason": "third_party_thread_override",
                "override_scope": {
                    "gate": "owner_thread",
                    "tweet_id": "402",
                    "conversation_id": "400",
                    "author_id": "1001",
                    "author_username": "alice",
                    "author_allowlisted": True,
                    "reason": "bot-rooted thread",
                },
            },
            meta={"approval_reason": "third_party_thread_override"},
            now=now,
        )
        self.assertTrue(created.get("created"), created)
        old_rid = created["request"]["request_id"]
        with patch.dict(
            os.environ, {"XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS": "1"}
        ):
            self.assertIsNotNone(broker.claim_delivery(old_rid, "gw", now=now))
            failed = broker.attach_deliveries(
                old_rid,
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
            self.assertFalse(failed["retryable"])
        self.assertEqual(
            broker.get_request(old_rid)["status"], "delivery_failed"
        )
        result = self._handle(tweet_id="402", text="recovered direct reply")
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "pending_approval")
        self.assertNotEqual(result["request_id"], old_rid)
        self.assertTrue(result["bot_rooted_owner_thread"])
        fresh = self._request(result["request_id"])
        self.assertIsNotNone(fresh)
        assert fresh is not None
        self.assertTrue(fresh["summary"]["bot_rooted_owner_thread"])

    def test_bot_rooted_owner_thread_request_execute_and_tamper(self):
        result = self._handle(tweet_id="402", text="reply in bot-rooted owner thread")
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "pending_approval")
        self.assertFalse(result["override_required"])
        self.assertTrue(result["bot_rooted_owner_thread"])
        request = self._request(result["request_id"])
        self.assertIsNotNone(request)
        assert request is not None
        self.assertTrue(request["summary"]["operator_conversation"])
        self.assertTrue(request["meta"]["target_operator_conversation"])
        self.assertTrue(request["summary"]["bot_rooted_owner_thread"])
        self.assertTrue(request["meta"]["target_bot_rooted_owner_thread"])
        self.assertFalse(request["summary"]["conversation_root_author_allowlisted"])
        self.assertEqual(request["conversation_id"], "400")
        self.assertNotIn("override_scope", request["summary"])
        self.assertNotIn("override_scope", request["meta"])
        prompt = xbot_approval.format_prompt(request, platform="matrix")
        self.assertIn("bot-rooted owner thread", prompt)
        self.assertIn("thread_root_author: @zero_two_bot (id 999)", prompt)
        claimed = self._approve_and_claim(result["request_id"])
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet", return_value={"data": {"id": "999"}}
        ) as post:
            executed = xbot_operator_reply.execute_approved_reply(
                claimed, profile_home=self.td
            )
        self.assertEqual(executed["status"], "dispatched", executed)
        post.assert_called_once_with(
            "reply in bot-rooted owner thread", reply_to="402"
        )
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch):
            target = xbot_operator_reply._validate_target(
                "402", xbot_worker.load_config(profile_home=self.td)
            )[0]
        self.assertIsNotNone(target)
        tampered_target = dict(target)
        tampered_target["bot_rooted_owner_thread"] = False
        with patch(
            "xbot_operator_reply._validate_target",
            return_value=(tampered_target, ""),
        ), patch("xbot_xapi.post_tweet") as post2:
            rejected = xbot_operator_reply.execute_approved_reply(
                claimed, profile_home=self.td
            )
        self.assertEqual(rejected["status"], "gate_rejected")
        self.assertIn("conversation root identity mismatch", rejected["error"])
        post2.assert_not_called()

    def test_bot_rooted_requires_exact_bot_id_and_username_mismatch_fails_closed(self):
        with patch.dict(
            os.environ,
            {"XBOT_USER_ID": "", "XBOT_ALLOWLIST": "1001,999"},
        ):
            # No numeric bot identity: the summon preflight fails closed before
            # any approval request can be created.
            result = self._handle(tweet_id="402", text="reply without configured bot id")
            self.assertFalse(result["ok"], result)
            self.assertEqual(result["status"], "rejected")
            self.assertEqual(result["reason"], "summon_check_failed")
            self.assertEqual(result["summon_detail"], "bot_identity_unavailable")
            self.assertEqual(
                xbot_approval.ApprovalBroker(profile_home=self.td).list_requests(),
                [],
            )
        self.tweets["405"] = (
            {
                "id": "405",
                "author_id": "1001",
                "conversation_id": "400",
                "text": "reply in bot thread",
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {},
        )
        with patch.dict(
            os.environ,
            {"XBOT_USER_ID": "999", "XBOT_BOT_USERNAME": "different_bot"},
        ):
            mismatched = self._handle(tweet_id="405", text="reply")
            self.assertFalse(mismatched["ok"])
            self.assertEqual(
                mismatched["reason"], "conversation_root_unverified"
            )
        self.tweets["400"] = (
            {
                "id": "400",
                "author_id": "1004",
                "conversation_id": "400",
                "text": "spoof root",
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "zero_two_bot",
            {},
        )
        self.tweets["406"] = (
            {
                "id": "406",
                "author_id": "1001",
                "conversation_id": "400",
                "text": "reply in spoof thread",
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {},
        )
        with patch.dict(
            os.environ, {"XBOT_USER_ID": "", "XBOT_BOT_USERNAME": "zero_two_bot"}
        ):
            # Handle-only bot identity is mutable and fails the summon preflight
            # closed (no numeric id can authorize a write).
            spoof = self._handle(tweet_id="406", text="reply")
            self.assertFalse(spoof["ok"], spoof)
            self.assertEqual(spoof["reason"], "summon_check_failed")
            self.assertEqual(spoof["summon_detail"], "bot_identity_unavailable")

    def test_duplicate_request_is_suppressed(self):
        first = self._handle()
        second = self._handle()
        self.assertTrue(first["ok"])
        self.assertFalse(second["ok"])
        self.assertIn(second["status"], ("duplicate", "rejected"))
        self.assertEqual(second["reason"], "already_requested")

    def test_approved_execution_posts_once_and_records_state(self):
        result = self._handle(text="exact operator text")
        rid = result["request_id"]
        request = self._approve_and_claim(rid)
        with patch(
            "xbot_worker._fetch_tweet", side_effect=self._fetch
        ), patch(
            "xbot_xapi.post_tweet", return_value={"data": {"id": "999"}}
        ) as post:
            executed = xbot_operator_reply.execute_approved_reply(
                request, profile_home=self.td
            )
        self.assertEqual(executed["status"], "dispatched", executed)
        post.assert_called_once_with("exact operator text", reply_to="100")
        claim = self._store().get_reply_claim("100")
        self.assertEqual(claim["status"], "replied")
        self.assertEqual(claim["reply_id"], "999")
        self.assertEqual(int(claim["direct"]), 1)
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet"
        ) as post2:
            again = xbot_operator_reply.execute_approved_reply(
                request, profile_home=self.td
            )
        self.assertEqual(again["status"], "gate_rejected")
        self.assertIn("already_replied", again["error"])
        post2.assert_not_called()

    def test_pre_send_rate_limit_releases_claim_and_after_send_stays_terminal(self):
        os.environ["XBOT_MAX_REPLIES_PER_USER_DAY"] = "5"
        self.addCleanup(
            os.environ.pop, "XBOT_MAX_REPLIES_PER_USER_DAY", None
        )
        result = self._handle(tweet_id="100", text="retry me")
        request = self._approve_and_claim(result["request_id"])
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet",
            side_effect=xbot_rate_limit.RateLimitError(
                "writer lease busy", kind="writer_lease_busy"
            ),
        ):
            failed = xbot_operator_reply.execute_approved_reply(
                request, profile_home=self.td
            )
        self.assertEqual(failed["status"], "post_failed", failed)
        self.assertTrue(failed.get("retryable"))
        store = self._store()
        self.assertIsNone(store.get_reply_claim("100"))
        day = xbot_store._utc_day(store.now())
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "1001", day), 0)
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet", return_value={"data": {"id": "999"}}
        ):
            retry = xbot_operator_reply.execute_approved_reply(
                request, profile_home=self.td
            )
        self.assertEqual(retry["status"], "dispatched", retry)
        self.assertEqual(store.get_reply_claim("100")["status"], "replied")

        result2 = self._handle(tweet_id="200", text="terminal")
        request2 = self._approve_and_claim(result2["request_id"])
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet",
            side_effect=xbot_rate_limit.RateLimitError(
                "HTTP 503",
                kind="rate_limited",
                after_send=True,
                phase="after_send",
                status=503,
                action="post",
                mutating=True,
            ),
        ):
            terminal = xbot_operator_reply.execute_approved_reply(
                request2, profile_home=self.td
            )
        self.assertEqual(terminal["status"], "post_failed", terminal)
        self.assertFalse(terminal.get("retryable"))
        self.assertEqual(store.get_reply_claim("200")["status"], "failed")
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet"
        ) as post:
            replay = xbot_operator_reply.execute_approved_reply(
                request2, profile_home=self.td
            )
        self.assertEqual(replay["status"], "gate_rejected")
        self.assertIn("already_claimed", replay["error"])
        post.assert_not_called()

    def test_execution_rechecks_all_gates(self):
        result = self._handle()
        request = self._approve_and_claim(result["request_id"])
        cases = [
            ({"XBOT_ALLOW_OPERATOR_REPLIES": "0"}, "operator replies disabled"),
            ({"XBOT_APPROVAL_MODE": "off"}, "approval mode disabled"),
            ({"XBOT_DRY_RUN": "1"}, "dry run enabled"),
        ]
        for env_change, expected in cases:
            with self.subTest(expected=expected):
                old = {k: os.environ.get(k) for k in env_change}
                os.environ.update(env_change)
                try:
                    with patch("xbot_xapi.post_tweet") as post:
                        executed = xbot_operator_reply.execute_approved_reply(
                            request, profile_home=self.td
                        )
                    self.assertEqual(executed["status"], "gate_rejected")
                    self.assertIn(expected, executed["error"])
                    post.assert_not_called()
                finally:
                    for k, value in old.items():
                        if value is None:
                            os.environ.pop(k, None)
                        else:
                            os.environ[k] = value

    def test_execution_rejects_changed_author_or_text_and_api_failure(self):
        result = self._handle(text="exact text")
        request = self._approve_and_claim(result["request_id"])
        self.assertEqual(request["status"], "dispatching")
        original = self.tweets["100"]
        self.tweets["100"] = (
            {
                "id": "100",
                "author_id": "1002",
                "conversation_id": "100",
                "text": "changed",
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "stranger",
            {},
        )
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet"
        ) as post:
            executed = xbot_operator_reply.execute_approved_reply(
                request, profile_home=self.td
            )
        self.assertEqual(executed["status"], "gate_rejected")
        post.assert_not_called()
        self.tweets["100"] = original
        request["meta"]["reply_text"] = "changed text"
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet"
        ) as post:
            executed = xbot_operator_reply.execute_approved_reply(
                request, profile_home=self.td
            )
        self.assertEqual(executed["status"], "gate_rejected")
        post.assert_not_called()
        request["meta"]["reply_text"] = "exact text"
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet", side_effect=RuntimeError("x api down")
        ):
            executed = xbot_operator_reply.execute_approved_reply(
                request, profile_home=self.td
            )
        self.assertEqual(executed["status"], "unknown")
        store = self._store()
        claim = store.get_reply_claim("100")
        self.assertEqual(claim["status"], "reserved")
        self.assertEqual(claim["reply_id"], "")
        day = xbot_store.utc_day(store.now())
        self.assertEqual(store.usage_count("reply", "", day), 1)
        self.assertEqual(store.usage_count("reply", "1001", day), 1)
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet"
        ) as post:
            replay = xbot_operator_reply.execute_approved_reply(
                request, profile_home=self.td
            )
        self.assertEqual(replay["status"], "gate_rejected")
        self.assertIn("already_claimed", replay["error"])
        post.assert_not_called()

    def test_third_party_context_mode_is_read_only(self):
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet"
        ) as post:
            result = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "301"}, profile_home=self.td
            )
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "context_only")
        self.assertNotIn("request_id", result)
        self.assertEqual(result["target"]["author"], "alice")
        self.assertEqual([item["tweet_id"] for item in result["thread"]], ["300"])
        self.assertEqual(result["thread"][0]["author"], "stranger")
        post.assert_not_called()
        self.assertEqual(
            xbot_approval.ApprovalBroker(profile_home=self.td).list_requests(), []
        )

    def test_third_party_text_creates_labeled_override_request(self):
        result = self._handle(tweet_id="301", text="my own reply")
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "pending_approval")
        request = self._request(result["request_id"])
        self.assertIsNotNone(request)
        assert request is not None
        summary_scope = request["summary"]["override_scope"]
        meta_scope = request["meta"]["override_scope"]
        self.assertEqual(summary_scope, meta_scope)
        self.assertEqual(summary_scope["gate"], "owner_thread")
        self.assertEqual(summary_scope["tweet_id"], "301")
        self.assertEqual(summary_scope["conversation_id"], "300")
        self.assertEqual(summary_scope["author_id"], "1001")
        self.assertEqual(summary_scope["author_username"], "alice")
        self.assertTrue(summary_scope["author_allowlisted"])
        self.assertEqual(summary_scope["root_author_id"], "1002")
        self.assertEqual(summary_scope["root_author_username"], "stranger")
        self.assertFalse(summary_scope["root_author_allowlisted"])
        self.assertEqual(
            request["summary"]["approval_reason"], "third_party_thread_override"
        )
        self.assertEqual(request["meta"]["approval_reason"], "third_party_thread_override")
        prompt = xbot_approval.format_prompt(request, platform="matrix")
        self.assertIn("X operator direct reply — third-party thread override", prompt)
        self.assertIn("tweet_id: 301", prompt)
        self.assertIn("thread_root_author: @stranger (id 1002)", prompt)
        self.assertIn("conversation_id: 300", prompt)
        self.assertIn("my own reply", prompt)
        self.assertIn("exactly ONE reply", prompt)

    def test_override_execution_posts_once_records_state_and_audits(self):
        result = self._handle(tweet_id="301", text="override reply")
        request = self._approve_and_claim(result["request_id"])
        with patch(
            "xbot_worker._fetch_tweet", side_effect=self._fetch
        ), patch(
            "xbot_xapi.post_tweet", return_value={"data": {"id": "999"}}
        ) as post:
            executed = xbot_operator_reply.execute_approved_reply(
                request, profile_home=self.td
            )
        self.assertEqual(executed["status"], "dispatched", executed)
        post.assert_called_once_with("override reply", reply_to="301")
        store = self._store()
        claim = store.get_reply_claim("301")
        self.assertEqual(claim["status"], "replied")
        self.assertEqual(claim["reply_id"], "999")
        day = xbot_store.utc_day(store.now())
        self.assertEqual(store.usage_count("reply", "", day), 1)
        self.assertEqual(store.usage_count("reply", "1001", day), 1)
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet"
        ) as post2:
            replay = xbot_operator_reply.execute_approved_reply(
                request, profile_home=self.td
            )
        self.assertEqual(replay["status"], "gate_rejected")
        post2.assert_not_called()
        self.assertIn("already_replied", replay["error"])

    def test_override_denied_or_expired_request_never_posts(self):
        now = int(time.time())
        denied_result = self._handle(tweet_id="301", text="deny this override")
        self.assertTrue(denied_result["ok"], denied_result)
        denied_rid = denied_result["request_id"]
        broker = xbot_approval.ApprovalBroker(profile_home=self.td)
        self.assertIsNotNone(broker.claim_delivery(denied_rid, "test", now=now))
        broker.attach_deliveries(
            denied_rid,
            [
                {
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$deny",
                    "status": "sent",
                }
            ],
            now=now,
        )
        decided = broker.decide(
            denied_rid,
            "deny",
            {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
            expected_delivery={
                "platform": "matrix",
                "chat_id": "!room:s",
                "message_id": "$deny",
            },
            now=now,
        )
        self.assertTrue(decided.get("ok"), decided)
        denied_request = broker.get_request(denied_rid)
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet"
        ) as post:
            executed = xbot_operator_reply.execute_approved_reply(
                denied_request, profile_home=self.td
            )
        self.assertEqual(executed["status"], "gate_rejected")
        post.assert_not_called()

        self.tweets["302"] = (
            {
                "id": "302",
                "author_id": "1001",
                "conversation_id": "300",
                "text": "operator reply in third-party thread (expiry)",
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {},
        )
        expired_result = self._handle(tweet_id="302", text="expire this override")
        self.assertTrue(expired_result["ok"], expired_result)
        expired_rid = expired_result["request_id"]
        expired_request = self._request(expired_rid)
        self.assertIsNotNone(expired_request)
        assert expired_request is not None
        broker.expire_due(now=int(expired_request["expires_at"]) + 1)
        expired_request = broker.get_request(expired_rid)
        self.assertEqual(expired_request["status"], "expired")
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet"
        ) as post:
            executed2 = xbot_operator_reply.execute_approved_reply(
                expired_request, profile_home=self.td
            )
        self.assertEqual(executed2["status"], "gate_rejected")
        post.assert_not_called()

    def test_override_execution_rejects_scope_identity_and_text_changes(self):
        result = self._handle(tweet_id="301", text="override reply")
        request = self._approve_and_claim(result["request_id"])
        original_target = self.tweets["301"]
        original_root = self.tweets["300"]

        def attempt(request_obj):
            with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
                "xbot_xapi.post_tweet"
            ) as post:
                executed = xbot_operator_reply.execute_approved_reply(
                    request_obj, profile_home=self.td
                )
            self.assertEqual(executed["status"], "gate_rejected", executed)
            post.assert_not_called()

        # Root author changes (scope root mismatch).
        self.tweets["300"] = (
            {
                "id": "300",
                "author_id": "1005",
                "conversation_id": "300",
                "text": "changed root",
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "other",
            {},
        )
        attempt(request)
        self.tweets["300"] = original_root

        # Root becomes operator-authored (no override should remain).
        self.tweets["300"] = (
            {
                "id": "300",
                "author_id": "1001",
                "conversation_id": "300",
                "text": "now operator root",
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {},
        )
        attempt(request)
        self.tweets["300"] = original_root

        # Target text changes between request and execution.
        self.tweets["301"] = (
            dict(original_target[0], text="changed target text"),
            original_target[1],
            original_target[2],
        )
        attempt(request)
        self.tweets["301"] = original_target

        # Target author removed from allowlist.
        os.environ["XBOT_ALLOWLIST"] = "1007"
        try:
            attempt(request)
        finally:
            os.environ["XBOT_ALLOWLIST"] = "1001"

        # Deleted conversation root fails closed.
        del self.tweets["300"]
        attempt(request)
        self.tweets["300"] = original_root

        # Same tweet under a different third-party root fails closed.
        self.tweets["303"] = (
            {
                "id": "303",
                "author_id": "1005",
                "conversation_id": "303",
                "text": "different third-party root",
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "other",
            {},
        )
        self.tweets["301"] = (
            dict(original_target[0], conversation_id="303"),
            original_target[1],
            original_target[2],
        )
        attempt(request)
        self.tweets["301"] = original_target
        # Forge the stored scope to a mismatched root id in one copy.
        forged = json.loads(json.dumps(request))
        forged["summary"]["override_scope"]["root_author_id"] = "1006"
        attempt(forged)

        # Summary/meta text mismatch.
        forged2 = json.loads(json.dumps(request))
        forged2["meta"]["reply_text"] = "different text"
        attempt(forged2)

        # Summary/meta scope disagreement.
        forged3 = json.loads(json.dumps(request))
        forged3["meta"]["override_scope"]["conversation_id"] = "999"
        attempt(forged3)

    def test_override_dry_run_caps_and_root_self_fail_closed(self):
        os.environ["XBOT_DRY_RUN"] = "1"
        with patch("xbot_xapi.post_tweet") as post:
            result = self._handle(tweet_id="301", text="dry run override")
        self.assertTrue(result["ok"])
        self.assertEqual(result["status"], "dry_run")
        self.assertTrue(result["override_required"])
        post.assert_not_called()
        self.assertEqual(
            xbot_approval.ApprovalBroker(profile_home=self.td).list_requests(), []
        )
        os.environ["XBOT_DRY_RUN"] = "0"

        # Per-user cap blocks before approval request creation.
        seed_store = self._store()
        seed_store.claim_mention(
            "seed-cap",
            author="alice",
            author_id="1001",
            event_uuid="seed-cap-evt",
            max_day=10,
            max_user_day=10,
            allowlist_generation=seed_store.get_allowlist_generation(),
        )
        cap = self._handle(tweet_id="301", text="over cap")
        self.assertFalse(cap["ok"])
        self.assertEqual(cap["reason"], "per_user_reply_cap")
        self.assertEqual(
            xbot_approval.ApprovalBroker(profile_home=self.td).list_requests(), []
        )

    def test_operator_reply_cooldown_blocks_before_request_and_at_execution(self):
        os.environ["XBOT_OPERATOR_REPLY_COOLDOWN_SECONDS"] = "3600"
        try:
            self._seed_cooldown(int(time.time()) - 10)
            blocked = self._handle(tweet_id="301", text="too soon")
            self.assertFalse(blocked["ok"])
            self.assertEqual(blocked["reason"], "operator_reply_cooldown")

            self._seed_cooldown(int(time.time()) - 4000)
            created = self._handle(tweet_id="301", text="later reply")
            self.assertTrue(created["ok"], created)
            request = self._approve_and_claim(created["request_id"])

            self._seed_cooldown(int(time.time()) - 10)
            with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
                "xbot_xapi.post_tweet"
            ) as post:
                executed = xbot_operator_reply.execute_approved_reply(
                    request, profile_home=self.td
                )
            self.assertEqual(executed["status"], "gate_rejected")
            self.assertIn("cooldown", executed["error"])
            post.assert_not_called()
        finally:
            os.environ.pop("XBOT_OPERATOR_REPLY_COOLDOWN_SECONDS", None)

    def test_operator_reply_profile_isolation(self):
        result = self._handle(tweet_id="301", text="profile one reply")
        request = self._approve_and_claim(result["request_id"])
        with tempfile.TemporaryDirectory() as other:
            broker = xbot_approval.ApprovalBroker(profile_home=other)
            self.assertEqual(broker.list_requests(), [])
            with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
                "xbot_xapi.post_tweet"
            ) as post:
                executed = xbot_operator_reply.execute_approved_reply(
                    request, profile_home=other
                )
            self.assertEqual(executed["status"], "gate_rejected")
            post.assert_not_called()

    def test_rejected_when_target_already_in_state(self):
        self._store().record_reply("100", author="alice", reply_id="prior")
        result = self._handle()
        self.assertFalse(result["ok"])
        self.assertEqual(result["reason"], "already_replied")

    def _execute(self, request):
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet"
        ) as post:
            executed = xbot_operator_reply.execute_approved_reply(
                request, profile_home=self.td
            )
        return executed, post

    def test_execution_rejects_pending_delivery_request(self):
        result = self._handle(text="pending delivery")
        self.assertTrue(result["ok"], result)
        request = self._request(result["request_id"])
        executed, post = self._execute(request)
        self.assertEqual(executed["status"], "gate_rejected")
        self.assertIn("not approved", executed["error"])
        post.assert_not_called()
        self.assertIsNone(self._store().get_reply_claim("100"))

    def test_execution_rejects_delivered_pending_request(self):
        result = self._handle(text="delivered only")
        rid = result["request_id"]
        now = int(time.time())
        broker = xbot_approval.ApprovalBroker(profile_home=self.td)
        self.assertIsNotNone(broker.claim_delivery(rid, "test", now=now))
        broker.attach_deliveries(
            rid,
            [{"platform": "matrix", "chat_id": "!room:s", "message_id": "$evt", "status": "sent"}],
            now=now,
        )
        request = self._request(rid)
        self.assertEqual(request["status"], "pending")
        executed, post = self._execute(request)
        self.assertEqual(executed["status"], "gate_rejected")
        self.assertIn("not approved", executed["error"])
        post.assert_not_called()

    def test_execution_rejects_denied_and_expired_status(self):
        now = int(time.time())
        broker = xbot_approval.ApprovalBroker(profile_home=self.td)
        denied = self._handle(tweet_id="301", text="deny execution")
        rid = denied["request_id"]
        broker.claim_delivery(rid, "test", now=now)
        broker.attach_deliveries(
            rid,
            [{"platform": "matrix", "chat_id": "!room:s", "message_id": "$d", "status": "sent"}],
            now=now,
        )
        broker.decide(
            rid,
            "deny",
            {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
            expected_delivery={"platform": "matrix", "chat_id": "!room:s", "message_id": "$d"},
            now=now,
        )
        executed, post = self._execute(self._request(rid))
        self.assertEqual(executed["status"], "gate_rejected")
        self.assertIn("not approved", executed["error"])
        post.assert_not_called()

        self.tweets["303"] = (
            {
                "id": "303",
                "author_id": "1001",
                "conversation_id": "303",
                "text": "expiry target",
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {},
        )
        exp = self._handle(tweet_id="303", text="expire execution")
        self.assertTrue(exp["ok"], exp)
        exp_rid = exp["request_id"]
        exp_req = self._request(exp_rid)
        broker.expire_due(now=int(exp_req["expires_at"]) + 1)
        executed2, post2 = self._execute(self._request(exp_rid))
        self.assertEqual(executed2["status"], "gate_rejected")
        self.assertIn("not approved", executed2["error"])
        post2.assert_not_called()

    def test_execution_rejects_stored_wrong_kind(self):
        broker = xbot_approval.ApprovalBroker(profile_home=self.td)
        created = broker.create_request(
            "like",
            "100",
            event_uuid="",
            author_id="1001",
            author_username="alice",
            conversation_id="100",
            trigger="operator_reply",
            summary={"direct_reply": True},
            meta={"direct_reply": True},
        )
        self.assertTrue(created.get("created"), created)
        claimed = self._approve_and_claim(created["request"]["request_id"])
        forged = dict(claimed)
        forged["kind"] = "reply"
        executed, post = self._execute(forged)
        self.assertEqual(executed["status"], "gate_rejected")
        self.assertIn("not a reply request", executed["error"])
        post.assert_not_called()

    def test_execution_rejects_mismatched_direct_reply_flags(self):
        broker = xbot_approval.ApprovalBroker(profile_home=self.td)
        created = broker.create_request(
            "reply",
            "100",
            event_uuid="",
            author_id="1001",
            author_username="alice",
            conversation_id="100",
            trigger="operator_reply",
            summary={"direct_reply": True, "tweet_id": "100"},
            meta={"tweet_id": "100"},
        )
        self.assertTrue(created.get("created"), created)
        claimed = self._approve_and_claim(created["request"]["request_id"])
        forged = json.loads(json.dumps(claimed))
        forged["meta"]["direct_reply"] = True
        executed, post = self._execute(forged)
        self.assertEqual(executed["status"], "gate_rejected")
        self.assertIn("not a direct operator reply", executed["error"])
        post.assert_not_called()

        result = self._handle(tweet_id="200", text="valid reply")
        self.assertTrue(result["ok"], result)
        claimed = self._approve_and_claim(result["request_id"])
        forged = json.loads(json.dumps(claimed))
        forged["summary"]["direct_reply"] = False
        executed2, post2 = self._execute(forged)
        self.assertEqual(executed2["status"], "gate_rejected")
        self.assertIn("not a direct operator reply", executed2["error"])
        post2.assert_not_called()

    def test_direct_reply_records_replied_ids_for_cross_path_dedupe(self):
        result = self._handle(text="record me")
        request = self._approve_and_claim(result["request_id"])
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet", return_value={"data": {"id": "999"}}
        ):
            executed = xbot_operator_reply.execute_approved_reply(
                request, profile_home=self.td
            )
        self.assertEqual(executed["status"], "dispatched", executed)
        store = self._store()
        self.assertTrue(store.is_taken("100"))
        self.assertTrue(store.is_replied("100"))
        self.assertEqual(
            xbot_operator_reply._state_reply_status("100", profile_home=self.td),
            "already_replied",
        )
        blocked = self._handle(text="mention path must skip")
        self.assertFalse(blocked["ok"])
        self.assertEqual(blocked["reason"], "already_replied")
        self.assertTrue(store.is_taken("100"))
        blocked2 = self._handle(text="direct reply dedupe")
        self.assertFalse(blocked2["ok"])
        self.assertEqual(blocked2["reason"], "already_replied")

    def test_execution_post_bind_generation_change_terminalizes_outbound_action(self):
        result = self._handle(tweet_id="100", text="hello")
        self.assertTrue(result["ok"], result)
        request = self._approve_and_claim(result["request_id"])
        store = self._store()
        gen = int(store.get_allowlist_generation())
        with patch.object(
            xbot_store.SqliteStore,
            "get_allowlist_generation",
            side_effect=[gen, gen, gen + 1],
        ), patch(
            "xbot_worker._fetch_tweet", side_effect=self._fetch
        ), patch("xbot_xapi.post_tweet") as post:
            executed = xbot_operator_reply.execute_approved_reply(
                request, profile_home=self.td
            )
        self.assertEqual(executed["status"], "gate_rejected", executed)
        self.assertIn("allowlist changed", executed["error"])
        post.assert_not_called()
        actions = xbot_operator_reply.xbot_outbound.OutboundLedger(
            profile_home=self.td
        ).list_actions(request_id=request["request_id"])
        action_row = actions[0] if actions else {}
        self.assertEqual(action_row.get("state"), "gate_rejected")
        self.assertIsNone(action_row.get("write_started_at"))
        broker = xbot_approval.ApprovalBroker(profile_home=self.td)
        self.assertEqual(
            broker.get_request(request["request_id"])["status"],
            "gate_rejected",
        )

    def test_execution_allows_renamed_or_missing_username_by_numeric_id(self):
        with patch.dict(os.environ, {"XBOT_MAX_REPLIES_PER_USER_DAY": "5"}):
            for index, observed_handle in enumerate(("renamed_alice", "")):
                tweet_id = str(1100 + index)
                self.tweets[tweet_id] = (
                    {
                        "id": tweet_id,
                        "author_id": "1001",
                        "conversation_id": tweet_id,
                        "text": "operator tweet",
                        "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
                    },
                    "alice",
                    {},
                )
                result = self._handle(tweet_id=tweet_id, text="hello renamed")
                self.assertTrue(result["ok"], result)
                request = self._approve_and_claim(result["request_id"])
                self.tweets[tweet_id] = (
                    {
                        "id": tweet_id,
                        "author_id": "1001",
                        "conversation_id": tweet_id,
                        "text": "operator tweet",
                        "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
                    },
                    observed_handle,
                    {},
                )
                with patch(
                    "xbot_worker._fetch_tweet", side_effect=self._fetch
                ), patch(
                    "xbot_xapi.post_tweet",
                    return_value={"data": {"id": "999"}},
                ) as post:
                    executed = xbot_operator_reply.execute_approved_reply(
                        request, profile_home=self.td
                    )
                self.assertEqual(executed["status"], "dispatched", executed)
                post.assert_called_once()

    def test_max_day_zero_rejected_before_request_and_at_execution(self):
        result = self._handle(text="no cap zero")
        request = self._approve_and_claim(result["request_id"])
        os.environ["XBOT_MAX_DAILY_REPLIES"] = "0"
        try:
            before = self._handle(tweet_id="200", text="zero cap create")
            self.assertFalse(before["ok"])
            self.assertEqual(before["reason"], "daily_reply_cap")
            requests = xbot_approval.ApprovalBroker(profile_home=self.td).list_requests()
            self.assertEqual(len(requests), 1)
            self.assertEqual(requests[0]["request_id"], request["request_id"])
            executed, post = self._execute(request)
            self.assertEqual(executed["status"], "gate_rejected")
            self.assertEqual(executed["error"], "daily_reply_cap")
            post.assert_not_called()
        finally:
            os.environ.pop("XBOT_MAX_DAILY_REPLIES", None)

    def _config(self):
        return (
            xbot_worker.load_config(profile_home=self.td),
            xbot_settings.PluginConfig(profile_home=self.td),
        )

    def test_concurrent_claims_respect_daily_cap(self):
        os.environ["XBOT_MAX_DAILY_REPLIES"] = "1"
        os.environ["XBOT_MAX_REPLIES_PER_USER_DAY"] = "5"
        try:
            cfg, config = self._config()
            barrier = threading.Barrier(2)
            results = []

            def claim(tweet_id):
                barrier.wait()
                results.append(
                    xbot_operator_reply._claim_direct_dispatch(
                        tweet_id,
                        "alice",
                        cfg,
                        config,
                        self.td,
                        f"req-{tweet_id}",
                        now=int(time.time()),
                        author_id="1001",
                    )
                )

            threads = [
                threading.Thread(target=claim, args=(tid,)) for tid in ("100", "200")
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=10)
            self.assertEqual(sorted(results), ["", "daily_reply_cap"])
            store = self._store()
            day = xbot_store.utc_day(store.now())
            self.assertEqual(store.usage_count("reply", "", day), 1)
            self.assertEqual(store.usage_count("reply", "1001", day), 1)
        finally:
            os.environ.pop("XBOT_MAX_DAILY_REPLIES", None)
            os.environ.pop("XBOT_MAX_REPLIES_PER_USER_DAY", None)

    def test_concurrent_claims_respect_cooldown(self):
        os.environ["XBOT_OPERATOR_REPLY_COOLDOWN_SECONDS"] = "3600"
        os.environ["XBOT_MAX_REPLIES_PER_USER_DAY"] = "5"
        try:
            cfg, config = self._config()
            barrier = threading.Barrier(2)
            results = []

            def claim(tweet_id):
                barrier.wait()
                results.append(
                    xbot_operator_reply._claim_direct_dispatch(
                        tweet_id,
                        "alice",
                        cfg,
                        config,
                        self.td,
                        f"req-{tweet_id}",
                        now=int(time.time()),
                        author_id="1001",
                    )
                )

            threads = [
                threading.Thread(target=claim, args=(tid,)) for tid in ("100", "200")
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=10)
            self.assertEqual(sorted(results), ["", "operator_reply_cooldown"])
            store = self._store()
            day = xbot_store.utc_day(store.now())
            self.assertEqual(store.usage_count("reply", "", day), 1)
        finally:
            os.environ.pop("XBOT_OPERATOR_REPLY_COOLDOWN_SECONDS", None)
            os.environ.pop("XBOT_MAX_REPLIES_PER_USER_DAY", None)

    def test_zero_max_images_and_parent_depth_context(self):
        self.tweets["500"] = (
            {
                "id": "500",
                "author_id": "1001",
                "conversation_id": "502",
                "text": "target with media",
                "referenced_tweets": [
                    {"type": "replied_to", "id": "501"},
                    {"type": "quoted", "id": "503"},
                ],
                "attachments": {"media_keys": ["m1"]},
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {
                "m1": {
                    "media_key": "m1",
                    "type": "photo",
                    "url": "https://pbs.twimg.com/media/example.jpg",
                    "alt_text": "alt",
                }
            },
        )
        self.tweets["501"] = (
            {
                "id": "501",
                "author_id": "1001",
                "conversation_id": "502",
                "text": "parent tweet",
                "referenced_tweets": [{"type": "replied_to", "id": "502"}],
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {},
        )
        self.tweets["502"] = (
            {
                "id": "502",
                "author_id": "1001",
                "conversation_id": "502",
                "text": "root tweet",
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {},
        )
        self.tweets["503"] = (
            {
                "id": "503",
                "author_id": "1003",
                "conversation_id": "503",
                "text": "quoted",
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "bob",
            {},
        )
        os.environ["XBOT_MAX_IMAGES"] = "0"
        os.environ["XBOT_PARENT_DEPTH"] = "0"
        fetched = []
        original = self._fetch

        def recording_fetch(tweet_id):
            fetched.append(str(tweet_id))
            return original(tweet_id)

        try:
            with patch("xbot_worker._fetch_tweet", side_effect=recording_fetch):
                result = xbot_operator_reply.handle_tool_request(
                    {"tweet_id": "500"}, profile_home=self.td
                )
        finally:
            os.environ.pop("XBOT_MAX_IMAGES", None)
            os.environ.pop("XBOT_PARENT_DEPTH", None)
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "context_only")
        self.assertEqual(result["target"]["media"], [])
        self.assertEqual(result["quoted"]["media"], [])
        self.assertEqual(result["thread"], [])
        self.assertNotIn("501", fetched)
        self.assertIn("503", fetched)

    def test_malformed_reply_root_fails_closed(self):
        self.tweets["310"] = (
            {
                "id": "310",
                "author_id": "1001",
                "text": "missing conversation id",
                "referenced_tweets": [{"type": "replied_to", "id": "300"}],
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {},
        )
        self.tweets["311"] = (
            {
                "id": "311",
                "author_id": "1001",
                "conversation_id": "311",
                "text": "self conversation id",
                "referenced_tweets": [{"type": "replied_to", "id": "300"}],
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {},
        )
        for tweet_id in ("310", "311"):
            with self.subTest(tweet_id=tweet_id):
                result = self._handle(tweet_id=tweet_id, text="reply")
                self.assertFalse(result["ok"])
                self.assertEqual(result["reason"], "conversation_root_unverified")

    def test_thread_media_url_validated_once(self):
        self.tweets["520"] = (
            {
                "id": "520",
                "author_id": "1001",
                "conversation_id": "521",
                "text": "child",
                "referenced_tweets": [{"type": "replied_to", "id": "521"}],
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {},
        )
        self.tweets["521"] = (
            {
                "id": "521",
                "author_id": "1001",
                "conversation_id": "521",
                "text": "parent with media",
                "attachments": {"media_keys": ["m2"]},
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {
                "m2": {
                    "media_key": "m2",
                    "type": "photo",
                    "url": "https://pbs.twimg.com/media/parent.jpg",
                    "alt_text": "parent alt",
                }
            },
        )
        calls = []
        original = xbot_operator_reply._safe_media_url

        def counting(url):
            calls.append(url)
            return original(url)

        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_operator_reply._safe_media_url", side_effect=counting
        ):
            result = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "520"}, profile_home=self.td
            )
        self.assertTrue(result["ok"], result)
        self.assertEqual(len(result["thread"]), 1)
        self.assertEqual(len(result["thread"][0]["media"]), 1)
        self.assertEqual(
            calls.count("https://pbs.twimg.com/media/parent.jpg"), 1
        )

    def _optout_ledger(self):
        return xbot_optout.OptOutLedger(profile_home=self.td)

    def test_optout_suppressed_target_rejects_context_and_text_without_request(self):
        ledger = self._optout_ledger()
        ledger.record_suppression(
            author_key="alice",
            author_id="1001",
            author_username="alice",
            tweet_id="100",
            conversation_id="100",
            source_keyword="stop",
        )
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet"
        ) as post:
            context = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "100"}, profile_home=self.td
            )
            text = self._handle(tweet_id="100", text="clean reply")
        for result in (context, text):
            self.assertFalse(result["ok"])
            self.assertEqual(result["status"], "gate_rejected")
            self.assertIn("opted out", result["reason"])
        post.assert_not_called()
        self.assertFalse(
            os.path.exists(os.path.join(self.td, "xbot", "approvals.sqlite3"))
        )

        ledger.remove("@alice", kind="author")
        ledger.remove("100", kind="tweet")
        ledger.record_suppression(
            author_key="",
            author_id="",
            author_username="",
            tweet_id="100",
            conversation_id="100",
            source_keyword="stop",
        )
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch):
            by_tweet = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "100"}, profile_home=self.td
            )
        self.assertEqual(by_tweet["status"], "gate_rejected")
        self.assertIn("tweet has opted out", by_tweet["reason"])
        ledger.remove("100", kind="tweet")
        ledger.record_suppression(
            author_key="",
            author_id="",
            author_username="",
            tweet_id="888",
            conversation_id="100",
            source_keyword="stop",
        )
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch):
            by_conv = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "100"}, profile_home=self.td
            )
        self.assertEqual(by_conv["status"], "gate_rejected")
        self.assertIn("conversation has opted out", by_conv["reason"])

    def test_optout_config_error_and_corrupt_ledger_fail_closed(self):
        with patch.dict(os.environ, {"XBOT_OPTOUT_KEYWORDS": "###"}, clear=False):
            with patch(
                "xbot_worker._fetch_tweet", side_effect=AssertionError("no lookup")
            ), patch("xbot_xapi.post_tweet") as post:
                result = xbot_operator_reply.handle_tool_request(
                    {"tweet_id": "100"}, profile_home=self.td
                )
                executed = xbot_operator_reply.execute_approved_reply(
                    {"kind": "reply", "request_id": "x"}, profile_home=self.td
                )
        self.assertEqual(result["status"], "gate_rejected")
        self.assertIn("configuration error", result["reason"])
        self.assertEqual(executed["status"], "gate_rejected")
        self.assertIn("configuration error", executed["error"])
        post.assert_not_called()

        os.makedirs(os.path.join(self.td, "xbot"), exist_ok=True)
        with open(os.path.join(self.td, "xbot", "optout.sqlite3"), "wb") as fh:
            fh.write(b"not a database")
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet"
        ) as post:
            result2 = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "100"}, profile_home=self.td
            )
        self.assertEqual(result2["status"], "gate_rejected")
        self.assertIn("ledger unavailable", result2["reason"])
        post.assert_not_called()

    def test_optout_execute_approved_reply_rejects_after_approval(self):
        created = self._handle(tweet_id="100", text="clean reply")
        self.assertTrue(created["ok"], created)
        approved = self._approve_and_claim(created["request_id"])
        self._optout_ledger().record_suppression(
            author_key="alice",
            author_id="1001",
            author_username="alice",
            tweet_id="100",
            conversation_id="100",
            source_keyword="stop",
        )
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet"
        ) as post:
            executed = xbot_operator_reply.execute_approved_reply(
                approved, profile_home=self.td
            )
        self.assertEqual(executed["status"], "gate_rejected")
        self.assertIn("opted out", executed["error"])
        post.assert_not_called()

        # Recheck right before post after the claim succeeds, using the real
        # ledger: record a tweet-only suppression during claim so only the
        # third (pre-post) check can see it and release the claim.
        ledger = self._optout_ledger()
        ledger.remove("@alice", kind="author")
        ledger.remove("100", kind="tweet")
        created2 = self._handle(tweet_id="200", text="second clean reply")
        self.assertTrue(created2["ok"], created2)
        approved2 = self._approve_and_claim(created2["request_id"], message_id="$evt2")
        real_claim = xbot_operator_reply._claim_direct_dispatch
        claim_calls = []

        def claim_then_suppress(*args, **kwargs):
            result = real_claim(*args, **kwargs)
            claim_calls.append(result)
            if not result:
                self._optout_ledger().record_suppression(
                    author_key="",
                    author_id="",
                    author_username="",
                    tweet_id="200",
                    conversation_id="",
                    source_keyword="stop",
                )
            return result

        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet"
        ) as post, patch.object(
            xbot_operator_reply,
            "_claim_direct_dispatch",
            side_effect=claim_then_suppress,
        ):
            executed2 = xbot_operator_reply.execute_approved_reply(
                approved2, profile_home=self.td
            )
        self.assertEqual(claim_calls, [""])
        self.assertEqual(executed2["status"], "gate_rejected")
        self.assertIn("tweet has opted out", executed2["error"])
        post.assert_not_called()
        self.assertTrue(self._optout_ledger().is_tweet_suppressed("200"))
        store = self._store()
        self.assertEqual(store.usage_count("reply", ""), 0)
        self.assertEqual(store.usage_count("reply", "alice"), 0)
        self.assertEqual(store.get_reply_claim("200")["status"], "failed")

    def test_operator_reply_does_not_keyword_detect_operator_target_text(self):
        self.tweets["600"] = (
            {
                "id": "600",
                "author_id": "1001",
                "conversation_id": "600",
                "text": "please stop mentioning this",
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {},
        )
        with patch.dict(os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop"}, clear=False):
            with patch("xbot_worker._fetch_tweet", side_effect=self._fetch):
                result = xbot_operator_reply.handle_tool_request(
                    {"tweet_id": "600"}, profile_home=self.td
                )
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "context_only")


    def test_context_quoted_404_returns_status_note_no_request_and_redacted(self):
        import xbot_xapi

        self.tweets["600"] = (
            {
                "id": "600",
                "author_id": "1001",
                "conversation_id": "600",
                "text": "quoted missing?",
                "referenced_tweets": [{"type": "quoted", "id": "601"}],
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {},
        )

        calls = []

        def fetch(tweet_id):
            if str(tweet_id) == "601":
                calls.append(str(tweet_id))
                raise xbot_xapi.XApiError(
                    "HTTP 404 on GET: Bearer supersecret123", 404
                )
            return self._fetch(tweet_id)

        with patch("xbot_worker._fetch_tweet", side_effect=fetch), patch(
            "xbot_quoted.time.sleep"
        ) as sleep:
            result = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "600"}, profile_home=self.td
            )
        self.assertEqual(calls, ["601"])
        sleep.assert_not_called()
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "context_only")
        self.assertIsNone(result["quoted"])
        self.assertEqual(result["quoted_id"], "601")
        self.assertEqual(result["quoted_status"], "deleted_or_protected")
        self.assertEqual(result["quoted_reason"], "http_404")
        self.assertIn("could not be resolved", result["quoted_note"])
        self.assertIn("never invent or guess", result["quoted_note"])
        self.assertNotIn("supersecret123", str(result))
        self.assertEqual(
            xbot_approval.ApprovalBroker(profile_home=self.td).list_requests(), []
        )

    def test_context_quoted_503_retries_once_then_succeeds(self):
        import xbot_xapi

        self.tweets["600"] = (
            {
                "id": "600",
                "author_id": "1001",
                "conversation_id": "600",
                "text": "quoted retry?",
                "referenced_tweets": [{"type": "quoted", "id": "601"}],
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {},
        )
        self.tweets["601"] = (
            {"id": "601", "author_id": "1003", "text": "quoted recovered", "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]}},
            "bob",
            {},
        )
        calls = []

        def fetch(tweet_id):
            if str(tweet_id) == "601":
                calls.append(str(tweet_id))
                if len(calls) == 1:
                    raise xbot_xapi.XApiError("HTTP 503 on GET", 503)
            return self._fetch(tweet_id)

        with patch("xbot_worker._fetch_tweet", side_effect=fetch), patch(
            "xbot_quoted.time.sleep"
        ) as sleep:
            result = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "600"}, profile_home=self.td
            )
        self.assertEqual(calls, ["601", "601"])
        sleep.assert_called_once_with(0.5)
        self.assertEqual(result["quoted"]["text"], "quoted recovered")
        self.assertEqual(result["quoted_status"], "ok")
        self.assertEqual(result["quoted_reason"], "")
        self.assertEqual(result["quoted_note"], "")

    def test_context_quoted_uses_nearest_thread_ancestor(self):
        self.tweets["610"] = (
            {
                "id": "610",
                "author_id": "1001",
                "conversation_id": "610",
                "text": "root quotes 612",
                "referenced_tweets": [{"type": "quoted", "id": "612"}],
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {},
        )
        self.tweets["611"] = (
            {
                "id": "611",
                "author_id": "1001",
                "conversation_id": "610",
                "text": "reply with no direct quote",
                "referenced_tweets": [{"type": "replied_to", "id": "610"}],
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {},
        )
        self.tweets["612"] = (
            {"id": "612", "author_id": "1003", "text": "ancestor quoted", "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]}},
            "bob",
            {},
        )
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch):
            result = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "611"}, profile_home=self.td
            )
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["quoted_id"], "612")
        self.assertEqual(result["quoted"]["tweet_id"], "612")
        self.assertEqual(result["quoted"]["text"], "ancestor quoted")
        self.assertEqual(result["quoted_status"], "ok")

    def test_context_quoted_id_payload_is_bounded_and_redacted(self):
        import xbot_quoted
        import xbot_xapi

        malformed_id = "Bearer supersecret123 https://x.example/private?token=abc"
        self.tweets["640"] = (
            {
                "id": "640",
                "author_id": "1001",
                "conversation_id": "640",
                "text": "quoted malformed id?",
                "referenced_tweets": [{"type": "quoted", "id": malformed_id}],
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {},
        )

        def fetch(tweet_id):
            if str(tweet_id) == malformed_id:
                raise xbot_xapi.XApiError("HTTP 404 on GET", 404)
            return self._fetch(tweet_id)

        with patch("xbot_worker._fetch_tweet", side_effect=fetch):
            result = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "640"}, profile_home=self.td
            )
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "context_only")
        self.assertEqual(
            result["quoted_id"], xbot_quoted._bounded_quoted_id(malformed_id)
        )
        self.assertLessEqual(len(result["quoted_id"]), 64)
        for text in (result["quoted_id"], str(result)):
            self.assertNotIn("supersecret123", text)
            self.assertNotIn("https://", text)
            self.assertNotIn("token=abc", text)

    def test_context_malformed_quoted_attachments_is_best_effort(self):
        self.tweets["620"] = (
            {
                "id": "620",
                "author_id": "1001",
                "conversation_id": "620",
                "text": "quoted malformed?",
                "referenced_tweets": [{"type": "quoted", "id": "621"}],
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "alice",
            {},
        )
        self.tweets["621"] = (
            {
                "id": "621",
                "author_id": "1003",
                "text": "quoted with bad attachments",
                "attachments": "not-a-dict",
                "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
            },
            "bob",
            {},
        )
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch):
            result = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "620"}, profile_home=self.td
            )
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "context_only")
        self.assertIsNone(result["quoted"])
        self.assertEqual(result["quoted_id"], "621")
        self.assertEqual(result["quoted_status"], "missing")
        self.assertEqual(result["quoted_reason"], "malformed_payload")
        self.assertIn("could not be resolved", result["quoted_note"])
        self.assertEqual(
            xbot_approval.ApprovalBroker(profile_home=self.td).list_requests(), []
        )


if __name__ == "__main__":
    unittest.main()
