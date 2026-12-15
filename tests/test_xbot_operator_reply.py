"""Tests for the gated xbot_reply operator direct-reply path."""
import os
import sys
import tempfile
import unittest
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_approval  # noqa: E402
import xbot_operator_reply  # noqa: E402
import xbot_state  # noqa: E402


class OperatorReplyTest(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self.env = {
            "HERMES_HOME": self.td,
            "XBOT_ALLOWLIST": "alice",
            "XBOT_DRY_RUN": "0",
            "XBOT_APPROVAL_MODE": "on",
            "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
            "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
            "XBOT_ALLOW_OPERATOR_REPLIES": "1",
            "XBOT_USER_ID": "bot-id",
            "XBOT_BOT_USERNAME": "zero_two_bot",
        }
        self._env = patch.dict(os.environ, self.env, clear=True)
        self._env.start()
        self.tweets: dict[str, tuple[dict, str, dict]] = {
            "100": (
                {
                    "id": "100",
                    "author_id": "alice-id",
                    "conversation_id": "100",
                    "text": "my operator tweet",
                },
                "alice",
                {},
            ),
            "200": (
                {
                    "id": "200",
                    "author_id": "alice-id",
                    "conversation_id": "200",
                    "text": "thread root",
                },
                "alice",
                {},
            ),
            "201": (
                {
                    "id": "201",
                    "author_id": "alice-id",
                    "conversation_id": "200",
                    "text": "operator reply in own thread",
                },
                "alice",
                {},
            ),
            "300": (
                {
                    "id": "300",
                    "author_id": "stranger-id",
                    "conversation_id": "300",
                    "text": "third party tweet",
                },
                "stranger",
                {},
            ),
            "301": (
                {
                    "id": "301",
                    "author_id": "alice-id",
                    "conversation_id": "300",
                    "text": "operator reply in third-party thread",
                },
                "alice",
                {},
            ),
            "400": (
                {
                    "id": "400",
                    "author_id": "bot-id",
                    "conversation_id": "400",
                    "text": "bot tweet",
                },
                "zero_two_bot",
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
        self.assertFalse(os.path.exists(os.path.join(self.td, "xbot", "approvals.sqlite3")))

    def test_context_mode_returns_thread_quoted_and_media_without_request(self):
        self.tweets["500"] = (
            {
                "id": "500",
                "author_id": "alice-id",
                "conversation_id": "502",
                "text": "what do you think of this chain?",
                "referenced_tweets": [
                    {"type": "replied_to", "id": "501"},
                    {"type": "quoted", "id": "503"},
                ],
                "attachments": {"media_keys": ["m1"]},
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
                "author_id": "alice-id",
                "conversation_id": "502",
                "text": "nearest parent",
                "referenced_tweets": [{"type": "replied_to", "id": "502"}],
            },
            "alice",
            {},
        )
        self.tweets["502"] = (
            {
                "id": "502",
                "author_id": "alice-id",
                "conversation_id": "502",
                "text": "thread root",
            },
            "alice",
            {},
        )
        self.tweets["503"] = (
            {
                "id": "503",
                "author_id": "bob-id",
                "conversation_id": "503",
                "text": "quoted post text",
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
        self.assertIn("a clean reply", prompt)
        self.assertIn("UNTRUSTED TWEET CONTENT", prompt)

    def test_accepts_url_target_and_operator_thread_reply(self):
        result = self._handle(
            tweet_id="https://x.com/alice/status/201",
            text="in-thread reply",
        )
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["target_tweet_id"], "201")

    def test_rejects_invalid_target_and_text_cases(self):
        cases = [
            ("300", "hi", "target_author_not_allowlisted"),
            ("301", "hi", "target_conversation_not_operator"),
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
        request = self._request(rid)
        self.assertIsNotNone(request)
        assert request is not None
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
        state = xbot_state.load(profile_home=self.td)
        self.assertEqual(state["direct_replies"]["100"]["reply_id"], "999")
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch(
            "xbot_xapi.post_tweet"
        ) as post2:
            again = xbot_operator_reply.execute_approved_reply(
                request, profile_home=self.td
            )
        self.assertEqual(again["status"], "gate_rejected")
        self.assertIn("already_replied", again["error"])
        post2.assert_not_called()

    def test_execution_rechecks_all_gates(self):
        result = self._handle()
        request = self._request(result["request_id"])
        self.assertIsNotNone(request)
        assert request is not None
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
        request = self._request(result["request_id"])
        self.assertIsNotNone(request)
        assert request is not None
        original = self.tweets["100"]
        self.tweets["100"] = (
            {
                "id": "100",
                "author_id": "stranger-id",
                "conversation_id": "100",
                "text": "changed",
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
        self.assertEqual(executed["status"], "post_failed")
        self.assertNotIn("100", xbot_state.load(profile_home=self.td).get("direct_replies", {}))

    def test_rejected_when_target_already_in_state(self):
        def mark(state):
            state["direct_replies"] = {"100": {"reply_id": "prior", "at": 1}}

        xbot_state.update(mark, profile_home=self.td)
        result = self._handle()
        self.assertFalse(result["ok"])
        self.assertEqual(result["reason"], "already_replied")


if __name__ == "__main__":
    unittest.main()
