"""Tests for xbot_activity: request bodies and fail-closed credential checks."""
import os
import sys
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_activity  # noqa: E402


class BodyTest(unittest.TestCase):
    def test_body_shape(self):
        body = xbot_activity.subscription_body(
            "post.mention.create", "42", tag="xbot", webhook_id="9"
        )
        self.assertEqual(body["event_type"], "post.mention.create")
        self.assertEqual(body["filter"], {"user_id": "42"})
        self.assertEqual(body["tag"], "xbot")
        self.assertEqual(body["webhook_id"], "9")

    def test_body_omits_optional_fields(self):
        body = xbot_activity.subscription_body("post.reply.create", 42)
        self.assertNotIn("tag", body)
        self.assertNotIn("webhook_id", body)
        self.assertEqual(body["filter"], {"user_id": "42"})


class CredentialTest(unittest.TestCase):
    def test_missing_user_token_fails_before_network(self):
        with mock.patch.dict(
            os.environ,
            {
                "XBOT_USER_ACCESS_TOKEN": "",
                "XBOT_TOKEN_FILE": "/nonexistent/xbot-oauth2.json",
            },
        ):
            with self.assertRaises(xbot_activity.ActivityError):
                xbot_activity.create_subscription("post.mention.create", "1")

    def test_webhook_must_be_https(self):
        with self.assertRaises(xbot_activity.ActivityError):
            xbot_activity.register_webhook("http://example.com/hook")


if __name__ == "__main__":
    unittest.main()
