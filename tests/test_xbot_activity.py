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


class WebhookValidationTest(unittest.TestCase):
    def test_webhook_url_rejects_query_fragment_controls_and_oversize(self):
        bad_urls = [
            "https://example.com/webhook?x=1",
            "https://example.com/webhook#frag",
            "https://example.com/web hook",
            "https://example.com/web\thook",
            "https://example.com/web\nhook",
            "https://example.com/web\x00hook",
            "https://example.com/web\x7fhook",
            "https://example.com/web\x80hook",
        ]
        with self.assertRaises(xbot_activity.ActivityError):
            xbot_activity.validate_webhook_url("https://example.com/" + "a" * 2049)
        for url in bad_urls:
            with self.subTest(url=url):
                with self.assertRaises(xbot_activity.ActivityError):
                    xbot_activity.validate_webhook_url(url)
        boundary = "https://example.com/" + "a" * (2048 - len("https://example.com/"))
        self.assertEqual(len(boundary), 2048)
        self.assertEqual(xbot_activity.validate_webhook_url(boundary), boundary)

    def test_webhook_url_requires_public_host(self):
        bad_urls = [
            "https://localhost/webhook",
            "https://localhost./webhook",
            "https://sub.localhost/webhook",
            "https://127.0.0.1/webhook",
            "https://127.1/webhook",
            "https://127.0.1/webhook",
            "https://0x7f.1/webhook",
            "https://0177.0.0.1/webhook",
            "https://2130706433/webhook",
            "https://%31%32%37.0.0.1/webhook",
            "https://999.999.999.999/webhook",
            "https://224.0.0.1/webhook",
            "https://[ff02::1]/webhook",
            "https://example.com../webhook",
            "https://home.arpa/webhook",
            "https://sub.home.arpa/webhook",
            "https://[::1]/webhook",
            "https://10.0.0.1/webhook",
            "https://192.168.1.10/webhook",
            "https://169.254.1.1/webhook",
            "https://0.0.0.0/webhook",
            "https://intranet/webhook",
            "https://box.local/webhook",
            "https://box.internal/webhook",
            "https://bad_host.example/webhook",
        ]
        for url in bad_urls:
            with self.subTest(url=url):
                with self.assertRaises(xbot_activity.ActivityError):
                    xbot_activity.validate_webhook_url(url)
        for url in (
            "https://example.com/webhook",
            "https://example.com./webhook",
            "https://sub.example.com/service/listen",
            "https://api.example.org/webhook",
            "https://93.184.216.34/webhook",
            "https://[2606:4700:4700::1111]/webhook",
        ):
            with self.subTest(url=url):
                self.assertEqual(xbot_activity.validate_webhook_url(url), url)

    def test_webhook_id_is_one_to_nineteen_digits(self):
        self.assertEqual(xbot_activity.validate_webhook_id("1"), "1")
        self.assertEqual(xbot_activity.validate_webhook_id("9" * 19), "9" * 19)
        for bad in ("", "9" * 20, "abc", "123\n", " 123", 123):
            with self.subTest(bad=bad):
                with self.assertRaises(xbot_activity.ActivityError):
                    xbot_activity.validate_webhook_id(bad)


if __name__ == "__main__":
    unittest.main()
