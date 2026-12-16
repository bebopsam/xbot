"""Tests for xbot_activity: request bodies and fail-closed credential checks."""
import os
import sys
import tempfile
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


class EnsureSubscriptionsTest(unittest.TestCase):
    def test_creates_both_exact_subscriptions_after_list(self):
        calls = []

        def fake_list():
            calls.append(("list",))
            return {"data": []}

        def fake_create(event_type, user_id, tag=None, webhook_id=None):
            calls.append(("create", event_type, str(user_id), tag, webhook_id))
            return {"data": {"id": event_type}}

        with mock.patch.object(
            xbot_activity, "list_subscriptions", side_effect=fake_list
        ), mock.patch.object(
            xbot_activity, "create_subscription", side_effect=fake_create
        ), mock.patch.object(
            xbot_activity.xbot_oauth2, "request"
        ) as raw_request, mock.patch.object(
            xbot_activity, "delete_subscription"
        ) as delete:
            result = xbot_activity.ensure_bot_subscriptions("42")

        self.assertEqual(result["existing"], [])
        self.assertEqual(result["created"], list(xbot_activity.EVENT_TYPES))
        self.assertEqual(calls[0], ("list",))
        self.assertEqual(
            [(c[1], c[2], c[3], c[4]) for c in calls[1:]],
            [
                ("post.mention.create", "42", "xbot", None),
                ("post.reply.create", "42", "xbot", None),
            ],
        )
        raw_request.assert_not_called()
        delete.assert_not_called()

    def test_existing_one_event_type_creates_only_missing_exact_subscription(self):
        calls = []

        def fake_list():
            calls.append(("list",))
            return {
                "data": [
                    {
                        "id": "s1",
                        "event_type": "post.mention.create",
                        "filter": {"user_id": "42"},
                    },
                    {
                        "id": "s2",
                        "event_type": "post.like.create",
                        "filter": {"user_id": "42"},
                    },
                    {
                        "id": "s3",
                        "event_type": "post.reply.create",
                        "filter": {"user_id": "999"},
                    },
                ]
            }

        def fake_create(event_type, user_id, tag=None, webhook_id=None):
            calls.append(("create", event_type, str(user_id)))
            return {"data": {"id": "new"}}

        with mock.patch.object(
            xbot_activity, "list_subscriptions", side_effect=fake_list
        ), mock.patch.object(
            xbot_activity, "create_subscription", side_effect=fake_create
        ), mock.patch.object(
            xbot_activity, "delete_subscription"
        ) as delete:
            result = xbot_activity.ensure_bot_subscriptions("42")

        self.assertEqual(result["existing"], ["post.mention.create"])
        self.assertEqual(result["created"], ["post.reply.create"])
        self.assertEqual(calls, [("list",), ("create", "post.reply.create", "42")])
        delete.assert_not_called()

    def test_idempotent_when_both_exact_subscriptions_exist_in_alternate_shape(self):
        payload = [
            {"event_type": "post.mention.create", "filter": {"user_id": "42"}},
            {"event_type": "post.reply.create", "user_id": 42},
        ]
        with mock.patch.object(
            xbot_activity, "list_subscriptions", return_value=payload
        ), mock.patch.object(
            xbot_activity, "create_subscription"
        ) as create, mock.patch.object(
            xbot_activity, "delete_subscription"
        ) as delete:
            result = xbot_activity.ensure_bot_subscriptions(42)
        self.assertEqual(result["existing"], list(xbot_activity.EVENT_TYPES))
        self.assertEqual(result["created"], [])
        create.assert_not_called()
        delete.assert_not_called()

    def test_blank_or_non_numeric_user_id_does_not_touch_network(self):
        for value in ("", None, "  ", "abc", "12x", "-1"):
            with self.subTest(value=value), mock.patch.object(
                xbot_activity, "list_subscriptions"
            ) as list_subs, mock.patch.object(
                xbot_activity, "create_subscription"
            ) as create:
                with self.assertRaises(xbot_activity.ActivityError):
                    xbot_activity.ensure_bot_subscriptions(value)
                list_subs.assert_not_called()
                create.assert_not_called()

    def test_subscription_error_keeps_status_only_and_redacts_body(self):
        from xbot_oauth2 import OAuth2Error

        with mock.patch.object(
            xbot_activity.xbot_oauth2,
            "request",
            side_effect=OAuth2Error(
                "HTTP 403 on GET /activity/subscriptions: "
                "Authorization: Bearer topsecret rawbody"
            ),
        ), mock.patch.object(
            xbot_activity, "create_subscription"
        ) as create:
            with self.assertRaises(xbot_activity.ActivityError) as ctx:
                xbot_activity.ensure_bot_subscriptions("42")
        self.assertEqual(ctx.exception.status, 403)
        self.assertNotIn("topsecret", str(ctx.exception))
        self.assertNotIn("rawbody", str(ctx.exception))
        create.assert_not_called()

    def test_create_error_keeps_status_and_skips_remaining_attempts(self):
        from xbot_oauth2 import OAuth2Error

        def fake_request(method, path, json_body=None):
            if method == "GET":
                return {"data": []}
            raise OAuth2Error(
                "HTTP 429 on POST /activity/subscriptions: bearer topsecret rawbody"
            )

        with mock.patch.object(
            xbot_activity.xbot_oauth2, "request", side_effect=fake_request
        ) as request, mock.patch.object(
            xbot_activity, "delete_subscription"
        ) as delete:
            with self.assertRaises(xbot_activity.ActivityError) as ctx:
                xbot_activity.ensure_bot_subscriptions("42")
        self.assertEqual(ctx.exception.status, 429)
        self.assertEqual(request.call_count, 2)
        self.assertNotIn("topsecret", str(ctx.exception))
        self.assertNotIn("rawbody", str(ctx.exception))
        delete.assert_not_called()

    def test_error_shaped_200_list_response_fails_closed_before_create(self):
        payloads = [
            {"errors": [{"message": "supersecret rawbody"}]},
            {"error": "supersecret rawbody"},
            {"data": {"errors": [{"detail": "supersecret rawbody"}]}},
        ]
        for payload in payloads:
            with self.subTest(payload=payload), mock.patch.object(
                xbot_activity, "list_subscriptions", return_value=payload
            ), mock.patch.object(
                xbot_activity, "create_subscription"
            ) as create, mock.patch.object(
                xbot_activity, "delete_subscription"
            ) as delete:
                with self.assertRaises(xbot_activity.ActivityError) as ctx:
                    xbot_activity.ensure_bot_subscriptions("42")
                self.assertNotIn("supersecret", str(ctx.exception))
                create.assert_not_called()
                delete.assert_not_called()

    def test_missing_data_or_unrecognized_list_shape_fails_closed(self):
        payloads = [
            {},
            {"meta": {"result_count": 0}},
            {"data": None},
            {"data": "not-a-list"},
            {"data": {"unexpected": []}},
            {"subscriptions": {"foo": "bar"}},
            "not-json-object",
            123,
        ]
        for payload in payloads:
            with self.subTest(payload=payload), mock.patch.object(
                xbot_activity, "list_subscriptions", return_value=payload
            ), mock.patch.object(
                xbot_activity, "create_subscription"
            ) as create, mock.patch.object(
                xbot_activity, "delete_subscription"
            ) as delete:
                with self.assertRaises(xbot_activity.ActivityError):
                    xbot_activity.ensure_bot_subscriptions("42")
                create.assert_not_called()
                delete.assert_not_called()

    def test_explicit_empty_list_shapes_are_recognized(self):
        for payload in ([], {"data": []}, {"subscriptions": []}, {"data": {"items": []}}):
            with self.subTest(payload=payload), mock.patch.object(
                xbot_activity, "list_subscriptions", return_value=payload
            ), mock.patch.object(
                xbot_activity, "create_subscription", return_value={"data": {"id": "x"}}
            ) as create:
                result = xbot_activity.ensure_bot_subscriptions("42")
            self.assertEqual(result["created"], list(xbot_activity.EVENT_TYPES))
            self.assertEqual(create.call_count, 2)

    def test_malformed_matching_entries_fail_closed_before_create(self):
        entries = [
            {"event_type": "post.mention.create"},
            {"event_type": "post.mention.create", "filter": {}},
            {"event_type": "post.mention.create", "filter": {"user_id": ""}},
            {"event_type": "post.mention.create", "filter": {"user_id": "abc"}},
            {"event_type": "post.mention.create", "filter": "42"},
            {"event_type": "post.mention.create", "user_id": None},
            {"event_type": "post.mention.create", "user_id": ["42"]},
            {"event_type": "post.mention.create", "filter": {"user_id": True}},
            {"filter": {"user_id": "42"}},
        ]
        for entry in entries:
            with self.subTest(entry=entry), mock.patch.object(
                xbot_activity, "list_subscriptions",
                return_value={"data": [entry]},
            ), mock.patch.object(
                xbot_activity, "create_subscription"
            ) as create, mock.patch.object(
                xbot_activity, "delete_subscription"
            ) as delete:
                with self.assertRaises(xbot_activity.ActivityError):
                    xbot_activity.ensure_bot_subscriptions("42")
                create.assert_not_called()
                delete.assert_not_called()

    def test_non_dict_list_items_fail_closed(self):
        for payload in (["subscription"], {"data": ["subscription"]}):
            with self.subTest(payload=payload), mock.patch.object(
                xbot_activity, "list_subscriptions", return_value=payload
            ), mock.patch.object(
                xbot_activity, "create_subscription"
            ) as create:
                with self.assertRaises(xbot_activity.ActivityError):
                    xbot_activity.ensure_bot_subscriptions("42")
                create.assert_not_called()

    def test_initial_401_status_survives_oauth2_refresh_failure(self):
        oauth2 = xbot_activity.xbot_oauth2
        with tempfile.TemporaryDirectory() as td, mock.patch.dict(
            os.environ,
            {
                "HERMES_HOME": td,
                "XBOT_STATE_DIR": os.path.join(td, "state"),
                "XBOT_USER_ACCESS_TOKEN": "",
            },
            clear=False,
        ), mock.patch.object(
            oauth2, "get_access_token", return_value="user-token"
        ), mock.patch.object(
            oauth2,
            "send_api",
            return_value=oauth2.RawResponse(
                401,
                {},
                "HTTP 401 on GET /activity/subscriptions: bearer topsecret rawbody",
            ),
        ) as send, mock.patch.object(
            oauth2,
            "refresh",
            side_effect=oauth2.OAuth2Error(
                "cannot refresh: need XBOT_CLIENT_ID and a refresh_token"
            ),
        ) as refresh, mock.patch.object(
            xbot_activity, "create_subscription"
        ) as create, mock.patch.object(
            xbot_activity, "delete_subscription"
        ) as delete:
            with self.assertRaises(xbot_activity.ActivityError) as ctx:
                xbot_activity.ensure_bot_subscriptions("42")
        self.assertEqual(ctx.exception.status, 401)
        self.assertIn("HTTP 401", str(ctx.exception))
        self.assertNotIn("topsecret", str(ctx.exception))
        self.assertNotIn("rawbody", str(ctx.exception))
        self.assertNotIn("cannot refresh", str(ctx.exception))
        self.assertEqual(send.call_count, 1)
        refresh.assert_called_once()
        create.assert_not_called()
        delete.assert_not_called()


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
