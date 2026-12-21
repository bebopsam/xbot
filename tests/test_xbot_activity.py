"""Tests for xbot_activity: request bodies and fail-closed credential checks."""
import contextlib
import io
import os
import sys
import tempfile
import time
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

        def fake_request(method, path, query=None, json_body=None):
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


class SubscriptionPaginationQueryTest(unittest.TestCase):
    def test_list_subscriptions_sends_bounded_pagination_query(self):
        from urllib.parse import parse_qs, urlsplit

        calls = []

        def fake_request(method, path, json_body=None):
            calls.append((method, path))
            return {"data": [], "meta": {"total_subscriptions": 0}}

        with mock.patch.object(
            xbot_activity, "_user_request", side_effect=fake_request
        ):
            xbot_activity.list_subscriptions()
            xbot_activity.list_subscriptions(
                pagination_token="next-token", max_results=25
            )
        self.assertEqual(calls[0][0], "GET")
        first = urlsplit(calls[0][1])
        self.assertEqual(first.path, "/activity/subscriptions")
        self.assertEqual(parse_qs(first.query), {"max_results": ["1000"]})
        second = urlsplit(calls[1][1])
        self.assertEqual(
            parse_qs(second.query),
            {"max_results": ["25"], "pagination_token": ["next-token"]},
        )

    def test_list_subscription_error_redacts_pagination_query(self):
        from xbot_oauth2 import OAuth2Error

        with mock.patch.object(
            xbot_activity.xbot_oauth2,
            "request",
            side_effect=OAuth2Error(
                "HTTP 429 on GET /activity/subscriptions: bearer rawbody",
                status=429,
            ),
        ):
            with self.assertRaises(xbot_activity.ActivityError) as ctx:
                xbot_activity.list_subscriptions(pagination_token="secret-token")
        self.assertEqual(ctx.exception.status, 429)
        self.assertIn("GET /activity/subscriptions", str(ctx.exception))
        self.assertNotIn("secret-token", str(ctx.exception))
        self.assertNotIn("rawbody", str(ctx.exception))

    def test_list_subscriptions_rejects_bad_pagination_inputs_locally(self):
        with mock.patch.object(xbot_activity, "_user_request") as request:
            for kwargs in (
                {"max_results": 0},
                {"max_results": 1001},
                {"max_results": True},
                {"pagination_token": ""},
                {"pagination_token": "  "},
                {"pagination_token": 7},
            ):
                with self.subTest(kwargs=kwargs):
                    with self.assertRaises(xbot_activity.ActivityError):
                        xbot_activity.list_subscriptions(**kwargs)
        request.assert_not_called()


class EnsureSubscriptionsPaginationTest(unittest.TestCase):
    def _mention(self, user_id="42"):
        return {
            "id": "s1",
            "event_type": "post.mention.create",
            "filter": {"user_id": str(user_id)},
        }

    def _reply(self, user_id="42"):
        return {
            "id": "s2",
            "event_type": "post.reply.create",
            "filter": {"user_id": str(user_id)},
        }

    def test_paginates_and_finds_existing_on_later_page_without_duplicates(self):
        pages = {
            None: {
                "data": [self._mention(), {"event_type": "post.like.create", "filter": {"user_id": "9"}}],
                "meta": {"total_subscriptions": 4, "next_token": "p1"},
            },
            "p1": {
                "data": [self._reply(), {"event_type": "post.mention.create", "filter": {"user_id": "999"}}],
                "meta": {"total_subscriptions": 4},
            },
        }
        calls = []

        def fake_list(pagination_token=None, max_results=None):
            calls.append(pagination_token)
            return pages[pagination_token]

        with mock.patch.object(
            xbot_activity, "list_subscriptions", side_effect=fake_list
        ), mock.patch.object(
            xbot_activity, "create_subscription"
        ) as create, mock.patch.object(
            xbot_activity, "delete_subscription"
        ) as delete:
            result = xbot_activity.ensure_bot_subscriptions("42")
        self.assertEqual(calls, [None, "p1"])
        self.assertEqual(result["existing"], list(xbot_activity.EVENT_TYPES))
        self.assertEqual(result["created"], [])
        create.assert_not_called()
        delete.assert_not_called()

    def test_creates_only_missing_after_paginating_all_pages(self):
        pages = [
            {"data": [self._mention()], "meta": {"total_subscriptions": 2, "next_token": "t1"}},
            {"data": [{"event_type": "post.like.create", "user_id": 42}], "meta": {"total_subscriptions": 2}},
        ]
        with mock.patch.object(
            xbot_activity, "list_subscriptions", side_effect=pages
        ) as list_subs, mock.patch.object(
            xbot_activity, "create_subscription", return_value={"data": {"id": "new"}}
        ) as create:
            result = xbot_activity.ensure_bot_subscriptions("42")
        self.assertEqual(result["existing"], ["post.mention.create"])
        self.assertEqual(result["created"], ["post.reply.create"])
        self.assertEqual(list_subs.call_count, 2)
        create.assert_called_once_with("post.reply.create", "42", tag="xbot", webhook_id=None)

    def test_paginated_empty_shape_is_recognized(self):
        with mock.patch.object(
            xbot_activity,
            "list_subscriptions",
            return_value={"data": [], "meta": {"total_subscriptions": 0}},
        ), mock.patch.object(
            xbot_activity, "create_subscription", return_value={"data": {"id": "x"}}
        ) as create:
            result = xbot_activity.ensure_bot_subscriptions("42")
        self.assertEqual(result["created"], list(xbot_activity.EVENT_TYPES))
        self.assertEqual(create.call_count, 2)

    def test_single_page_without_meta_remains_recognized(self):
        with mock.patch.object(
            xbot_activity,
            "list_subscriptions",
            return_value={"data": [self._mention(), self._reply()]},
        ), mock.patch.object(
            xbot_activity, "create_subscription"
        ) as create:
            result = xbot_activity.ensure_bot_subscriptions("42")
        self.assertEqual(result["existing"], list(xbot_activity.EVENT_TYPES))
        self.assertEqual(result["created"], [])
        create.assert_not_called()

    def test_truncated_mismatched_repeated_or_malformed_meta_fails_closed(self):
        mention = self._mention()
        cases = [
            ("truncated same page repeated token", [{"data": [mention], "meta": {"total_subscriptions": 2, "next_token": "same"}}] * 2),
            (
                "incomplete final total",
                [
                    {"data": [mention], "meta": {"total_subscriptions": 2, "next_token": "t1"}},
                    {"data": [], "meta": {"total_subscriptions": 2}},
                ],
            ),
            (
                "next_token while total already reached",
                [{"data": [mention], "meta": {"total_subscriptions": 1, "next_token": "t1"}}],
            ),
            (
                "inconsistent total across pages",
                [
                    {"data": [mention], "meta": {"total_subscriptions": 2, "next_token": "t1"}},
                    {"data": [self._reply()], "meta": {"total_subscriptions": 3}},
                ],
            ),
            (
                "later page missing meta",
                [
                    {"data": [mention], "meta": {"total_subscriptions": 2, "next_token": "t1"}},
                    {"data": [self._reply()]},
                ],
            ),
            ("meta missing total_subscriptions", [{"data": [], "meta": {}}]),
            ("meta not dict", [{"data": [], "meta": []}]),
            ("total_subscriptions malformed", [{"data": [], "meta": {"total_subscriptions": "0"}}]),
            ("total_subscriptions negative", [{"data": [], "meta": {"total_subscriptions": -1}}]),
            ("total_subscriptions bool", [{"data": [], "meta": {"total_subscriptions": False}}]),
            ("next_token empty", [{"data": [mention], "meta": {"total_subscriptions": 2, "next_token": ""}}]),
            ("next_token non-string", [{"data": [mention], "meta": {"total_subscriptions": 2, "next_token": 5}}]),
            (
                "malformed next page",
                [
                    {"data": [mention], "meta": {"total_subscriptions": 2, "next_token": "t1"}},
                    {"data": [{"filter": {"user_id": "42"}}], "meta": {"total_subscriptions": 2}},
                ],
            ),
            (
                "exceeds total_subscriptions",
                [{"data": [mention, self._reply()], "meta": {"total_subscriptions": 1}}],
            ),
        ]
        for label, responses in cases:
            with self.subTest(label=label), mock.patch.object(
                xbot_activity, "list_subscriptions", side_effect=responses
            ), mock.patch.object(
                xbot_activity, "create_subscription"
            ) as create, mock.patch.object(
                xbot_activity, "delete_subscription"
            ) as delete:
                with self.assertRaises(xbot_activity.ActivityError):
                    xbot_activity.ensure_bot_subscriptions("42")
                create.assert_not_called()
                delete.assert_not_called()

    def test_lease_guard_invoked_before_each_page_and_create(self):
        events = []
        pages = [
            {
                "data": [
                    {
                        "event_type": "post.like.create",
                        "filter": {"user_id": "9"},
                    }
                ],
                "meta": {"total_subscriptions": 2, "next_token": "p1"},
            },
            {
                "data": [self._mention()],
                "meta": {"total_subscriptions": 2},
            },
        ]

        def fake_list(pagination_token=None, max_results=None):
            events.append(("list", pagination_token))
            return pages[0] if pagination_token is None else pages[1]

        def fake_create(event_type, user_id, tag=None, webhook_id=None):
            events.append(("create", event_type))
            return {"data": {"id": "new"}}

        def guard():
            events.append(("guard", None))

        with mock.patch.object(
            xbot_activity, "list_subscriptions", side_effect=fake_list
        ), mock.patch.object(
            xbot_activity, "create_subscription", side_effect=fake_create
        ):
            result = xbot_activity.ensure_bot_subscriptions(
                "42", lease_guard=guard
            )
        self.assertEqual(result["created"], ["post.reply.create"])
        self.assertEqual(
            events,
            [
                ("guard", None),
                ("list", None),
                ("guard", None),
                ("list", "p1"),
                ("guard", None),
                ("create", "post.reply.create"),
            ],
        )

    def test_pagination_loop_is_bounded(self):
        calls = {"n": 0}

        def fake_list(pagination_token=None, **kwargs):
            calls["n"] += 1
            return {
                "data": [],
                "meta": {
                    "total_subscriptions": 1000,
                    "next_token": f"token-{calls['n']}",
                },
            }

        with mock.patch.object(
            xbot_activity, "SUBSCRIPTIONS_MAX_PAGES", 2
        ), mock.patch.object(
            xbot_activity, "list_subscriptions", side_effect=fake_list
        ), mock.patch.object(
            xbot_activity, "create_subscription"
        ) as create:
            with self.assertRaises(xbot_activity.ActivityError):
                xbot_activity.ensure_bot_subscriptions("42")
        self.assertEqual(calls["n"], 2)
        create.assert_not_called()


class OAuth2RefreshErrorTest(unittest.TestCase):
    class _Resp:
        def __init__(self, body):
            self.body = body

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return self.body

    def _refresh_env(self, **env):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        values = {
            "XBOT_CLIENT_ID": "client-id",
            "XBOT_CLIENT_SECRET": "client-secret",
            "XBOT_USER_REFRESH_TOKEN": "",
            "XBOT_USER_ACCESS_TOKEN": "",
            "HERMES_HOME": td.name,
            "XBOT_STATE_DIR": os.path.join(td.name, "state"),
            "XBOT_TOKEN_FILE": os.path.join(td.name, "oauth2.json"),
        }
        values.update(env)
        return mock.patch.dict(os.environ, values), mock.patch.object(
            xbot_activity.xbot_oauth2,
            "load_tokens",
            return_value={"refresh_token": "refresh-token", "access_token": "old"},
        )

    def _run_refresh_case(self, label, response, store_error=None):
        oauth2 = xbot_activity.xbot_oauth2
        env_patch, load_patch = self._refresh_env()
        with env_patch, load_patch, mock.patch.object(
            oauth2,
            "urlopen",
            return_value=self._Resp(response),
        ), mock.patch.object(
            oauth2, "save_tokens", side_effect=store_error
        ) as save:
            with self.assertRaises(oauth2.OAuth2Error) as ctx:
                oauth2.refresh()
        self.assertFalse(isinstance(ctx.exception, OSError))
        self.assertNotIn("disk full", str(ctx.exception))
        self.assertNotIn("supersecret", str(ctx.exception))
        if store_error is None:
            save.assert_not_called()
        return ctx.exception

    def test_refresh_wraps_malformed_json_unicode_non_object_missing_token_and_store(self):
        oauth2 = xbot_activity.xbot_oauth2
        cases = [
            ("malformed json", b"{not-json", None),
            ("invalid utf8", b"\xff\xfe", None),
            ("non-object json", b"[]", None),
            ("missing access token", b'{"refresh_token":"r2"}', None),
            (
                "store os error",
                b'{"access_token":"new","refresh_token":"r2","expires_in":3600}',
                OSError("disk full"),
            ),
        ]
        for label, body, store_error in cases:
            with self.subTest(label=label):
                exc = self._run_refresh_case(label, body, store_error)
                if store_error is not None:
                    self.assertIn("unable to store", str(exc))

    def test_refresh_wraps_http_and_transport_errors_without_raw_body_leak(self):
        from urllib.error import HTTPError, URLError

        oauth2 = xbot_activity.xbot_oauth2
        env_patch, load_patch = self._refresh_env()
        http_error = HTTPError(
            "https://api.x.com/2/oauth2/token",
            400,
            "Bad Request",
            {},
            mock.Mock(read=lambda: b'{"error":"raw secret supersecret"}'),
        )
        with env_patch, load_patch, mock.patch.object(
            oauth2, "urlopen", side_effect=http_error
        ):
            with self.assertRaises(oauth2.OAuth2Error) as ctx:
                oauth2.refresh()
        self.assertEqual(ctx.exception.status, 400)
        self.assertNotIn("supersecret", str(ctx.exception))

        with env_patch, load_patch, mock.patch.object(
            oauth2, "urlopen", side_effect=OSError("transport boom")
        ):
            with self.assertRaises(oauth2.OAuth2Error) as ctx:
                oauth2.refresh()
        self.assertFalse(isinstance(ctx.exception, OSError))
        self.assertIsNone(ctx.exception.status)

        with env_patch, load_patch, mock.patch.object(
            oauth2, "urlopen", side_effect=URLError(TimeoutError("timed out"))
        ):
            with self.assertRaises(oauth2.OAuth2Error) as ctx:
                oauth2.refresh()
        self.assertIsNone(ctx.exception.status)

    def test_activity_maps_malformed_refresh_to_canonical_401_before_create(self):
        oauth2 = xbot_activity.xbot_oauth2
        env_patch, load_patch = self._refresh_env()
        with env_patch, load_patch, mock.patch.object(
            oauth2, "get_access_token", return_value="old-token"
        ), mock.patch.object(
            oauth2,
            "send_api",
            return_value=oauth2.RawResponse(
                401,
                {},
                "HTTP 401 on GET /activity/subscriptions: bearer supersecret",
            ),
        ), mock.patch.object(
            oauth2, "urlopen", return_value=self._Resp(b"{not-json")
        ), mock.patch.object(
            xbot_activity, "create_subscription"
        ) as create:
            with self.assertRaises(xbot_activity.ActivityError) as ctx:
                xbot_activity.ensure_bot_subscriptions("42")
        self.assertEqual(ctx.exception.status, 401)
        self.assertIn("HTTP 401", str(ctx.exception))
        self.assertNotIn("supersecret", str(ctx.exception))
        self.assertNotIn("{not-json", str(ctx.exception))
        create.assert_not_called()

    def test_activity_maps_store_oserror_refresh_failure_to_canonical_401(self):
        oauth2 = xbot_activity.xbot_oauth2
        env_patch, load_patch = self._refresh_env()
        with env_patch, load_patch, mock.patch.object(
            oauth2, "get_access_token", return_value="old-token"
        ), mock.patch.object(
            oauth2,
            "send_api",
            return_value=oauth2.RawResponse(
                401,
                {},
                "HTTP 401 on GET /activity/subscriptions: rawbody",
            ),
        ), mock.patch.object(
            oauth2,
            "urlopen",
            return_value=self._Resp(
                b'{"access_token":"new","refresh_token":"r2","expires_in":3600}'
            ),
        ), mock.patch.object(
            oauth2, "save_tokens", side_effect=OSError("disk full")
        ), mock.patch.object(
            xbot_activity, "create_subscription"
        ) as create:
            with self.assertRaises(xbot_activity.ActivityError) as ctx:
                xbot_activity.ensure_bot_subscriptions("42")
        self.assertEqual(ctx.exception.status, 401)
        self.assertNotIn("disk full", str(ctx.exception))
        create.assert_not_called()


class OAuth2RefreshValidationTest(unittest.TestCase):
    class _Resp:
        def __init__(self, body):
            self.body = body

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return self.body

    def _env(self):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        values = {
            "XBOT_CLIENT_ID": "client-id",
            "XBOT_CLIENT_SECRET": "client-secret",
            "XBOT_USER_REFRESH_TOKEN": "",
            "XBOT_USER_ACCESS_TOKEN": "",
            "HERMES_HOME": td.name,
            "XBOT_STATE_DIR": os.path.join(td.name, "state"),
            "XBOT_TOKEN_FILE": os.path.join(td.name, "oauth2.json"),
        }
        return mock.patch.dict(os.environ, values), td

    def test_invalid_utf8_inside_valid_json_token_is_rejected(self):
        oauth2 = xbot_activity.xbot_oauth2
        env_patch, _td = self._env()
        with env_patch, mock.patch.object(
            oauth2,
            "load_tokens",
            return_value={"refresh_token": "refresh-token", "access_token": "old"},
        ), mock.patch.object(
            oauth2,
            "urlopen",
            return_value=self._Resp(b'{"access_token":"\xff"}'),
        ), mock.patch.object(oauth2, "save_tokens") as save:
            with self.assertRaises(oauth2.OAuth2Error):
                oauth2.refresh()
        save.assert_not_called()

    def test_malformed_expires_in_and_token_field_types_raise_oauth2error(self):
        oauth2 = xbot_activity.xbot_oauth2
        bodies = [
            b'{"access_token":"new","refresh_token":"r2","expires_in":"not-an-int"}',
            b'{"access_token":"new","refresh_token":"r2","expires_in":[]}',
            b'{"access_token":"new","refresh_token":"r2","expires_in":true}',
            b'{"access_token":"new","refresh_token":"r2","expires_in":-1}',
            b'{"access_token":"new","refresh_token":"r2","expires_in":1e999}',
            b'{"access_token":"new","refresh_token":"r2","expires_in":' + b"1" + b"0" * 400 + b"}",
            b'{"access_token":123,"refresh_token":"r2"}',
            b'{"access_token":"new","refresh_token":123}',
            b'{"access_token":"new","refresh_token":"r2","scope":["tweet.read"]}',
        ]
        for body in bodies:
            with self.subTest(body=body):
                env_patch, _td = self._env()
                with env_patch, mock.patch.object(
                    oauth2,
                    "load_tokens",
                    return_value={
                        "refresh_token": "refresh-token",
                        "access_token": "old",
                    },
                ), mock.patch.object(
                    oauth2,
                    "urlopen",
                    return_value=self._Resp(body),
                ), mock.patch.object(oauth2, "save_tokens") as save:
                    with self.assertRaises(oauth2.OAuth2Error) as ctx:
                        oauth2.refresh()
                self.assertFalse(isinstance(ctx.exception, (OSError, ValueError, TypeError)))
                save.assert_not_called()

    def test_refresh_wraps_save_tokens_oserror_explicitly(self):
        oauth2 = xbot_activity.xbot_oauth2
        env_patch, _td = self._env()
        with env_patch, mock.patch.object(
            oauth2,
            "load_tokens",
            return_value={"refresh_token": "refresh-token", "access_token": "old"},
        ), mock.patch.object(
            oauth2,
            "urlopen",
            return_value=self._Resp(
                b'{"access_token":"new","refresh_token":"r2","expires_in":3600}'
            ),
        ), mock.patch.object(
            oauth2, "save_tokens", side_effect=OSError("disk full")
        ):
            with self.assertRaises(oauth2.OAuth2Error) as ctx:
                oauth2.refresh()
        self.assertFalse(isinstance(ctx.exception, OSError))
        self.assertNotIn("disk full", str(ctx.exception))

    def test_refresh_wraps_load_errors_and_rejects_non_object_token_store(self):
        oauth2 = xbot_activity.xbot_oauth2
        env_patch, _td = self._env()
        with env_patch, mock.patch.dict(
            os.environ, {"XBOT_USER_REFRESH_TOKEN": "refresh-token"}, clear=False
        ), mock.patch.object(
            oauth2, "load_tokens", side_effect=ValueError("bad token json")
        ), mock.patch.object(oauth2, "urlopen") as urlopen:
            with self.assertRaises(oauth2.OAuth2Error) as ctx:
                oauth2.refresh()
        self.assertFalse(isinstance(ctx.exception, ValueError))
        urlopen.assert_not_called()

        env_patch2, _td2 = self._env()
        with env_patch2, mock.patch.dict(
            os.environ, {"XBOT_USER_REFRESH_TOKEN": "refresh-token"}, clear=False
        ), mock.patch.object(
            oauth2, "load_tokens", return_value=["not", "a", "dict"]
        ), mock.patch.object(oauth2, "urlopen") as urlopen2:
            with self.assertRaises(oauth2.OAuth2Error):
                oauth2.refresh()
        urlopen2.assert_not_called()

    def test_store_response_rejects_malformed_payload_and_expires_in(self):
        oauth2 = xbot_activity.xbot_oauth2
        env_patch, _td = self._env()
        with env_patch, mock.patch.object(
            oauth2,
            "load_tokens",
            return_value={"refresh_token": "refresh-token"},
        ), mock.patch.object(oauth2, "save_tokens") as save:
            for payload in (
                [],
                {"access_token": 123},
                {"access_token": "new", "refresh_token": 123},
                {"access_token": "new", "expires_in": "bad"},
                {"access_token": "new", "expires_in": []},
                {"access_token": "new", "expires_in": True},
                {"access_token": "new", "expires_in": float("inf")},
                {"access_token": "new", "expires_in": 10**400},
                {"access_token": "new", "expires_in": 366 * 24 * 3600 + 1},
            ):
                with self.subTest(payload=payload):
                    with self.assertRaises(oauth2.OAuth2Error):
                        oauth2.store_response(payload, "cid")
        save.assert_not_called()
        with env_patch, mock.patch.object(
            oauth2,
            "load_tokens",
            return_value={"refresh_token": "refresh-token"},
        ), mock.patch.object(
            oauth2, "save_tokens", side_effect=OSError("disk full")
        ):
            with self.assertRaises(oauth2.OAuth2Error) as ctx:
                oauth2.store_response({"access_token": "new"}, "cid")
        self.assertFalse(isinstance(ctx.exception, OSError))
        self.assertNotIn("disk full", str(ctx.exception))

    def test_get_access_token_rejects_overflowing_and_out_of_range_expires_at(self):
        oauth2 = xbot_activity.xbot_oauth2
        for value in (10**400, float("inf"), "1e400", 4102444801):
            with self.subTest(value=type(value).__name__ if value in (float("inf"),) else str(value)[:20]):
                env_patch, _td = self._env()
                with env_patch, mock.patch.object(
                    oauth2,
                    "load_tokens",
                    return_value={
                        "access_token": "stored-token",
                        "expires_at": value,
                    },
                ), mock.patch.object(oauth2, "refresh") as refresh:
                    with self.assertRaises(oauth2.OAuth2Error) as ctx:
                        oauth2.get_access_token()
                    self.assertFalse(isinstance(ctx.exception, OverflowError))
                refresh.assert_not_called()
        with self.subTest("reusable helper"):
            with self.assertRaises(oauth2.OAuth2Error):
                oauth2._reusable_refreshed_token(
                    {"access_token": "new", "expires_at": 10**400},
                    "old",
                )

    def test_store_response_rejects_bad_stored_expires_at(self):
        oauth2 = xbot_activity.xbot_oauth2
        env_patch, _td = self._env()
        with env_patch, mock.patch.object(
            oauth2,
            "load_tokens",
            return_value={"expires_at": 10**400, "refresh_token": "r"},
        ), mock.patch.object(oauth2, "save_tokens") as save:
            with self.assertRaises(oauth2.OAuth2Error):
                oauth2.store_response({"access_token": "new"}, "cid")
        save.assert_not_called()

    def test_refresh_rejects_non_string_loaded_refresh_token(self):
        oauth2 = xbot_activity.xbot_oauth2
        env_patch, _td = self._env()
        with env_patch, mock.patch.object(
            oauth2,
            "load_tokens",
            return_value={"refresh_token": 123, "access_token": "old"},
        ), mock.patch.object(oauth2, "urlopen") as urlopen:
            with self.assertRaises(oauth2.OAuth2Error):
                oauth2.refresh()
        urlopen.assert_not_called()

    def test_get_access_token_propagates_refresh_failure_not_expired_token(self):
        oauth2 = xbot_activity.xbot_oauth2
        env_patch, _td = self._env()
        with env_patch, mock.patch.object(
            oauth2,
            "load_tokens",
            return_value={
                "access_token": "expired-token",
                "expires_at": time.time() - 3600,
            },
        ), mock.patch.object(
            oauth2,
            "refresh",
            side_effect=oauth2.OAuth2Error("malformed OAuth 2.0 token refresh response"),
        ) as refresh:
            with self.assertRaises(oauth2.OAuth2Error):
                oauth2.get_access_token()
        refresh.assert_called_once()


class OAuth2RefreshConcurrencyTest(unittest.TestCase):
    class _Resp:
        def __init__(self, body):
            self.body = body

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return self.body

    def test_concurrent_refresh_serializes_and_reuses_rotated_token(self):
        import json
        import threading

        oauth2 = xbot_activity.xbot_oauth2
        with tempfile.TemporaryDirectory() as td:
            token_file = os.path.join(td, "oauth2.json")
            env = {
                "XBOT_TOKEN_FILE": token_file,
                "XBOT_CLIENT_ID": "cid",
                "XBOT_CLIENT_SECRET": "secret",
                "XBOT_USER_REFRESH_TOKEN": "old-refresh",
            }
            with mock.patch.dict(os.environ, env, clear=False):
                oauth2.save_tokens(
                    {
                        "access_token": "old-access",
                        "refresh_token": "old-refresh",
                        "expires_at": 0,
                    }
                )
                started = threading.Event()
                release = threading.Event()
                t2_loaded = threading.Event()
                calls = []
                results = []
                errors = []
                real_load = oauth2.load_tokens
                t1_ident = {"ident": None}

                def counting_load():
                    tokens = real_load()
                    ident = threading.get_ident()
                    if (
                        t1_ident["ident"] is not None
                        and ident != t1_ident["ident"]
                    ):
                        t2_loaded.set()
                    return tokens

                def fake_urlopen(req, timeout=None):
                    calls.append(req.data)
                    started.set()
                    release.wait(5.0)
                    return self._Resp(
                        json.dumps(
                            {
                                "access_token": "new-access",
                                "refresh_token": "new-refresh",
                                "expires_in": 3600,
                            }
                        ).encode("utf-8")
                    )

                def worker():
                    try:
                        results.append(oauth2.refresh())
                    except BaseException as exc:  # noqa: BLE001
                        errors.append(exc)

                with mock.patch.object(
                    oauth2, "load_tokens", side_effect=counting_load
                ), mock.patch.object(
                    oauth2, "urlopen", side_effect=fake_urlopen
                ):
                    t1 = threading.Thread(target=worker)
                    t1.start()
                    t1_ident["ident"] = t1.ident
                    self.assertTrue(started.wait(3.0))
                    t2 = threading.Thread(target=worker)
                    t2.start()
                    self.assertTrue(t2_loaded.wait(3.0))
                    self.assertEqual(len(calls), 1)
                    self.assertTrue(t2.is_alive())
                    release.set()
                    t1.join(3.0)
                    t2.join(3.0)
                self.assertFalse(t1.is_alive())
                self.assertFalse(t2.is_alive())
                self.assertEqual(errors, [])
                self.assertEqual(len(calls), 1)
                self.assertIn(b"refresh_token=old-refresh", calls[0])
                self.assertEqual(results, ["new-access", "new-access"])
                stored = oauth2.load_tokens()
                self.assertEqual(stored["access_token"], "new-access")
                self.assertEqual(stored["refresh_token"], "new-refresh")
                self.assertGreater(stored["expires_at"], 0)


class VersionFlagTest(unittest.TestCase):
    def _manifest_version(self):
        with open(os.path.join(HERE, "plugin.yaml"), encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("version:"):
                    return line.split(":", 1)[1].strip().strip('"').strip("'")
        return None

    def test_version_matches_plugin_yaml(self):
        manifest_version = self._manifest_version()
        self.assertTrue(manifest_version, "plugin.yaml must declare a top-level version")
        out = io.StringIO()
        err = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = xbot_activity.main(["--version"])
        self.assertEqual(code, 0)
        self.assertEqual(out.getvalue(), f"xbot {manifest_version}\n")
        self.assertEqual(err.getvalue(), "")

    def test_version_with_empty_environment_and_no_token_or_network(self):
        out = io.StringIO()
        with mock.patch.dict(os.environ, {}, clear=True), mock.patch.object(
            xbot_activity.xbot_oauth2, "request", side_effect=AssertionError("network")
        ), mock.patch.object(
            xbot_activity.xbot_xapi, "request", side_effect=AssertionError("network")
        ), mock.patch.object(
            xbot_activity.xbot_oauth2,
            "load_tokens",
            side_effect=AssertionError("token read"),
        ), mock.patch.object(
            xbot_activity.xbot_oauth2,
            "get_access_token",
            side_effect=AssertionError("token read"),
        ), mock.patch.object(
            xbot_activity.socket, "socket", side_effect=AssertionError("socket")
        ):
            with contextlib.redirect_stdout(out):
                code = xbot_activity.main(["--version"])
        self.assertEqual(code, 0)
        self.assertEqual(out.getvalue(), f"xbot {self._manifest_version()}\n")

    def test_version_reads_manifest_at_call_time(self):
        tmp = tempfile.mkdtemp()
        manifest = os.path.join(tmp, "plugin.yaml")
        with open(manifest, "w", encoding="utf-8") as fh:
            fh.write('name: xbot\nversion: "9.8.7"\nnested:\n  version: "0.0.1"\n')
        out = io.StringIO()
        with mock.patch.object(xbot_activity, "__file__", os.path.join(tmp, "xbot_activity.py")):
            with contextlib.redirect_stdout(out):
                code = xbot_activity.main(["--version"])
        self.assertEqual(code, 0)
        self.assertEqual(out.getvalue(), "xbot 9.8.7\n")

    def test_missing_or_empty_manifest_fails_closed(self):
        tmp = tempfile.mkdtemp()
        for content in (None, 'name: xbot\nversion: ""\n', 'name: xbot\n  version: "1.0.0"\n'):
            manifest = os.path.join(tmp, "plugin.yaml")
            if content is None:
                if os.path.exists(manifest):
                    os.unlink(manifest)
            else:
                with open(manifest, "w", encoding="utf-8") as fh:
                    fh.write(content)
            out = io.StringIO()
            err = io.StringIO()
            with mock.patch.object(
                xbot_activity, "__file__", os.path.join(tmp, "xbot_activity.py")
            ):
                with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                    code = xbot_activity.main(["--version"])
            self.assertEqual(code, 1)
            self.assertEqual(out.getvalue(), "")
            self.assertIn("cannot determine version", err.getvalue())


    def test_version_short_circuits_with_subcommand(self):
        out = io.StringIO()
        with mock.patch.object(
            xbot_activity, "list_subscriptions", side_effect=AssertionError("called")
        ):
            with contextlib.redirect_stdout(out):
                code = xbot_activity.main(["list", "--version"])
        self.assertEqual(code, 0)
        self.assertEqual(out.getvalue(), f"xbot {self._manifest_version()}\n")

    def test_existing_commands_still_dispatch_and_fail_closed_without_token(self):
        err = io.StringIO()
        with mock.patch.dict(
            os.environ,
            {
                "XBOT_USER_ACCESS_TOKEN": "",
                "XBOT_TOKEN_FILE": "/nonexistent/xbot-oauth2.json",
            },
        ):
            with contextlib.redirect_stderr(err):
                code = xbot_activity.main(["list"])
        self.assertEqual(code, 1)
        self.assertIn("error", err.getvalue())
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as ctx:
                xbot_activity.main([])
        self.assertNotEqual(ctx.exception.code, 0)


class DeleteSubscriptionValidationTest(unittest.TestCase):
    def test_delete_subscription_rejects_traversal_and_query_injection(self):
        with mock.patch.object(xbot_activity, "_user_request") as req:
            for bad in ("", "sub/1", "sub?x=1", "sub#f", "../other", "sub 1", True):
                with self.subTest(bad=bad):
                    with self.assertRaises(xbot_activity.ActivityError):
                        xbot_activity.delete_subscription(bad)
            req.assert_not_called()

    def test_delete_subscription_accepts_valid_id(self):
        with mock.patch.object(xbot_activity, "_user_request", return_value={"ok": True}) as req:
            res = xbot_activity.delete_subscription("sub_123-abc")
        self.assertEqual(res, {"ok": True})
        req.assert_called_once_with("DELETE", "/activity/subscriptions/sub_123-abc")

    def test_list_subscriptions_forwards_clean_path_and_query_dict(self):
        seen = []

        def fake_oauth_request(method, path, query=None, json_body=None):
            seen.append((method, path, query, json_body))
            return {"data": [], "meta": {"total_subscriptions": 0}}

        with mock.patch.object(xbot_activity.xbot_oauth2, "request", side_effect=fake_oauth_request):
            xbot_activity.list_subscriptions(pagination_token="tok-1", max_results=25)
        self.assertEqual(
            seen,
            [("GET", "/activity/subscriptions", {"max_results": "25", "pagination_token": "tok-1"}, None)],
        )

    def test_user_request_rejects_fragment_and_duplicate_query_keys(self):
        with mock.patch.object(xbot_activity.xbot_oauth2, "request") as req:
            with self.assertRaises(xbot_activity.ActivityError):
                xbot_activity._user_request("GET", "/activity/subscriptions?max_results=10#frag")
            with self.assertRaises(xbot_activity.ActivityError):
                xbot_activity._user_request("GET", "/activity/subscriptions?a=1&a=2")
            req.assert_not_called()


if __name__ == "__main__":
    unittest.main()
