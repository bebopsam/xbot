"""Regression tests for issue #32 review findings."""
from __future__ import annotations

import calendar
import contextlib
import email.message
import io
import json
import os
import sys
import tempfile
import time
import unittest
import urllib.error
from collections import deque
from unittest import mock

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_activity  # noqa: E402
import xbot_events  # noqa: E402
import xbot_oauth2  # noqa: E402
import xbot_rate_limit  # noqa: E402
import xbot_settings  # noqa: E402
import xbot_store  # noqa: E402
import xbot_stream  # noqa: E402
import xbot_tools  # noqa: E402
import xbot_xapi  # noqa: E402

try:
    import adapter as xbot_adapter  # noqa: E402
except Exception:  # pragma: no cover - depends on Hermes gateway availability
    xbot_adapter = None

T0 = calendar.timegm((2026, 12, 15, 12, 0, 0))
ACCT = "42"
APP = "app-hash-1"


class Clock:
    def __init__(self, start=T0):
        self.t = int(start)

    def __call__(self):
        return self.t

    def set(self, value):
        self.t = int(value)

    def advance(self, seconds):
        self.t += int(seconds)


class FakeResponse:
    def __init__(self, status=200, body=None, headers=None):
        self.status = int(status)
        if body is None:
            body = {}
        if isinstance(body, (dict, list)):
            body = json.dumps(body).encode("utf-8")
        elif isinstance(body, str):
            body = body.encode("utf-8")
        self._body = body
        message = email.message.Message()
        for key, value in (headers or {}).items():
            message.add_header(str(key), str(value))
        self.headers = message

    def read(self):
        return self._body

    def getcode(self):
        return self.status

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class FakeTransport:
    def __init__(self, handler=None, default=None):
        self.handler = handler
        self.default = default or FakeResponse(200, {"data": {"id": "1", "text": "ok"}})
        self.calls = []

    def __call__(self, req, *args, **kwargs):
        from urllib.request import Request

        if isinstance(req, Request):
            url = req.full_url
            method = req.get_method()
            headers = {k.lower(): v for k, v in req.header_items()}
        else:
            url = str(req)
            method = "GET"
            headers = {}
        info = {"method": method, "url": url, "headers": headers}
        self.calls.append(info)
        item = self.handler(info) if self.handler else None
        if item is None:
            item = self.default
        if isinstance(item, urllib.error.HTTPError):
            raise item
        if isinstance(item, BaseException):
            raise item
        if item.status >= 400:
            raise urllib.error.HTTPError(
                url, item.status, "fake error", item.headers, io.BytesIO(item.read())
            )
        return item


class RegressionBase(unittest.TestCase):
    def setUp(self):
        self._saved_env = dict(os.environ)
        for key in list(os.environ):
            if key.startswith("XBOT_") or key == "HERMES_HOME":
                os.environ.pop(key, None)
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.profile = self._td.name
        os.environ.update(
            {
                "HERMES_HOME": self.profile,
                "XBOT_USER_ID": ACCT,
                "XBOT_HTTP_TIMEOUT": "20",
                "XBOT_API_BASE": "https://api.x.com/2",
                "XBOT_TOKEN_FILE": os.path.join(self.profile, "no-oauth2.json"),
            }
        )
        self.clock = Clock(T0)

    def tearDown(self):
        for key in list(os.environ):
            if key.startswith("XBOT_") or key == "HERMES_HOME":
                os.environ.pop(key, None)
        os.environ.update(self._saved_env)

    def _new_profile(self):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        return td.name

    def _db_path(self, profile_home=None):
        return os.path.join(profile_home or self.profile, "xbot", "xbot.sqlite3")

    def _rows(self, table, profile_home=None):
        import sqlite3

        path = self._db_path(profile_home)
        if not os.path.isfile(path):
            return []
        conn = sqlite3.connect(path)
        conn.row_factory = sqlite3.Row
        try:
            return [
                dict(row)
                for row in conn.execute(f"SELECT * FROM {table}").fetchall()
            ]
        finally:
            conn.close()

    def _buckets(self, endpoint, profile_home=None):
        rows = self._rows("x_rate_buckets", profile_home=profile_home)
        return [
            row
            for row in rows
            if str(row.get("last_endpoint")) == endpoint
            or endpoint in str(row.get("bucket_key", ""))
        ]

    def _patch_transport(self, fake):
        stack = contextlib.ExitStack()
        for module in (xbot_xapi, xbot_oauth2, xbot_activity):
            if hasattr(module, "urlopen"):
                stack.enter_context(mock.patch.object(module, "urlopen", fake))
        return stack

    def _oauth1_env(self):
        os.environ.pop("XBOT_USER_ACCESS_TOKEN", None)
        os.environ.update(
            {
                "XBOT_CONSUMER_KEY": "consumer-key",
                "XBOT_CONSUMER_SECRET": "consumer-secret",
                "XBOT_ACCESS_TOKEN": "access-token",
                "XBOT_ACCESS_SECRET": "access-secret",
            }
        )

    def _oauth2_env(self, profile_home=None):
        for key in (
            "XBOT_CONSUMER_KEY",
            "XBOT_CONSUMER_SECRET",
            "XBOT_ACCESS_TOKEN",
            "XBOT_ACCESS_SECRET",
            "XBOT_USER_ACCESS_TOKEN",
        ):
            os.environ.pop(key, None)
        base = profile_home or self.profile
        token_file = os.path.join(base, "oauth2.json")
        with open(token_file, "w", encoding="utf-8") as fh:
            json.dump(
                {
                    "access_token": "tok-a",
                    "refresh_token": "refresh-1",
                    "expires_at": 4102444800,
                    "scope": "tweet.read tweet.write",
                },
                fh,
            )
        os.environ.update(
            {
                "XBOT_TOKEN_FILE": token_file,
                "XBOT_CLIENT_ID": "client-id",
                "XBOT_CLIENT_SECRET": "client-secret",
            }
        )


class ProfileConfigAndDeadCodeTest(RegressionBase):
    def test_profile_config_settings_drive_limiter_and_doctor(self):
        settings = {
            "x_rate_limit_safety_margin": 0.5,
            "x_rate_limit_writer_ttl_seconds": 90,
            "x_rate_limit_max_backoff_seconds": 120,
            "x_rate_limit_audit_max": 7,
            "x_rate_limit_get_retries": 1,
        }
        with mock.patch.object(
            xbot_settings, "load_profile_config_settings", return_value=settings
        ):
            xbot_rate_limit.reserve(
                self.profile, ACCT, APP, "tweet_read", now=self.clock
            )
            rows = {r["scope"]: r for r in self._buckets("tweet_read")}
            self.assertAlmostEqual(float(rows["user"]["capacity"]), 450.0, places=3)
            self.assertAlmostEqual(float(rows["app"]["capacity"]), 225.0, places=3)
            with xbot_rate_limit.writer_lease(
                self.profile, ACCT, "post", owner="cfg", now=self.clock
            ) as lease:
                self.assertEqual(lease.expires_at, T0 + 90)
        # Doctor reads the same profile settings path.
        data = json.loads(
            xbot_tools._tool_doctor(
                _settings=settings, _profile_home=self.profile
            )
        )
        self.assertEqual(data["rate_limit"]["safety_margin"], 0.5)
        self.assertEqual(data["rate_limit"]["writer_ttl_seconds"], 90)
        self.assertEqual(data["rate_limit"]["max_backoff_seconds"], 120)
        self.assertEqual(data["rate_limit"]["audit_max"], 7)
        self.assertEqual(data["rate_limit"]["get_retries"], 1)

    def test_dead_code_removed(self):
        self.assertFalse(hasattr(xbot_rate_limit, "_env_bool"))
        self.assertFalse(hasattr(xbot_rate_limit, "sqlite3"))
        self.assertFalse(hasattr(xbot_activity, "urlopen"))
        self.assertFalse(hasattr(xbot_activity, "HTTPError"))
        self.assertFalse(hasattr(xbot_activity, "os"))


class AccountBootstrapTest(RegressionBase):
    def test_bootstrap_resolves_once_via_guarded_loop_and_rekeys(self):
        os.environ.pop("XBOT_USER_ID", None)
        self._oauth1_env()
        calls = []

        def handler(info):
            calls.append(info["url"])
            if "/users/me" in info["url"]:
                return FakeResponse(200, {"data": {"id": "77", "username": "bot"}})
            return FakeResponse(200, {"data": {"id": "5", "text": "ok"}})

        fake = FakeTransport(handler=handler)
        with self._patch_transport(fake):
            data = xbot_xapi.get_tweet("5")
        self.assertEqual(data["data"]["id"], "5")
        self.assertEqual(len(calls), 2, calls)
        self.assertIn("/users/me", calls[0])
        self.assertIn("/tweets/5", calls[1])
        reservations = self._rows("x_rate_reservations")
        self.assertEqual(
            {r["endpoint_key"] for r in reservations},
            {"users_me_read", "tweet_read"},
        )
        self.assertEqual({r["account_id"] for r in reservations}, {"77"})
        self.assertEqual(
            {int(r["observed_status"]) for r in reservations if r["observed_status"]},
            {200},
        )
        user_bucket = next(
            r for r in self._buckets("users_me_read") if r["scope"] == "user"
        )
        self.assertEqual(str(user_bucket["subject_id"]), "77")
        self.assertAlmostEqual(float(user_bucket["capacity"]), 75.0, places=3)
        self.assertAlmostEqual(float(user_bucket["tokens"]), 74.0, places=3)

    def test_first_whoami_uses_single_http_and_reservation(self):
        os.environ.pop("XBOT_USER_ID", None)
        self._oauth2_env()
        calls = []

        def handler(info):
            calls.append(info["url"])
            return FakeResponse(200, {"data": {"id": "88", "username": "bot"}})

        fake = FakeTransport(handler=handler)
        with self._patch_transport(fake):
            data = xbot_xapi.whoami()
        self.assertEqual(data["data"]["id"], "88")
        self.assertEqual(len(calls), 1, calls)
        reservations = self._rows("x_rate_reservations")
        self.assertEqual(len(reservations), 1)
        self.assertEqual(reservations[0]["endpoint_key"], "users_me_read")
        self.assertEqual(int(reservations[0]["observed_status"]), 200)

    def test_bootstrap_401_refresh_reserves_both_attempts(self):
        os.environ.pop("XBOT_USER_ID", None)
        self._oauth2_env()
        me_calls = deque([401, 200])
        token_calls = []

        def handler(info):
            if "/oauth2/token" in info["url"]:
                token_calls.append(info["url"])
                return FakeResponse(
                    200,
                    {
                        "access_token": "tok-b",
                        "refresh_token": "refresh-2",
                        "expires_in": 7200,
                    },
                )
            status = me_calls.popleft() if me_calls else 200
            if status == 401:
                return FakeResponse(401, {"title": "Unauthorized"})
            return FakeResponse(200, {"data": {"id": "99", "username": "bot"}})

        fake = FakeTransport(handler=handler)
        with self._patch_transport(fake):
            data = xbot_xapi.whoami()
        self.assertEqual(data["data"]["id"], "99")
        self.assertEqual(len(token_calls), 1)
        reservations = self._rows("x_rate_reservations")
        self.assertEqual(len(reservations), 2)
        self.assertEqual({r["endpoint_key"] for r in reservations}, {"users_me_read"})
        self.assertEqual(
            {int(r["observed_status"]) for r in reservations}, {401, 200}
        )
        self.assertEqual({r["account_id"] for r in reservations}, {"99"})

    def test_bootstrap_rejects_non_holder_and_rate_limited_before_http(self):
        os.environ.pop("XBOT_USER_ID", None)
        self._oauth1_env()
        # Active writer lease rejects a write before any bootstrap /users/me.
        fake = FakeTransport()
        with self._patch_transport(fake):
            with xbot_rate_limit.writer_lease(
                self.profile, "42", "post", owner="holder", now=self.clock
            ):
                with self.assertRaises(xbot_rate_limit.RateLimitError) as ctx:
                    xbot_xapi.request(
                        "POST",
                        "/tweets",
                        json_body={"text": "blocked"},
                        now=self.clock,
                    )
                self.assertEqual(ctx.exception.kind, "writer_lease_busy")
            self.assertEqual(fake.calls, [])

        # 429 on bootstrap pauses users_me_read and prevents the second HTTP.
        profile2 = self._new_profile()
        os.environ["HERMES_HOME"] = profile2
        fake2 = FakeTransport(
            handler=lambda info: FakeResponse(
                429,
                {
                    "title": "Too Many Requests",
                    "limit_scope": "user",
                    "limit_window": 900,
                    "remaining": 0,
                    "reset": T0 + 900,
                    "retry_after": 60,
                },
                headers={"Retry-After": "60"},
            )
        )
        with self._patch_transport(fake2):
            with self.assertRaises(xbot_rate_limit.RateLimitError) as first:
                xbot_xapi.request(
                    "GET", "/tweets/5", now=self.clock, profile_home=profile2
                )
            self.assertEqual(first.exception.kind, "rate_limited")
            self.assertEqual(len(fake2.calls), 1)
            with self.assertRaises(xbot_rate_limit.RateLimitError) as second:
                xbot_xapi.request(
                    "GET", "/tweets/5", now=self.clock, profile_home=profile2
                )
            self.assertIn(second.exception.kind, ("quota_paused", "rate_limited"))
            self.assertEqual(len(fake2.calls), 1)

        # An exhausted modeled bucket rejects before bootstrap /users/me even
        # when no account id is cached yet.
        profile4 = self._new_profile()
        os.environ["HERMES_HOME"] = profile4
        os.environ["XBOT_X_RATE_LIMIT_SAFETY_MARGIN"] = "0.1"
        for _ in range(45):
            xbot_rate_limit.reserve(
                profile4, ACCT, APP, "tweet_read", now=self.clock
            )
        fake4 = FakeTransport()
        with self._patch_transport(fake4):
            with self.assertRaises(xbot_rate_limit.RateLimitError) as blocked:
                xbot_xapi.request(
                    "GET", "/tweets/5", now=self.clock, profile_home=profile4
                )
        self.assertEqual(blocked.exception.kind, "rate_limited")
        self.assertEqual(fake4.calls, [])

    def test_bootstrap_fetch_errors_propagate_unchanged(self):
        os.environ.pop("XBOT_USER_ID", None)
        profile = self._new_profile()

        def raise_401():
            raise xbot_xapi.XApiError("HTTP 401", status=401)

        with self.assertRaises(xbot_xapi.XApiError) as ctx:
            xbot_rate_limit.resolve_account_id(
                profile, raise_401, now=self.clock
            )
        self.assertEqual(ctx.exception.status, 401)

        def raise_429():
            raise xbot_rate_limit.RateLimitError("slow", kind="rate_limited")

        with self.assertRaises(xbot_rate_limit.RateLimitError) as ctx2:
            xbot_rate_limit.resolve_account_id(
                profile, raise_429, now=self.clock
            )
        self.assertEqual(ctx2.exception.kind, "rate_limited")

        profile3 = self._new_profile()
        os.environ["HERMES_HOME"] = profile3
        self._oauth1_env()
        fake = FakeTransport(
            handler=lambda info: urllib.error.URLError("boom")
        )
        with self._patch_transport(fake):
            with self.assertRaises(xbot_xapi.XApiError) as ctx3:
                xbot_xapi.request(
                    "GET", "/tweets/5", now=self.clock, profile_home=profile3
                )
        self.assertIn("network error", str(ctx3.exception))
        self.assertNotIn("store unavailable", str(ctx3.exception).lower())
        self.assertEqual(len(fake.calls), 1)
        reservations = self._rows("x_rate_reservations", profile_home=profile3)
        self.assertEqual(len(reservations), 1)
        self.assertEqual(int(reservations[0]["observed_status"] or 0), 0)


class AfterSendAndTransientTest(RegressionBase):
    def test_observe_failure_after_send_is_marked_not_pre_send(self):
        self._oauth1_env()
        fake = FakeTransport(default=FakeResponse(200, {"data": {"id": "1"}}))
        with self._patch_transport(fake):
            with mock.patch.object(
                xbot_rate_limit,
                "observe",
                side_effect=xbot_rate_limit.RateLimitError(
                    "store unavailable", kind="store_unavailable"
                ),
            ):
                with self.assertRaises(xbot_rate_limit.RateLimitError) as ctx:
                    xbot_xapi.request(
                        "POST",
                        "/tweets",
                        json_body={"text": "hello"},
                        now=self.clock,
                    )
            self.assertTrue(ctx.exception.after_send)
            self.assertEqual(ctx.exception.phase, "after_send")
            self.assertFalse(
                xbot_rate_limit.transient_error_decision(ctx.exception)
            )
            with mock.patch.object(
                xbot_rate_limit,
                "reserve",
                side_effect=xbot_rate_limit.RateLimitError(
                    "rate limited", kind="rate_limited"
                ),
            ):
                with self.assertRaises(xbot_rate_limit.RateLimitError) as ctx2:
                    xbot_xapi.request(
                        "POST",
                        "/tweets",
                        json_body={"text": "hello"},
                        now=self.clock,
                    )
            self.assertFalse(ctx2.exception.after_send)
            self.assertEqual(ctx2.exception.phase, "pre_send")
            self.assertTrue(xbot_rate_limit.transient_error_decision(ctx2.exception))

    def test_post_send_lease_lost_is_after_send_terminal(self):
        self._oauth1_env()
        fake = FakeTransport(default=FakeResponse(200, {"data": {"id": "1"}}))
        with self._patch_transport(fake):
            with mock.patch.object(
                xbot_rate_limit,
                "observe",
                side_effect=xbot_rate_limit.RateLimitError(
                    "writer lease lost", kind="writer_lease_lost"
                ),
            ):
                with self.assertRaises(xbot_rate_limit.RateLimitError) as ctx:
                    xbot_xapi.request(
                        "POST",
                        "/tweets",
                        json_body={"text": "hello"},
                        now=self.clock,
                    )
        self.assertTrue(ctx.exception.after_send)
        self.assertFalse(xbot_rate_limit.transient_error_decision(ctx.exception))
        pre = xbot_rate_limit.RateLimitError(
            "writer lease lost", kind="writer_lease_lost"
        )
        self.assertTrue(xbot_rate_limit.transient_error_decision(pre))

    def test_transient_classifiers_dispatch_on_rate_kinds(self):
        for kind, after, expected in (
            ("usage_capped", True, False),
            ("unclassified_endpoint", False, False),
            ("writer_lease_lost", False, True),
            ("writer_lease_lost", True, False),
            ("store_unavailable", False, True),
            ("store_unavailable", True, False),
            ("writer_lease_busy", False, True),
            ("rate_limited", True, True),
            ("quota_paused", True, True),
        ):
            with self.subTest(kind=kind, after=after):
                exc = xbot_rate_limit.RateLimitError(
                    "x", kind=kind, after_send=after
                )
                self.assertEqual(
                    xbot_rate_limit.transient_error_decision(exc), expected
                )
                self.assertEqual(xbot_stream._is_transient_error(exc), expected)
                if xbot_adapter is not None:
                    self.assertEqual(xbot_adapter._is_transient_error(exc), expected)
        net = xbot_xapi.XApiError(
            "network error", phase="after_send", after_send=True
        )
        self.assertFalse(xbot_rate_limit.transient_error_decision(net))
        self.assertFalse(xbot_stream._is_transient_error(net))
        for reason in (
            "owner thread check: X API bucket paused until retry-after",
            "thread root 123 lookup failed: X API bucket paused until retry-after",
            "thread fetch: X API quota_paused",
            "owner thread check: writer lease busy",
            "thread root 1 lookup failed: X API writer_lease_busy",
        ):
            with self.subTest(reason=reason):
                self.assertTrue(xbot_stream._is_transient_reason(reason))
        self.assertFalse(xbot_stream._is_transient_reason("author not allowlisted"))


class MetricsAndStoreRegressionTest(RegressionBase):
    def test_metrics_lease_observability_counters(self):
        with xbot_rate_limit.writer_lease(
            self.profile, ACCT, "post", owner="a", now=self.clock
        ) as lease_a:
            with self.assertRaises(xbot_rate_limit.RateLimitError):
                with xbot_rate_limit.writer_lease(
                    self.profile, ACCT, "post", owner="b", now=self.clock
                ):
                    pass
        # Acquire A, expire it, failover to B and attempt a stale reserve.
        cm_a = xbot_rate_limit.writer_lease(
            self.profile, ACCT, "post", owner="a2", now=self.clock
        )
        lease_a = cm_a.__enter__()
        try:
            self.clock.advance(61)
            cm_b = xbot_rate_limit.writer_lease(
                self.profile, ACCT, "post", owner="b2", now=self.clock
            )
            lease_b = cm_b.__enter__()
            try:
                with self.assertRaises(xbot_rate_limit.RateLimitError) as ctx:
                    xbot_rate_limit.reserve(
                        self.profile,
                        ACCT,
                        APP,
                        "post",
                        owner=lease_a.owner,
                        fencing_token=lease_a.fencing_token,
                        now=self.clock,
                    )
                self.assertEqual(ctx.exception.kind, "writer_lease_lost")
                metrics = xbot_rate_limit.metrics_snapshot(
                    self.profile, now=self.clock
                )
                obs = metrics["lease_observability"]
                self.assertGreaterEqual(obs["acquire"], 1)
                self.assertGreaterEqual(obs["busy"], 1)
                self.assertGreaterEqual(obs["failover"], 1)
                self.assertGreaterEqual(obs["lost"], 1)
                self.assertIn(ACCT, json.dumps(obs))
                self.assertIn("b2", json.dumps(obs["holder"]))
                self.assertEqual(obs["holder"][f"x_writer:{ACCT}:post"], "b2")
                self.assertIn(f"x_writer:{ACCT}:post", obs["expiry"])
                self.assertIn(f"x_writer:{ACCT}:post", obs["fence"])
                self.assertIn(
                    "writer_lease_lost", metrics["counters"]["denied_by_kind"]
                )
            finally:
                cm_b.__exit__(None, None, None)
        finally:
            cm_a.__exit__(None, None, None)

    def test_store_runtime_data_includes_rate_tables(self):
        xbot_rate_limit.reserve(
            self.profile, ACCT, APP, "tweet_read", now=self.clock
        )
        state_path = os.path.join(self.profile, "xbot", "state.json")
        with open(state_path, "w", encoding="utf-8") as fh:
            fh.write("{}")
        with self.assertRaises(xbot_store.StoreError):
            xbot_store.open_store(profile_home=self.profile)


class ReadWriteErrorSemanticsTest(RegressionBase):
    def test_real_read_503_and_network_are_retryable(self):
        self._oauth1_env()
        fake503 = FakeTransport(
            default=FakeResponse(503, {"title": "Service Unavailable"})
        )
        with self._patch_transport(fake503):
            with self.assertRaises(xbot_xapi.XApiError) as ctx:
                xbot_xapi.request("GET", "/tweets/5", now=self.clock)
        self.assertEqual(ctx.exception.status, 503)
        self.assertEqual(ctx.exception.action, "read")
        self.assertFalse(ctx.exception.mutating)
        self.assertTrue(xbot_rate_limit.transient_error_decision(ctx.exception))
        self.assertTrue(xbot_stream._is_transient_error(ctx.exception))
        if xbot_adapter is not None:
            self.assertTrue(xbot_adapter._is_transient_error(ctx.exception))

        profile2 = self._new_profile()
        os.environ["HERMES_HOME"] = profile2
        fake_net = FakeTransport(
            handler=lambda info: urllib.error.URLError("timed out")
        )
        with self._patch_transport(fake_net):
            with self.assertRaises(xbot_xapi.XApiError) as ctx2:
                xbot_xapi.request(
                    "GET", "/tweets/5", now=self.clock, profile_home=profile2
                )
        self.assertIn("network error", str(ctx2.exception))
        self.assertEqual(ctx2.exception.action, "read")
        self.assertTrue(xbot_rate_limit.transient_error_decision(ctx2.exception))
        self.assertTrue(xbot_stream._is_transient_error(ctx2.exception))

    def test_real_write_503_and_network_are_terminal_after_send(self):
        self._oauth1_env()
        for index, item in enumerate(
            (
                FakeResponse(503, {"title": "Service Unavailable"}),
                urllib.error.URLError("timed out"),
            )
        ):
            with self.subTest(index=index):
                profile = self._new_profile()
                os.environ["HERMES_HOME"] = profile
                fake = FakeTransport(default=item)
                with self._patch_transport(fake):
                    with self.assertRaises(xbot_xapi.XApiError) as ctx:
                        xbot_xapi.request(
                            "POST",
                            "/tweets",
                            json_body={"text": "hello"},
                            now=self.clock,
                            profile_home=profile,
                        )
                self.assertEqual(ctx.exception.action, "post")
                self.assertTrue(ctx.exception.mutating)
                self.assertTrue(ctx.exception.after_send)
                self.assertFalse(
                    xbot_rate_limit.transient_error_decision(ctx.exception)
                )
                self.assertFalse(xbot_stream._is_transient_error(ctx.exception))
                if xbot_adapter is not None:
                    self.assertFalse(xbot_adapter._is_transient_error(ctx.exception))


class BootstrapTokenAndLeaseTest(RegressionBase):
    def test_bootstrap_refresh_token_propagates_to_target_without_duplicate_401(self):
        os.environ.pop("XBOT_USER_ID", None)
        self._oauth2_env()
        me_calls = []
        tweet_calls = []
        token_calls = []

        def handler(info):
            auth = info["headers"].get("authorization", "")
            if "/oauth2/token" in info["url"]:
                token_calls.append(auth)
                return FakeResponse(
                    200,
                    {
                        "access_token": "tok-b",
                        "refresh_token": "refresh-2",
                        "expires_in": 7200,
                    },
                )
            if "/users/me" in info["url"]:
                me_calls.append(auth)
                if auth.endswith("tok-a"):
                    return FakeResponse(401, {"title": "Unauthorized"})
                return FakeResponse(200, {"data": {"id": "77"}})
            if "/tweets/5" in info["url"]:
                tweet_calls.append(auth)
                if auth.endswith("tok-b"):
                    return FakeResponse(200, {"data": {"id": "5"}})
                return FakeResponse(401, {"title": "Unauthorized"})
            return FakeResponse(200, {"data": {}})

        fake = FakeTransport(handler=handler)
        with self._patch_transport(fake):
            data = xbot_xapi.get_tweet("5")
        self.assertEqual(data["data"]["id"], "5")
        self.assertEqual(len(token_calls), 1, token_calls)
        self.assertEqual(len(me_calls), 2, me_calls)
        self.assertEqual(len(tweet_calls), 1, tweet_calls)
        reservations = self._rows("x_rate_reservations")
        self.assertEqual(len(reservations), 3, reservations)
        by_endpoint = {}
        for row in reservations:
            by_endpoint.setdefault(row["endpoint_key"], []).append(
                int(row["observed_status"])
            )
        self.assertEqual(sorted(by_endpoint["users_me_read"]), [200, 401])
        self.assertEqual(by_endpoint["tweet_read"], [200])

    def test_bootstrap_lease_precheck_handles_stale_and_valid_supplied_holder(self):
        os.environ.pop("XBOT_USER_ID", None)
        self._oauth1_env()
        fake = FakeTransport()
        with self._patch_transport(fake):
            with self.assertRaises(xbot_rate_limit.RateLimitError) as stale:
                xbot_xapi.request(
                    "POST",
                    "/tweets",
                    json_body={"text": "stale"},
                    owner="stale-owner",
                    fencing_token=999,
                    now=self.clock,
                )
        self.assertEqual(stale.exception.kind, "writer_lease_lost")
        self.assertEqual(fake.calls, [])

        profile2 = self._new_profile()
        os.environ["HERMES_HOME"] = profile2
        calls = []

        def handler(info):
            calls.append(info["url"])
            if "/users/me" in info["url"]:
                return FakeResponse(200, {"data": {"id": "42"}})
            return FakeResponse(200, {"data": {"id": "999", "text": "ok"}})

        fake2 = FakeTransport(handler=handler)
        with self._patch_transport(fake2):
            with xbot_rate_limit.writer_lease(
                profile2, "42", "post", owner="holder", now=self.clock
            ) as lease:
                result = xbot_xapi.request(
                    "POST",
                    "/tweets",
                    json_body={"text": "valid holder"},
                    owner=lease.owner,
                    fencing_token=lease.fencing_token,
                    profile_home=profile2,
                    now=self.clock,
                )
        self.assertEqual(result["data"]["id"], "999")
        self.assertEqual(len(calls), 2, calls)
        self.assertIn("/users/me", calls[0])
        self.assertIn("/tweets", calls[1])
        reservations = self._rows("x_rate_reservations", profile_home=profile2)
        self.assertEqual(
            {r["endpoint_key"] for r in reservations},
            {"users_me_read", "post"},
        )

    def test_bootstrap_malformed_200_payload_marks_after_send(self):
        os.environ.pop("XBOT_USER_ID", None)
        self._oauth1_env()
        fake = FakeTransport(
            handler=lambda info: FakeResponse(200, {"data": {}})
        )
        with self._patch_transport(fake):
            with self.assertRaises(xbot_xapi.XApiError) as ctx:
                xbot_xapi.whoami()
        self.assertIn("could not resolve X account id", str(ctx.exception))
        self.assertTrue(ctx.exception.after_send)
        self.assertEqual(ctx.exception.phase, "after_send")
        self.assertEqual(int(ctx.exception.status), 200)
        self.assertEqual(len(fake.calls), 1)
        reservations = self._rows("x_rate_reservations")
        self.assertEqual(len(reservations), 1)
        self.assertEqual(reservations[0]["endpoint_key"], "users_me_read")
        self.assertEqual(int(reservations[0]["observed_status"]), 200)


class ReservationExpiryDeniedReserveTest(RegressionBase):
    def test_denied_reserve_persists_stale_expiry_and_prune(self):
        stale = xbot_rate_limit.reserve(
            self.profile, ACCT, APP, "tweet_read", now=self.clock
        )
        self.clock.advance(901)
        for _ in range(2):
            with self.assertRaises(xbot_rate_limit.RateLimitError) as ctx:
                xbot_rate_limit.reserve(
                    self.profile, ACCT, APP, "post", now=self.clock
                )
            self.assertEqual(ctx.exception.kind, "writer_lease_lost")
        row = next(
            r
            for r in self._rows("x_rate_reservations")
            if r["reservation_id"] == stale.reservation_id
        )
        self.assertEqual(row["status"], "expired")
        self.assertIsNotNone(row["finished_at"])


class ReservationExpiryTest(RegressionBase):
    def test_observe_after_expiry_transitions_and_never_mutates_buckets(self):
        reservation = xbot_rate_limit.reserve(
            self.profile, ACCT, APP, "tweet_read", now=self.clock
        )
        rid = reservation.reservation_id
        before = {
            str(r["scope"]): (
                float(r["tokens"]),
                int(r["blocked_until"]),
                int(r["total_429"]),
                int(r["reset_at"]),
            )
            for r in self._buckets("tweet_read")
        }
        self.clock.advance(901)
        with self.assertRaises(xbot_rate_limit.RateLimitError) as ctx:
            xbot_rate_limit.observe(
                self.profile,
                rid,
                429,
                headers={"retry-after": "30"},
                body=json.dumps({"remaining": 0, "reset": T0 + 999999}),
                now=self.clock,
            )
        self.assertEqual(ctx.exception.kind, "rate_limited")
        rows = self._rows("x_rate_reservations")
        self.assertEqual(rows[0]["status"], "expired")
        self.assertIsNotNone(rows[0]["finished_at"])
        after = {
            str(r["scope"]): (
                float(r["tokens"]),
                int(r["blocked_until"]),
                int(r["total_429"]),
                int(r["reset_at"]),
            )
            for r in self._buckets("tweet_read")
        }
        self.assertEqual(before, after)

    def test_stale_reserved_rows_expire_on_next_reserve_and_prune(self):
        r1 = xbot_rate_limit.reserve(
            self.profile, ACCT, APP, "tweet_read", now=self.clock
        )
        self.clock.advance(901)
        r2 = xbot_rate_limit.reserve(
            self.profile, ACCT, APP, "tweet_read", now=self.clock
        )
        rows = {
            r["reservation_id"]: r for r in self._rows("x_rate_reservations")
        }
        self.assertEqual(rows[r1.reservation_id]["status"], "expired")
        self.assertEqual(rows[r2.reservation_id]["status"], "reserved")
        self.clock.advance(
            xbot_rate_limit.RESERVATION_RETENTION_SECONDS + 200
        )
        xbot_rate_limit.reserve(
            self.profile, ACCT, APP, "tweet_read", now=self.clock
        )
        remaining = {
            r["reservation_id"] for r in self._rows("x_rate_reservations")
        }
        self.assertNotIn(r1.reservation_id, remaining)

    def test_expired_write_reservation_rejected_without_bucket_mutation(self):
        with xbot_rate_limit.writer_lease(
            self.profile, ACCT, "post", owner="w", now=self.clock
        ) as lease:
            reservation = xbot_rate_limit.reserve(
                self.profile,
                ACCT,
                APP,
                "post",
                owner=lease.owner,
                fencing_token=lease.fencing_token,
                now=self.clock,
            )
            before = {
                str(r["scope"]): (float(r["tokens"]), int(r["blocked_until"]))
                for r in self._buckets("post")
            }
            self.clock.advance(901)
            with self.assertRaises(xbot_rate_limit.RateLimitError) as ctx:
                xbot_rate_limit.observe(
                    self.profile,
                    reservation.reservation_id,
                    429,
                    headers={"retry-after": "30"},
                    body=json.dumps({"remaining": 0}),
                    owner=lease.owner,
                    fencing_token=lease.fencing_token,
                    now=self.clock,
                )
        self.assertEqual(ctx.exception.kind, "writer_lease_lost")
        row = next(
            r
            for r in self._rows("x_rate_reservations")
            if r["reservation_id"] == reservation.reservation_id
        )
        self.assertEqual(row["status"], "expired")
        after = {
            str(r["scope"]): (float(r["tokens"]), int(r["blocked_until"]))
            for r in self._buckets("post")
        }
        self.assertEqual(before, after)


class ResponseSafetyRegressionTest(RegressionBase):
    def test_429_malformed_scope_applies_no_body_reset_to_wrong_windows(self):
        with xbot_rate_limit.writer_lease(
            self.profile, ACCT, "post", owner="p", now=self.clock
        ) as lease:
            reservation = xbot_rate_limit.reserve(
                self.profile,
                ACCT,
                APP,
                "post",
                owner=lease.owner,
                fencing_token=lease.fencing_token,
                now=self.clock,
            )
            xbot_rate_limit.observe(
                self.profile,
                reservation.reservation_id,
                429,
                headers={},
                body=json.dumps(
                    {
                        "limit_scope": "bogus",
                        "limit_window": 900,
                        "remaining": 0,
                        "reset": T0 + 900,
                        "retry_after": 30,
                    }
                ),
                owner=lease.owner,
                fencing_token=lease.fencing_token,
                now=self.clock,
            )
        rows = {
            (r["scope"], int(r["window_seconds"])): r
            for r in self._buckets("post")
        }
        self.assertGreaterEqual(int(rows[("user", 900)]["blocked_until"]), T0 + 30)
        self.assertGreaterEqual(int(rows[("app", 86400)]["blocked_until"]), T0 + 30)
        self.assertEqual(int(rows[("app", 86400)]["reset_at"]), T0 + 86400)
        self.assertAlmostEqual(float(rows[("app", 86400)]["tokens"]), 9999.0, places=3)
        self.assertAlmostEqual(float(rows[("user", 900)]["tokens"]), 99.0, places=3)

    def test_429_exact_like_scope_only_applies_to_matching_window(self):
        with xbot_rate_limit.writer_lease(
            self.profile, ACCT, "like", owner="l", now=self.clock
        ) as lease:
            reservation = xbot_rate_limit.reserve(
                self.profile,
                ACCT,
                APP,
                "like",
                owner=lease.owner,
                fencing_token=lease.fencing_token,
                now=self.clock,
            )
            xbot_rate_limit.observe(
                self.profile,
                reservation.reservation_id,
                429,
                headers={},
                body=json.dumps(
                    {
                        "limit_scope": "user",
                        "limit_window": 86400,
                        "remaining": 0,
                        "reset": T0 + 900,
                        "retry_after": 30,
                    }
                ),
                owner=lease.owner,
                fencing_token=lease.fencing_token,
                now=self.clock,
            )
        rows = {
            int(r["window_seconds"]): r for r in self._buckets("like")
        }
        self.assertGreaterEqual(int(rows[86400]["blocked_until"]), T0 + 30)
        self.assertEqual(int(rows[86400]["reset_at"]), T0 + 86400)
        self.assertAlmostEqual(float(rows[86400]["tokens"]), 0.0, places=3)
        self.assertEqual(int(rows[900]["blocked_until"]), 0)
        self.assertAlmostEqual(float(rows[900]["tokens"]), 49.0, places=3)
        self.assertEqual(int(rows[900]["reset_at"]), T0 + 900)

    def test_429_missing_scope_pauses_all_but_applies_no_reset(self):
        with xbot_rate_limit.writer_lease(
            self.profile, ACCT, "like", owner="l", now=self.clock
        ) as lease:
            reservation = xbot_rate_limit.reserve(
                self.profile,
                ACCT,
                APP,
                "like",
                owner=lease.owner,
                fencing_token=lease.fencing_token,
                now=self.clock,
            )
            xbot_rate_limit.observe(
                self.profile,
                reservation.reservation_id,
                429,
                headers={},
                body=json.dumps(
                    {"remaining": 0, "reset": T0 + 900, "retry_after": 30}
                ),
                owner=lease.owner,
                fencing_token=lease.fencing_token,
                now=self.clock,
            )
        rows = {int(r["window_seconds"]): r for r in self._buckets("like")}
        for row in rows.values():
            self.assertGreaterEqual(int(row["blocked_until"]), T0 + 30)
        self.assertEqual(int(rows[900]["reset_at"]), T0 + 900)
        self.assertEqual(int(rows[86400]["reset_at"]), T0 + 86400)
        self.assertAlmostEqual(float(rows[900]["tokens"]), 49.0, places=3)
        self.assertAlmostEqual(float(rows[86400]["tokens"]), 999.0, places=3)

    def test_header_mapping_requires_exact_modeled_scope_window_and_is_monotonic(self):
        # Unmatched app-15m header is ignored on post (only app 24h modeled).
        profile2 = self._new_profile()
        os.environ["HERMES_HOME"] = profile2
        with xbot_rate_limit.writer_lease(
            profile2, ACCT, "post", owner="p1", now=self.clock
        ) as lease1:
            res1 = xbot_rate_limit.reserve(
                profile2,
                ACCT,
                APP,
                "post",
                owner=lease1.owner,
                fencing_token=lease1.fencing_token,
                now=self.clock,
            )
            xbot_rate_limit.observe(
                profile2,
                res1.reservation_id,
                200,
                headers={
                    "x-app-limit-remaining": "0",
                    "x-app-limit-reset": str(T0 + 100),
                    "x-user-limit-24hour-remaining": "0",
                    "x-user-limit-24hour-reset": str(T0 + 900),
                },
                owner=lease1.owner,
                fencing_token=lease1.fencing_token,
                now=self.clock,
            )
        rows2 = {
            (r["scope"], int(r["window_seconds"])): r
            for r in self._buckets("post", profile_home=profile2)
        }
        self.assertAlmostEqual(
            float(rows2[("app", 86400)]["tokens"]), 9999.0, places=3
        )
        self.assertEqual(int(rows2[("app", 86400)]["reset_at"]), T0 + 86400)
        self.assertAlmostEqual(
            float(rows2[("user", 900)]["tokens"]), 99.0, places=3
        )

        # User 15m reset is monotonic (cannot shorten from T0+900 to T0+100).
        profile3 = self._new_profile()
        with xbot_rate_limit.writer_lease(
            profile3, ACCT, "post", owner="p2", now=self.clock
        ) as lease2:
            res2 = xbot_rate_limit.reserve(
                profile3,
                ACCT,
                APP,
                "post",
                owner=lease2.owner,
                fencing_token=lease2.fencing_token,
                now=self.clock,
            )
            xbot_rate_limit.observe(
                profile3,
                res2.reservation_id,
                200,
                headers={
                    "x-rate-limit-remaining": "0",
                    "x-rate-limit-reset": str(T0 + 100),
                    "x-app-limit-24hour-remaining": "0",
                    "x-app-limit-24hour-reset": str(T0 + 86400),
                },
                owner=lease2.owner,
                fencing_token=lease2.fencing_token,
                now=self.clock,
            )
        rows3 = {
            (r["scope"], int(r["window_seconds"])): r
            for r in self._buckets("post", profile_home=profile3)
        }
        self.assertAlmostEqual(
            float(rows3[("user", 900)]["tokens"]), 0.0, places=3
        )
        self.assertEqual(int(rows3[("user", 900)]["reset_at"]), T0 + 900)
        self.assertAlmostEqual(
            float(rows3[("app", 86400)]["tokens"]), 0.0, places=3
        )
        self.assertEqual(int(rows3[("app", 86400)]["reset_at"]), T0 + 86400)


class RateHeadersAndWindowTest(RegressionBase):
    def test_429_headers_only_uses_reset_headers_and_clamps_older_local_window(self):
        self.clock.set(T0 - 800)
        xbot_rate_limit.reserve(
            self.profile, ACCT, APP, "tweet_read", now=self.clock
        )
        self.clock.set(T0)
        reservation = xbot_rate_limit.reserve(
            self.profile, ACCT, APP, "tweet_read", now=self.clock
        )
        self.assertEqual(
            int(
                next(
                    r for r in self._buckets("tweet_read")
                    if r["scope"] == "user"
                )["reset_at"]
            ),
            T0 + 100,
        )
        outcome = xbot_rate_limit.observe(
            self.profile,
            reservation.reservation_id,
            429,
            headers={
                "x-rate-limit-remaining": "0",
                "x-rate-limit-reset": str(T0 + 900),
                "x-app-limit-remaining": "0",
                "x-app-limit-reset": str(T0 + 900),
            },
            body='{"title":"Too Many Requests"}',
            now=self.clock,
        )
        self.assertEqual(outcome.kind, "rate_limited")
        self.assertGreaterEqual(int(outcome.retry_after or 0), 900)
        rows = {
            (str(r["scope"]), int(r["window_seconds"])): r
            for r in self._buckets("tweet_read")
        }
        self.assertEqual(len(rows), 2)
        for row in rows.values():
            self.assertAlmostEqual(float(row["tokens"]), 0.0, places=3)
            self.assertEqual(int(row["reset_at"]), T0 + 900)
            self.assertGreaterEqual(int(row["blocked_until"]), T0 + 900)
        for stale_now in (T0 + 2, T0 + 101):
            self.clock.set(stale_now)
            with self.subTest(now=stale_now):
                with self.assertRaises(xbot_rate_limit.RateLimitError) as early:
                    xbot_rate_limit.reserve(
                        self.profile, ACCT, APP, "tweet_read", now=self.clock
                    )
                self.assertIn(
                    early.exception.kind, ("quota_paused", "rate_limited")
                )
        self.clock.set(T0 + 901)
        xbot_rate_limit.reserve(
            self.profile, ACCT, APP, "tweet_read", now=self.clock
        )

    def test_429_short_retry_after_yields_to_header_reset_and_clamps_max_backoff(self):
        reservation = xbot_rate_limit.reserve(
            self.profile, ACCT, APP, "tweet_read", now=self.clock
        )
        outcome = xbot_rate_limit.observe(
            self.profile,
            reservation.reservation_id,
            429,
            headers={
                "Retry-After": "5",
                "x-rate-limit-remaining": "0",
                "x-rate-limit-reset": str(T0 + 900),
            },
            body='{"title":"Too Many Requests"}',
            now=self.clock,
        )
        self.assertEqual(int(outcome.retry_after or 0), 900)
        user_row = next(
            r for r in self._buckets("tweet_read") if r["scope"] == "user"
        )
        self.assertGreaterEqual(int(user_row["blocked_until"]), T0 + 900)

        profile2 = self._new_profile()
        reservation2 = xbot_rate_limit.reserve(
            profile2, ACCT, APP, "tweet_read", now=self.clock
        )
        outcome2 = xbot_rate_limit.observe(
            profile2,
            reservation2.reservation_id,
            429,
            headers={
                "Retry-After": "5",
                "x-rate-limit-remaining": "0",
                "x-rate-limit-reset": str(T0 + 200000),
            },
            body='{"title":"Too Many Requests"}',
            now=self.clock,
        )
        self.assertEqual(int(outcome2.retry_after or 0), 86400)
        for row in self._buckets("tweet_read", profile_home=profile2):
            self.assertLessEqual(int(row["blocked_until"]), T0 + 86400)
            self.assertLessEqual(int(row["reset_at"]), T0 + 86400)
        self.clock.set(T0 + 86401)
        xbot_rate_limit.reserve(
            profile2, ACCT, APP, "tweet_read", now=self.clock
        )

    def test_429_real_format_window_strings_match_exact_buckets(self):
        with xbot_rate_limit.writer_lease(
            self.profile, ACCT, "post", owner="p", now=self.clock
        ) as lease:
            reservation = xbot_rate_limit.reserve(
                self.profile,
                ACCT,
                APP,
                "post",
                owner=lease.owner,
                fencing_token=lease.fencing_token,
                now=self.clock,
            )
            xbot_rate_limit.observe(
                self.profile,
                reservation.reservation_id,
                429,
                headers={},
                body=json.dumps(
                    {
                        "title": "Too Many Requests",
                        "limit_scope": "user",
                        "limit_window": "15m",
                        "remaining": 0,
                        "reset": T0 + 900,
                        "retry_after": 30,
                    }
                ),
                owner=lease.owner,
                fencing_token=lease.fencing_token,
                now=self.clock,
            )
        post_rows = {
            (str(r["scope"]), int(r["window_seconds"])): r
            for r in self._buckets("post")
        }
        self.assertGreaterEqual(
            int(post_rows[("user", 900)]["blocked_until"]), T0 + 30
        )
        self.assertAlmostEqual(
            float(post_rows[("user", 900)]["tokens"]), 0.0, places=3
        )
        self.assertEqual(int(post_rows[("app", 86400)]["blocked_until"]), 0)
        self.assertAlmostEqual(
            float(post_rows[("app", 86400)]["tokens"]), 9999.0, places=3
        )

        profile2 = self._new_profile()
        with xbot_rate_limit.writer_lease(
            profile2, ACCT, "like", owner="l", now=self.clock
        ) as lease2:
            reservation2 = xbot_rate_limit.reserve(
                profile2,
                ACCT,
                APP,
                "like",
                owner=lease2.owner,
                fencing_token=lease2.fencing_token,
                now=self.clock,
            )
            xbot_rate_limit.observe(
                profile2,
                reservation2.reservation_id,
                429,
                headers={},
                body=json.dumps(
                    {
                        "title": "Too Many Requests",
                        "limit_scope": "user",
                        "limit_window": "24h",
                        "remaining": 0,
                        "reset": T0 + 86400,
                        "retry_after": 30,
                    }
                ),
                owner=lease2.owner,
                fencing_token=lease2.fencing_token,
                now=self.clock,
            )
        like_rows = {
            int(r["window_seconds"]): r
            for r in self._buckets("like", profile_home=profile2)
        }
        self.assertGreaterEqual(int(like_rows[86400]["blocked_until"]), T0 + 30)
        self.assertAlmostEqual(float(like_rows[86400]["tokens"]), 0.0, places=3)
        self.assertEqual(int(like_rows[900]["blocked_until"]), 0)
        self.assertAlmostEqual(float(like_rows[900]["tokens"]), 49.0, places=3)

        # Documented 1s window matches no modeled bucket, so scope is unknown
        # and all endpoint buckets pause conservatively with no body reset.
        profile3 = self._new_profile()
        reservation3 = xbot_rate_limit.reserve(
            profile3, ACCT, APP, "tweet_read", now=self.clock
        )
        xbot_rate_limit.observe(
            profile3,
            reservation3.reservation_id,
            429,
            headers={},
            body=json.dumps(
                {
                    "title": "Too Many Requests",
                    "limit_scope": "user",
                    "limit_window": "1s",
                    "remaining": 0,
                    "reset": T0 + 900,
                    "retry_after": 30,
                }
            ),
            now=self.clock,
        )
        for row in self._buckets("tweet_read", profile_home=profile3):
            self.assertGreaterEqual(int(row["blocked_until"]), T0 + 30)
            self.assertEqual(int(row["reset_at"]), T0 + 900)


class MalformedSuccessJsonTest(RegressionBase):
    def test_malformed_2xx_json_on_post_is_typed_after_send_failure(self):
        self._oauth1_env()
        for label, body in (
            ("non-json", "<html>not json</html>"),
            ("missing-id", {"data": {}}),
        ):
            with self.subTest(case=label):
                profile = self._new_profile()
                os.environ["HERMES_HOME"] = profile
                fake = FakeTransport(
                    handler=lambda info: FakeResponse(200, body)
                )
                with self._patch_transport(fake):
                    with self.assertRaises(xbot_xapi.XApiError) as ctx:
                        xbot_xapi.request(
                            "POST",
                            "/tweets",
                            json_body={"text": "hello"},
                            profile_home=profile,
                            now=self.clock,
                        )
                exc = ctx.exception
                self.assertTrue(exc.after_send)
                self.assertEqual(exc.phase, "after_send")
                self.assertEqual(int(exc.status), 200)
                self.assertEqual(exc.action, "post")
                self.assertTrue(exc.mutating)
                self.assertEqual(len(fake.calls), 1)
                reservations = self._rows(
                    "x_rate_reservations", profile_home=profile
                )
                self.assertEqual(len(reservations), 1)
                self.assertEqual(
                    int(reservations[0]["observed_status"]), 200
                )
                self.assertEqual(reservations[0]["status"], "finished")


class ActivityRateLimitTest(RegressionBase):
    def test_activity_subscription_endpoint_reserves_and_429_pauses(self):
        self._oauth2_env()
        reset_at = int(time.time()) + 900
        fake = FakeTransport(
            handler=lambda info: FakeResponse(
                429,
                {"title": "Too Many Requests"},
                headers={
                    "Retry-After": "5",
                    "x-app-limit-remaining": "0",
                    "x-app-limit-reset": str(reset_at),
                },
            )
        )
        with self._patch_transport(fake):
            with self.assertRaises(xbot_activity.ActivityError):
                xbot_activity.list_subscriptions()
            with self.assertRaises(xbot_activity.ActivityError):
                xbot_activity.list_subscriptions()
        self.assertEqual(len(fake.calls), 1)
        reservations = self._rows("x_rate_reservations")
        self.assertEqual(len(reservations), 1)
        self.assertEqual(reservations[0]["endpoint_key"], "activity_subscriptions")
        self.assertEqual(int(reservations[0]["observed_status"]), 429)
        app_row = next(
            r
            for r in self._buckets("activity_subscriptions")
            if r["scope"] == "app" and int(r["window_seconds"]) == 900
        )
        self.assertEqual(int(app_row["capacity"]), 500)
        self.assertAlmostEqual(float(app_row["tokens"]), 0.0, places=3)
        self.assertGreaterEqual(int(app_row["reset_at"]), reset_at)
        self.assertGreaterEqual(int(app_row["blocked_until"]), reset_at)

    def test_webhook_management_guarded_app_only_429_pauses_without_bootstrap(self):
        os.environ.pop("XBOT_USER_ID", None)
        os.environ["XBOT_APP_BEARER_TOKEN"] = "app-token"
        reset_at = int(time.time()) + 900
        fake = FakeTransport(
            handler=lambda info: FakeResponse(
                429,
                {"title": "Too Many Requests"},
                headers={
                    "x-app-limit-remaining": "0",
                    "x-app-limit-reset": str(reset_at),
                },
            )
        )
        with self._patch_transport(fake):
            with self.assertRaises(xbot_activity.ActivityError):
                xbot_activity.register_webhook("https://example.com/hook")
            with self.assertRaises(xbot_activity.ActivityError):
                xbot_activity.register_webhook("https://example.com/hook")
        self.assertEqual(len(fake.calls), 1)
        self.assertIn("/webhooks", fake.calls[0]["url"])
        self.assertNotIn("/users/me", fake.calls[0]["url"])
        reservations = self._rows("x_rate_reservations")
        self.assertEqual(len(reservations), 1)
        self.assertEqual(reservations[0]["endpoint_key"], "webhook_management")
        app_row = next(
            r
            for r in self._buckets("webhook_management")
            if r["scope"] == "app" and int(r["window_seconds"]) == 900
        )
        self.assertEqual(int(app_row["capacity"]), 450)
        self.assertAlmostEqual(float(app_row["tokens"]), 0.0, places=3)
        self.assertGreaterEqual(int(app_row["reset_at"]), reset_at)
        self.assertGreaterEqual(int(app_row["blocked_until"]), reset_at)


class OAuthPrecheckTest(RegressionBase):
    def _expire_token(self, profile_home):
        self._oauth2_env(profile_home)
        path = os.environ["XBOT_TOKEN_FILE"]
        with open(path, "r", encoding="utf-8") as fh:
            tokens = json.load(fh)
        tokens["expires_at"] = 1
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(tokens, fh)

    def test_expired_oauth2_token_does_not_refresh_before_broken_store_or_lease(self):
        broken = self._new_profile()
        token_path = os.path.join(broken, "oauth2.json")
        with open(token_path, "w", encoding="utf-8") as fh:
            json.dump(
                {
                    "access_token": "tok-expired",
                    "refresh_token": "refresh-1",
                    "expires_at": 1,
                    "scope": "tweet.read tweet.write",
                },
                fh,
            )
        os.environ["XBOT_TOKEN_FILE"] = token_path
        os.environ["XBOT_CLIENT_ID"] = "client-id"
        os.environ["XBOT_CLIENT_SECRET"] = "client-secret"
        for key in (
            "XBOT_CONSUMER_KEY",
            "XBOT_CONSUMER_SECRET",
            "XBOT_ACCESS_TOKEN",
            "XBOT_ACCESS_SECRET",
            "XBOT_USER_ACCESS_TOKEN",
        ):
            os.environ.pop(key, None)
        state_dir = os.path.join(broken, "xbot")
        os.makedirs(state_dir, exist_ok=True)
        with open(os.path.join(state_dir, "xbot.sqlite3"), "wb") as fh:
            fh.write(b"not a sqlite database")
        fake = FakeTransport()
        with self._patch_transport(fake):
            with self.assertRaises(xbot_rate_limit.RateLimitError) as broken_exc:
                xbot_xapi.request(
                    "GET",
                    "/tweets/5",
                    profile_home=broken,
                    now=self.clock,
                )
        self.assertEqual(broken_exc.exception.kind, "store_unavailable")
        self.assertEqual(fake.calls, [])

        self._expire_token(self.profile)
        with xbot_rate_limit.writer_lease(
            self.profile, ACCT, "post", owner="holder", now=self.clock
        ):
            fake2 = FakeTransport()
            with self._patch_transport(fake2):
                with self.assertRaises(xbot_rate_limit.RateLimitError) as busy:
                    xbot_xapi.post_tweet("blocked", now=self.clock)
            self.assertEqual(busy.exception.kind, "writer_lease_busy")
            self.assertEqual(fake2.calls, [])

    def test_expired_oauth2_token_still_refreshes_after_guarded_401(self):
        profile = self._new_profile()
        self._expire_token(profile)
        tweet_statuses = deque([401, 200])
        token_calls = []

        def handler(info):
            if "/oauth2/token" in info["url"]:
                token_calls.append(info["url"])
                return FakeResponse(
                    200,
                    {
                        "access_token": "tok-refreshed",
                        "refresh_token": "refresh-2",
                        "expires_in": 7200,
                    },
                )
            if info["method"] == "POST" and "/tweets" in info["url"]:
                status = tweet_statuses.popleft() if tweet_statuses else 200
                if status == 401:
                    return FakeResponse(401, {"title": "Unauthorized"})
                return FakeResponse(200, {"data": {"id": "321", "text": "ok"}})
            return FakeResponse(200, {"data": {}})

        fake = FakeTransport(handler=handler)
        with self._patch_transport(fake):
            result = xbot_xapi.request(
                "POST",
                "/tweets",
                json_body={"text": "hello"},
                profile_home=profile,
                now=self.clock,
            )
        self.assertEqual(result["data"]["id"], "321")
        self.assertEqual(len(token_calls), 1)
        reservations = self._rows("x_rate_reservations", profile_home=profile)
        self.assertEqual(len(reservations), 2)
        self.assertEqual(
            {int(r["observed_status"]) for r in reservations}, {401, 200}
        )


class AutoLeaseRenewalTest(RegressionBase):
    def test_auto_lease_renews_across_oauth2_refresh_and_observe(self):
        self._oauth2_env()
        tweet_calls = 0

        def handler(info):
            nonlocal tweet_calls
            if "/oauth2/token" in info["url"]:
                self.clock.advance(100)
                return FakeResponse(
                    200,
                    {
                        "access_token": "tok-b",
                        "refresh_token": "refresh-2",
                        "expires_in": 7200,
                    },
                )
            if "/tweets" in info["url"]:
                tweet_calls += 1
                if tweet_calls == 1:
                    return FakeResponse(401, {"title": "Unauthorized"})
                self.clock.advance(20)
                return FakeResponse(200, {"data": {"id": "321", "text": "ok"}})
            return FakeResponse(200, {"data": {}})

        fake = FakeTransport(handler=handler)
        with self._patch_transport(fake):
            result = xbot_xapi.request(
                "POST",
                "/tweets",
                json_body={"text": "hello"},
                now=self.clock,
            )
        self.assertEqual(result["data"]["id"], "321")
        self.assertEqual(tweet_calls, 2)
        reservations = self._rows("x_rate_reservations")
        self.assertEqual(len(reservations), 2)
        self.assertEqual({int(r["observed_status"]) for r in reservations}, {401, 200})

    def test_external_lease_expired_before_send_aborts_without_http(self):
        self._oauth1_env()
        fake = FakeTransport()
        with self._patch_transport(fake):
            with self.assertRaises(xbot_rate_limit.RateLimitError) as ctx:
                xbot_xapi.request(
                    "POST",
                    "/tweets",
                    json_body={"text": "hello"},
                    owner="stale",
                    fencing_token=999,
                    now=self.clock,
                )
        self.assertEqual(ctx.exception.kind, "writer_lease_lost")
        self.assertFalse(ctx.exception.after_send)
        self.assertEqual(fake.calls, [])


class AdapterProfileScopeTest(RegressionBase):
    @unittest.skipIf(xbot_adapter is None, "Hermes gateway package unavailable")
    def test_compat_helper_binds_explicit_instance_profile(self):
        self._oauth1_env()
        env_profile = self.profile
        explicit = self._new_profile()
        fake = FakeTransport(
            handler=lambda info: FakeResponse(
                200,
                {
                    "data": {"id": "999", "author_id": "5", "text": "hi"},
                    "includes": {"users": [{"id": "5", "username": "alice"}]},
                },
            )
        )
        adapter = xbot_adapter.XbotAdapter.__new__(xbot_adapter.XbotAdapter)
        adapter._profile_home = explicit
        event = {
            "data": {
                "event_type": "post.mention.create",
                "payload": {"id": "999", "author_id": "5", "text": "hi"},
            },
            "includes": {"users": []},
        }
        norm = xbot_events.normalize_event(event)
        with self._patch_transport(fake):
            result = adapter._stream_mentions_data(event, norm, hydrate_refs=False)
        self.assertIsNotNone(result)
        self.assertTrue(self._buckets("tweet_read", profile_home=explicit))
        self.assertEqual(self._buckets("tweet_read", profile_home=env_profile), [])
        self.assertIsNone(xbot_rate_limit.current_profile_home())


class PresendReadClassifierTest(unittest.TestCase):
    def test_read_only_transient_error_and_reason_classification(self):
        transient_errors = [
            OSError(110, "Connection timed out"),
            OSError(104, "Connection reset by peer"),
            OSError(111, "Connection refused"),
            OSError(113, "No route to host"),
            TimeoutError("timed out"),
            xbot_xapi.XApiError(
                "refresh timeout error",
                status=401,
                error_type="refresh_network",
                phase="after_send",
                after_send=True,
                action="read",
                mutating=False,
            ),
            xbot_xapi.XApiError(
                "network error on GET /tweets/1: timed out",
                phase="after_send",
                after_send=True,
                action="read",
                mutating=False,
            ),
            xbot_xapi.XApiError("HTTP 503 on GET /tweets/1", status=503),
            xbot_xapi.XApiError("HTTP 408 on GET /tweets/1", status=408),
            xbot_xapi.XApiError("HTTP 429 on GET /tweets/1", status=429),
            xbot_rate_limit.RateLimitError("rate", kind="rate_limited"),
            xbot_rate_limit.RateLimitError("paused", kind="quota_paused"),
            xbot_rate_limit.RateLimitError("busy", kind="writer_lease_busy"),
            xbot_rate_limit.RateLimitError("store", kind="store_unavailable"),
            xbot_rate_limit.RateLimitError("lease", kind="writer_lease_lost"),
        ]
        for exc in transient_errors:
            with self.subTest(exc=exc):
                self.assertTrue(xbot_rate_limit.read_only_transient_error(exc))

        deterministic_errors = [
            PermissionError(13, "Permission denied"),
            FileNotFoundError(2, "No such file or directory"),
            OSError(13, "Permission denied"),
            xbot_xapi.XApiError(
                "refresh HTTP 401",
                status=401,
                error_type="refresh_auth",
                phase="after_send",
                after_send=True,
                action="read",
                mutating=False,
            ),
            xbot_xapi.XApiError("HTTP 404 on GET /tweets/1", status=404),
            xbot_xapi.XApiError("HTTP 403 on GET /tweets/1", status=403),
            xbot_xapi.XApiError("HTTP 401 on GET /tweets/1", status=401),
            xbot_xapi.XApiError("HTTP 400 on GET /tweets/1", status=400),
            xbot_xapi.XApiError("HTTP 422 on GET /tweets/1", status=422),
            xbot_xapi.XApiError("missing credentials: set OAuth 2.0"),
            xbot_xapi.XApiError("HTTP 404 on GET /tweets/1 Bearer secret"),
            xbot_rate_limit.RateLimitError("cap", kind="usage_capped"),
            xbot_rate_limit.RateLimitError("endpoint", kind="unclassified_endpoint"),
            RuntimeError("malformed payload"),
        ]
        for exc in deterministic_errors:
            with self.subTest(exc=exc):
                self.assertFalse(xbot_rate_limit.read_only_transient_error(exc))

        for reason in (
            "thread root 7 lookup failed: network error on GET /tweets/7: timed out",
            "thread root 7 lookup failed: X API bucket paused until retry-after",
            "thread root 7 lookup failed: HTTP 503 on GET /tweets/7",
            "X API writer_lease_busy",
            "X API quota_paused",
        ):
            with self.subTest(reason=reason):
                self.assertTrue(xbot_rate_limit.read_only_transient_reason(reason))
        for reason in (
            "thread root 7 lookup failed: HTTP 404 on GET /tweets/7",
            "not the operator",
            "self-thread",
            "owner-thread override invalid: mismatch",
            "missing credentials",
            "",
            "conversation root 7 is authored by @timeout, not the operator",
            "conversation root 7 is authored by @network, not the operator",
        ):
            with self.subTest(reason=reason):
                self.assertFalse(xbot_rate_limit.read_only_transient_reason(reason))

    def test_oauth_refresh_transport_preserves_transient_marker_before_401(self):
        refresh_net = xbot_xapi.XApiError(
            "refresh transport error",
            status=401,
            error_type="refresh_network",
            phase="after_send",
            after_send=True,
            action="read",
            mutating=False,
        )
        self.assertTrue(xbot_rate_limit.read_only_transient_error(refresh_net))
        self.assertTrue(xbot_rate_limit.transient_error_decision(refresh_net))
        if xbot_adapter is not None:
            self.assertTrue(xbot_adapter._is_transient_error(refresh_net))
        oauth_err = xbot_oauth2.OAuth2NetworkError("refresh timeout error")
        oauth_err.transient = True
        oauth_err.error_type = "refresh_timeout"
        self.assertTrue(xbot_rate_limit.read_only_transient_error(oauth_err))
        refresh_auth = xbot_xapi.XApiError(
            "refresh HTTP 401",
            status=401,
            error_type="refresh_auth",
            phase="after_send",
            after_send=True,
            action="read",
            mutating=False,
        )
        self.assertFalse(xbot_rate_limit.read_only_transient_error(refresh_auth))
        self.assertFalse(xbot_rate_limit.transient_error_decision(refresh_auth))

    def test_oserror_transient_narrowing_and_permission_deterministic(self):
        for exc in (
            TimeoutError("timed out"),
            ConnectionResetError(104, "reset"),
            ConnectionRefusedError(111, "refused"),
            OSError(110, "Connection timed out"),
            OSError(113, "No route to host"),
        ):
            with self.subTest(exc=exc):
                self.assertTrue(xbot_rate_limit.pre_send_deferrable(exc))
                self.assertTrue(xbot_rate_limit.read_only_transient_error(exc))
        for exc in (
            PermissionError(13, "Permission denied"),
            FileNotFoundError(2, "missing"),
            OSError(13, "Permission denied"),
            OSError(5, "I/O error"),
        ):
            with self.subTest(exc=exc):
                self.assertFalse(xbot_rate_limit.pre_send_deferrable(exc))
                self.assertFalse(xbot_rate_limit.read_only_transient_error(exc))


class OAuthRefreshTransportClassificationTest(RegressionBase):
    def test_read_401_refresh_timeout_keeps_refresh_network_marker(self):
        self._oauth2_env()
        token_path = os.environ["XBOT_TOKEN_FILE"]
        with open(token_path, "r", encoding="utf-8") as fh:
            tokens = json.load(fh)
        tokens["expires_at"] = 4102444800
        with open(token_path, "w", encoding="utf-8") as fh:
            json.dump(tokens, fh)

        def handler(info):
            if "/oauth2/token" in info["url"]:
                return TimeoutError("timed out")
            if "/tweets/5" in info["url"]:
                return FakeResponse(401, {"title": "Unauthorized"})
            return FakeResponse(200, {"data": {}})

        fake = FakeTransport(handler=handler)
        with self._patch_transport(fake):
            with self.assertRaises(xbot_xapi.XApiError) as ctx:
                xbot_xapi.request(
                    "GET",
                    "/tweets/5",
                    profile_home=self.profile,
                    now=self.clock,
                )
        err = ctx.exception
        self.assertEqual(err.error_type, "refresh_network")
        self.assertTrue(err.after_send)
        self.assertEqual(err.action, "read")
        self.assertTrue(xbot_rate_limit.read_only_transient_error(err))
        self.assertTrue(xbot_rate_limit.transient_error_decision(err))

    def test_refresh_server_error_remains_deterministic_refresh_auth(self):
        self._oauth2_env()
        token_path = os.environ["XBOT_TOKEN_FILE"]
        with open(token_path, "r", encoding="utf-8") as fh:
            tokens = json.load(fh)
        tokens["expires_at"] = 4102444800
        with open(token_path, "w", encoding="utf-8") as fh:
            json.dump(tokens, fh)

        def handler(info):
            if "/oauth2/token" in info["url"]:
                return FakeResponse(400, {"error": "invalid_grant"})
            if "/tweets/5" in info["url"]:
                return FakeResponse(401, {"title": "Unauthorized"})
            return FakeResponse(200, {"data": {}})

        fake = FakeTransport(handler=handler)
        with self._patch_transport(fake):
            with self.assertRaises(xbot_xapi.XApiError) as ctx:
                xbot_xapi.request(
                    "GET",
                    "/tweets/5",
                    profile_home=self.profile,
                    now=self.clock,
                )
        err = ctx.exception
        self.assertEqual(err.error_type, "refresh_auth")
        self.assertFalse(xbot_rate_limit.read_only_transient_error(err))
        self.assertFalse(xbot_rate_limit.transient_error_decision(err))


if __name__ == "__main__":
    unittest.main()
