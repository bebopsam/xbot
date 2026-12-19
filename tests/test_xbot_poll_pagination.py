"""Acceptance tests for #79: bounded mention pagination and identity binding."""
import asyncio
import contextlib
import io
import json
import os
import sys
import tempfile
import unittest
from unittest.mock import AsyncMock, patch
from urllib.error import URLError

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)
TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
if TESTS_DIR not in sys.path:
    sys.path.insert(0, TESTS_DIR)

import gateway_stub

gateway_stub.ensure_gateway_stub()

import adapter
import xbot_events
import xbot_ingress
import xbot_rate_limit
import xbot_settings
import xbot_store
import xbot_stream
import xbot_tools
import xbot_worker
import xbot_xapi


def _mention(tweet_id):
    return {
        "id": str(tweet_id),
        "author_id": "42",
        "conversation_id": str(tweet_id),
        "text": "@bot hi",
        "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
    }


def _page(ids, next_token=None):
    ids = list(ids)
    page = {
        "data": [_mention(tid) for tid in ids],
        "includes": {"users": [{"id": "42", "username": "alice"}]},
        "meta": {"result_count": len(ids)},
    }
    if next_token:
        page["meta"]["next_token"] = next_token
    return page


class PollPaginationTestBase(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self._env = patch.dict(
            os.environ,
            {
                "XBOT_STATE_DIR": self.td,
                "HERMES_HOME": self.td,
                "XBOT_DRY_RUN": "0",
                "XBOT_ALLOWLIST": "42",
                "XBOT_USER_ID": "999",
                "XBOT_BOT_USERNAME": "testbot",
                "XBOT_POLL_MAX_PAGES": "5",
                "XBOT_POLL_PAGE_SIZE": "10",
            },
            clear=False,
        )
        self._env.start()
        self.cfg = {
            "allowlist": ["42"],
            "max_run": 3,
            "max_day": 20,
            "max_user_day": 5,
            "dry_run": False,
            "allow_urls": False,
            "parent_depth": 0,
            "max_images": 0,
            "video_frames": 0,
            "reply_signature": "",
        }
        self.instance = adapter.XbotAdapter(
            adapter.PlatformConfig(), profile_home=self.td
        )

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def _store(self):
        return xbot_store.open_store(profile_home=self.td)

    def _queue(self):
        return self.instance._ingress_queue(self._store())

    def _fetch(self, mentions_side_effect) -> dict:
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(adapter, "check_requirements", return_value=True), patch.object(
            adapter.xbot_xapi, "get_mentions", side_effect=mentions_side_effect
        ):
            result = self.instance._fetch_and_ingest_poll_page()
        assert result is not None
        return result

    def _rows(self):
        with self._store().read() as conn:
            return [
                dict(row)
                for row in conn.execute(
                    "SELECT tweet_id, status FROM ingress_events ORDER BY tweet_id"
                ).fetchall()
            ]

    def _three_pages(self, fail_token=None):
        calls = []

        def fake(user_id, since_id=None, max_results=5, pagination_token=None):
            calls.append(
                {
                    "user_id": user_id,
                    "since_id": since_id,
                    "max_results": max_results,
                    "pagination_token": pagination_token,
                }
            )
            pages = {
                None: _page(range(1025, 1015, -1), next_token="t2"),
                "t2": _page(range(1015, 1005, -1), next_token="t3"),
                "t3": _page(range(1005, 1000, -1)),
            }
            if fail_token and pagination_token == fail_token:
                raise xbot_xapi.XApiError("page fetch boom", status=503)
            return pages[pagination_token]

        return fake, calls


class PollPaginationTest(PollPaginationTestBase):
    def test_mentions_query_supports_pagination_token(self):
        seen = {}

        def fake_request(method, path, query=None, json_body=None):
            seen.update(method=method, path=path, query=query)
            return {}

        with patch.object(xbot_xapi, "request", fake_request):
            xbot_xapi.get_mentions(
                "42", since_id="99", max_results=10, pagination_token="tok"
            )
        self.assertEqual(seen["path"], "/users/42/mentions")
        self.assertEqual(seen["query"]["since_id"], "99")
        self.assertEqual(seen["query"]["pagination_token"], "tok")
        self.assertEqual(seen["query"]["max_results"], 10)

    def test_25_mentions_across_three_pages_then_dedupe_second_poll(self):
        fake, calls = self._three_pages()
        first = self._fetch(fake)
        self.assertEqual(first["reason"], "ok")
        self.assertEqual(first["pages"], 3)
        self.assertEqual(first["enqueued"], 25)
        self.assertEqual(first["duplicate"], 0)
        self.assertEqual(first["max_id"], "1025")
        self.assertTrue(first["cursor_advanced"])
        self.assertEqual(self._queue().get_poll_cursor(), "1025")
        self.assertEqual(self._store().get_since_id(), "1025")
        self.assertEqual(len(self._rows()), 25)
        self.assertEqual(
            [call["pagination_token"] for call in calls], [None, "t2", "t3"]
        )
        self.assertTrue(all(call["max_results"] == 10 for call in calls))

        second = self._fetch(fake)
        self.assertEqual(second["reason"], "ok")
        self.assertEqual(second["enqueued"], 0)
        self.assertEqual(second["duplicate"], 25)
        self.assertEqual(self._queue().get_poll_cursor(), "1025")
        self.assertEqual(len(self._rows()), 25)

    def test_page2_failure_preserves_cursor_rows_and_resumes_without_skipping(self):
        queue = self._queue()
        queue.advance_poll_cursor("1000", bot_user_id="999")
        fake, _calls = self._three_pages(fail_token="t2")
        failed = self._fetch(fake)
        self.assertEqual(failed["reason"], "poll_page_error")
        self.assertEqual(failed["pages"], 1)
        self.assertEqual(failed["enqueued"], 10)
        self.assertFalse(failed["cursor_advanced"])
        self.assertEqual(queue.get_poll_cursor(), "1000")
        self.assertEqual(self._store().get_since_id(), "1000")
        continuation = queue.get_poll_continuation()
        assert continuation is not None
        self.assertEqual(continuation["pagination_token"], "t2")
        self.assertEqual(continuation["newest_id"], "1025")
        self.assertEqual(
            {row["tweet_id"] for row in self._rows()},
            {str(tid) for tid in range(1016, 1026)},
        )

        resumed_calls = []
        fake2, _ = self._three_pages()

        def resumed(user_id, since_id=None, max_results=5, pagination_token=None):
            resumed_calls.append(
                {"since_id": since_id, "pagination_token": pagination_token}
            )
            return fake2(
                user_id,
                since_id=since_id,
                max_results=max_results,
                pagination_token=pagination_token,
            )

        ok = self._fetch(resumed)
        self.assertEqual(ok["reason"], "ok")
        self.assertTrue(ok["cursor_advanced"])
        self.assertEqual(queue.get_poll_cursor(), "1025")
        self.assertEqual(
            resumed_calls[0],
            {"since_id": "1000", "pagination_token": "t2"},
        )
        self.assertEqual(
            {row["tweet_id"] for row in self._rows()},
            {str(tid) for tid in range(1001, 1026)},
        )
        self.assertIsNone(queue.get_poll_continuation())

    def test_repeated_pagination_token_stops_without_looping(self):
        queue = self._queue()
        queue.advance_poll_cursor("1000", bot_user_id="999")
        calls = []

        def fake(user_id, since_id=None, max_results=5, pagination_token=None):
            calls.append(pagination_token)
            if pagination_token == "loop":
                return _page([1010, 1009], next_token="loop")
            return _page([1020, 1011], next_token="loop")

        result = self._fetch(fake)
        self.assertEqual(result["reason"], "poll_repeated_pagination_token")
        self.assertEqual(calls, [None, "loop"])
        self.assertFalse(result["cursor_advanced"])
        self.assertEqual(queue.get_poll_cursor(), "1000")
        self.assertIsNone(queue.get_poll_continuation())
        self.assertEqual(len(self._rows()), 4)

    def test_page_cap_reports_overflow_and_doctor_surfaces_reason(self):
        queue = self._queue()
        queue.advance_poll_cursor("1000", bot_user_id="999")
        with patch.dict(
            os.environ, {"XBOT_POLL_MAX_PAGES": "2"}, clear=False
        ):
            fake, calls = self._three_pages()
            result = self._fetch(fake)
        self.assertEqual(result["reason"], "poll_page_cap_reached")
        self.assertEqual(result["pages"], 2)
        self.assertEqual(result["enqueued"], 20)
        self.assertFalse(result["cursor_advanced"])
        self.assertEqual(queue.get_poll_cursor(), "1000")
        continuation = queue.get_poll_continuation()
        assert continuation is not None
        self.assertEqual(continuation["pagination_token"], "t3")
        self.assertEqual([call["pagination_token"] for call in calls], [None, "t2"])

        with patch.dict(
            os.environ,
            {"XBOT_POLL_MAX_PAGES": "2", "XBOT_POLL_PAGE_SIZE": "10"},
            clear=False,
        ):
            doctor = json.loads(
                xbot_tools._tool_doctor(_settings={}, _profile_home=self.td)
            )
        self.assertEqual(doctor["poll"]["max_pages"], 2)
        self.assertEqual(doctor["poll"]["page_size"], 10)
        self.assertEqual(doctor["poll"]["last_reason"], "poll_page_cap_reached")
        self.assertTrue(doctor["poll"]["continuation_pending"])
        self.assertEqual(doctor["poll"]["since_id"], "1000")
        self.assertTrue(
            any("poll_page_cap_reached" in warning for warning in doctor["warnings"])
        )

    def test_identity_change_purges_queue_and_resets_cursor(self):
        queue = self._queue()
        queue.advance_poll_cursor("500", bot_user_id="999")
        queue.ingest_poll_page(_page([900]), source="poll", advance_cursor=False)
        self.assertEqual(len(self._rows()), 1)

        def fake(user_id, since_id=None, max_results=5, pagination_token=None):
            self.assertEqual(user_id, "1234")
            self.assertIsNone(since_id)
            return _page([2000])

        with patch.dict(os.environ, {"XBOT_USER_ID": "1234"}, clear=False):
            result = self._fetch(fake)
        self.assertEqual(result["reason"], "ok")
        self.assertTrue(result["cursor_advanced"])
        self.assertEqual(result["max_id"], "2000")
        self.assertEqual(queue.get_poll_bot_id(), "1234")
        self.assertEqual(queue.get_poll_cursor(), "2000")
        self.assertEqual(
            [row["tweet_id"] for row in self._rows()], ["2000"]
        )

    def test_connect_identity_change_purges_and_resets_when_available(self):
        queue = self._queue()
        queue.advance_poll_cursor("500", bot_user_id="999")
        queue.ingest_poll_page(_page([900]), source="poll", advance_cursor=False)
        with patch.dict(
            os.environ, {"XBOT_USER_ID": "1234"}, clear=False
        ), patch.object(adapter, "check_requirements", return_value=True), patch.object(
            self.instance, "_ensure_poll_task", return_value=None
        ), patch.object(
            self.instance, "_maybe_housekeep_media_cache", new=AsyncMock()
        ), patch.object(
            adapter.log, "warning"
        ) as warn:
            connected = asyncio.run(self.instance.connect())
        self.assertTrue(connected)
        self.assertEqual(queue.get_poll_bot_id(), "1234")
        self.assertIsNone(queue.get_poll_cursor())
        self.assertEqual(self._rows(), [])
        warn.assert_any_call(
            "xbot poll identity changed from %s to %s; purged %d pending row(s) and reset cursor",
            "999",
            "1234",
            1,
        )

    def test_identity_change_without_purge_refuses_startup(self):
        queue = self._queue()
        queue.advance_poll_cursor("500", bot_user_id="999")
        queue.ingest_poll_page(_page([900]), source="poll", advance_cursor=False)
        with patch.dict(
            os.environ, {"XBOT_USER_ID": "1234"}, clear=False
        ), patch.object(adapter, "check_requirements", return_value=True), patch.object(
            xbot_ingress.IngressQueue,
            "purge",
            side_effect=xbot_store.StoreError("busy"),
        ), self.assertLogs(
            "plugins.platforms.xbot.adapter", level="ERROR"
        ) as logs:
            connected = asyncio.run(self.instance.connect())
        self.assertFalse(connected)
        self.assertTrue(
            any("startup refused" in line for line in logs.output), logs.output
        )
        self.assertNotIn("900", " ".join(logs.output))
        self.assertEqual(queue.get_poll_cursor(), "500")
        self.assertEqual(queue.get_poll_bot_id(), "999")
        self.assertEqual([row["tweet_id"] for row in self._rows()], ["900"])

    def test_budget_or_rate_blocked_poll_does_not_advance_cursor(self):
        queue = self._queue()
        queue.advance_poll_cursor("1000", bot_user_id="999")
        for kind in ("usage_capped", "quota_paused", "rate_limited"):
            with self.subTest(kind=kind):
                with patch.object(
                    adapter.xbot_xapi,
                    "get_mentions",
                    side_effect=xbot_rate_limit.RateLimitError(
                        "blocked", kind=kind
                    ),
                ), patch.object(
                    adapter.xbot_worker, "load_config", return_value=self.cfg
                ), patch.object(
                    adapter, "check_requirements", return_value=True
                ):
                    result = self.instance._fetch_and_ingest_poll_page()
                assert result is not None
                self.assertEqual(result["reason"], "poll_page_error")
                self.assertFalse(result["cursor_advanced"])
                self.assertEqual(queue.get_poll_cursor(), "1000")
                self.assertEqual(self._rows(), [])

    def test_legacy_cursor_and_pending_row_without_bot_id_reset_on_bind(self):
        queue = self._queue()
        queue.ingest_poll_page(_page([900]), source="poll")
        self.assertEqual(queue.get_poll_cursor(), "900")
        self.assertIsNone(queue.get_poll_bot_id())
        self.assertEqual([row["tweet_id"] for row in self._rows()], ["900"])

        def fake(user_id, since_id=None, max_results=5, pagination_token=None):
            self.assertEqual(user_id, "1234")
            self.assertIsNone(since_id)
            return _page([2000])

        with patch.dict(os.environ, {"XBOT_USER_ID": "1234"}, clear=False):
            result = self._fetch(fake)
        self.assertEqual(result["reason"], "ok")
        self.assertTrue(result["cursor_advanced"])
        self.assertEqual(queue.get_poll_bot_id(), "1234")
        self.assertEqual(queue.get_poll_cursor(), "2000")
        self.assertEqual([row["tweet_id"] for row in self._rows()], ["2000"])

    def test_identity_purge_releases_queue_bound_claim_and_usage(self):
        queue = self._queue()
        queue.advance_poll_cursor("500", bot_user_id="999")
        queue.ingest_poll_page(
            _page([900]), source="poll", advance_cursor=False
        )
        claim = queue.claim_next("owner-1", lease_seconds=300)
        assert claim is not None
        store = self._store()
        claimed = store.claim_mention(
            "900",
            author="alice",
            author_id="42",
            event_uuid="",
            max_day=20,
            max_user_day=5,
            lease_queue_id=claim["queue_id"],
            lease_owner=claim["lease_owner"],
            lease_fencing_token=claim["fencing_token"],
        )
        self.assertTrue(claimed.ok)
        day = xbot_store.utc_day(store.now())
        self.assertEqual(store.usage_count("reply", "", day), 1)
        self.assertEqual(store.usage_count("reply", "42", day), 1)
        self.assertIsNotNone(store.get_reply_claim("900"))

        result = queue.ensure_poll_identity("1234")
        self.assertEqual(result["status"], "reset")
        purge_store = self._store()
        self.assertIsNone(purge_store.get_reply_claim("900"))
        self.assertEqual(purge_store.usage_count("reply", "", day), 0)
        self.assertEqual(purge_store.usage_count("reply", "42", day), 0)
        self.assertEqual(self._rows(), [])
        self.assertEqual(queue.get_poll_bot_id(), "1234")

    def test_meta_only_empty_page_accepted_and_clears_continuation(self):
        queue = self._queue()
        queue.advance_poll_cursor("1000", bot_user_id="999")
        queue.set_poll_continuation(
            "t2", since_id="1000", newest_id="", bot_user_id="999"
        )
        result = self._fetch(lambda *a, **kw: {"meta": {"result_count": 0}})
        self.assertEqual(result["reason"], "ok")
        self.assertFalse(result["cursor_advanced"])
        self.assertEqual(queue.get_poll_cursor(), "1000")
        self.assertIsNone(queue.get_poll_continuation())
        self.assertEqual(self._rows(), [])

        with patch.dict(
            os.environ, {"XBOT_USER_ID": "999", "XBOT_DRY_RUN": "0"}, clear=False
        ), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            xbot_worker.xbot_xapi,
            "get_mentions",
            return_value={"meta": {"result_count": 0}},
        ):
            report = xbot_worker.run_once(profile_home=self.td)
        self.assertEqual(report["poll_reason"], "ok")
        self.assertFalse(
            any("malformed" in error for error in report["errors"]),
            report["errors"],
        )

    def test_meta_only_page_with_next_token_continues_pagination(self):
        calls = []

        def fake(user_id, since_id=None, max_results=5, pagination_token=None):
            calls.append(pagination_token)
            if pagination_token is None:
                return {"meta": {"result_count": 0, "next_token": "t2"}}
            return _page([2000])

        result = self._fetch(fake)
        self.assertEqual(result["reason"], "ok")
        self.assertEqual(result["pages"], 2)
        self.assertEqual(result["enqueued"], 1)
        self.assertTrue(result["cursor_advanced"])
        self.assertEqual(calls, [None, "t2"])
        self.assertEqual(self._queue().get_poll_cursor(), "2000")

    def test_identity_reset_clears_stale_poll_reason_for_doctor(self):
        queue = self._queue()
        queue.advance_poll_cursor("500", bot_user_id="999")
        queue.record_poll_result("poll_page_cap_reached", pages=2)
        doctor = json.loads(
            xbot_tools._tool_doctor(_settings={}, _profile_home=self.td)
        )
        self.assertEqual(doctor["poll"]["last_reason"], "poll_page_cap_reached")
        self.assertTrue(
            any("poll_page_cap_reached" in w for w in doctor["warnings"])
        )
        queue.ensure_poll_identity("1234")
        doctor = json.loads(
            xbot_tools._tool_doctor(_settings={}, _profile_home=self.td)
        )
        self.assertEqual(doctor["poll"]["last_reason"], "")
        self.assertEqual(queue.get_poll_status(), {})
        self.assertFalse(
            any("poll_page_cap_reached" in w for w in doctor["warnings"])
        )

    def test_legacy_state_purge_failure_refuses_startup(self):
        queue = self._queue()
        queue.ingest_poll_page(_page([900]), source="poll")
        with patch.dict(
            os.environ, {"XBOT_USER_ID": "1234"}, clear=False
        ), patch.object(adapter, "check_requirements", return_value=True), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            xbot_ingress.IngressQueue,
            "purge",
            side_effect=xbot_store.StoreError("busy"),
        ), self.assertLogs(
            "plugins.platforms.xbot.adapter", level="ERROR"
        ):
            connected = asyncio.run(self.instance.connect())
        self.assertFalse(connected)
        self.assertEqual(queue.get_poll_cursor(), "900")
        self.assertIsNone(queue.get_poll_bot_id())
        self.assertEqual([row["tweet_id"] for row in self._rows()], ["900"])

    def test_dry_run_identity_mismatch_refuses_without_mutation(self):
        queue = self._queue()
        queue.advance_poll_cursor("500", bot_user_id="999")
        queue.ingest_poll_page(_page([900]), source="poll", advance_cursor=False)
        dry_cfg = dict(self.cfg, dry_run=True)
        with patch.dict(
            os.environ, {"XBOT_USER_ID": "1234"}, clear=False
        ), patch.object(adapter, "check_requirements", return_value=True), patch.object(
            adapter.xbot_worker, "load_config", return_value=dry_cfg
        ), self.assertLogs(
            "plugins.platforms.xbot.adapter", level="ERROR"
        ):
            connected = asyncio.run(self.instance.connect())
        self.assertFalse(connected)
        self.assertEqual(queue.get_poll_cursor(), "500")
        self.assertEqual(queue.get_poll_bot_id(), "999")
        self.assertEqual([row["tweet_id"] for row in self._rows()], ["900"])

    def test_invalid_bot_ids_fail_closed(self):
        queue = self._queue()
        for bad in ("abc", "1" * 33, "١٢٣", "not-a-bot"):
            with self.subTest(bad=bad):
                with self.assertRaises(xbot_ingress.PollIdentityError):
                    queue.ensure_poll_identity(bad)
                with patch.dict(
                    os.environ, {"XBOT_USER_ID": bad}, clear=False
                ), patch.object(
                    adapter, "check_requirements", return_value=True
                ), patch.object(
                    adapter.xbot_worker, "load_config", return_value=self.cfg
                ), self.assertLogs(
                    "plugins.platforms.xbot.adapter", level="ERROR"
                ):
                    self.assertFalse(asyncio.run(self.instance.connect()))
        self.assertIsNone(queue.get_poll_bot_id())

    def test_malformed_or_error_page2_never_advances_cursor(self):
        cases = (
            ("empty_object", {}),
            ("errors", {"errors": [{"title": "boom"}]}),
            ("missing_meta", {"data": [_mention(1001)]}),
            ("non_dict_meta", {"data": [_mention(1001)], "meta": "bad"}),
            (
                "next_token_bool",
                {"data": [_mention(1001)], "meta": {"next_token": True}},
            ),
            (
                "next_token_float",
                {"data": [_mention(1001)], "meta": {"next_token": 1.5}},
            ),
            (
                "next_token_list",
                {"data": [_mention(1001)], "meta": {"next_token": ["t3"]}},
            ),
            (
                "next_token_dict",
                {"data": [_mention(1001)], "meta": {"next_token": {"t": "3"}}},
            ),
        )
        for name, bad_page in cases:
            with self.subTest(case=name):
                self.tearDown()
                self.setUp()
                queue = self._queue()
                queue.advance_poll_cursor("1000", bot_user_id="999")
                page2 = bad_page

                def fake(
                    user_id,
                    since_id=None,
                    max_results=5,
                    pagination_token=None,
                    _page2=page2,
                ):
                    if pagination_token is None:
                        return _page(range(1025, 1015, -1), next_token="t2")
                    return _page2

                result = self._fetch(fake)
                self.assertEqual(result["reason"], "poll_page_error")
                self.assertFalse(result["cursor_advanced"])
                self.assertEqual(queue.get_poll_cursor(), "1000")
                self.assertEqual(len(self._rows()), 10)
                continuation = queue.get_poll_continuation()
                assert continuation is not None
                self.assertEqual(continuation["pagination_token"], "t2")

    def test_page0_missing_meta_is_rejected_without_cursor_advance(self):
        queue = self._queue()
        queue.advance_poll_cursor("1000", bot_user_id="999")
        result = self._fetch(lambda *a, **kw: {"data": [_mention(2000)]})
        self.assertEqual(result["reason"], "poll_page_error")
        self.assertFalse(result["cursor_advanced"])
        self.assertEqual(queue.get_poll_cursor(), "1000")
        self.assertEqual(self._rows(), [])

    def test_auto_mode_invalid_configured_id_refuses_connect(self):
        with patch.dict(
            os.environ,
            {"XBOT_USER_ID": "abc", "XBOT_TRIGGER_MODE": "auto"},
            clear=False,
        ), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), self.assertLogs(
            "plugins.platforms.xbot.adapter", level="ERROR"
        ) as logs:
            connected = asyncio.run(self.instance.connect())
        self.assertFalse(connected)
        self.assertTrue(
            any("invalid_bot_identity" in line for line in logs.output),
            logs.output,
        )

    def test_malformed_page_on_continuation_resume_keeps_cursor(self):
        queue = self._queue()
        queue.advance_poll_cursor("1000", bot_user_id="999")
        queue.set_poll_continuation(
            "t2", since_id="1000", newest_id="1020", bot_user_id="999"
        )
        result = self._fetch(lambda *a, **kw: {})
        self.assertEqual(result["reason"], "poll_page_error")
        self.assertFalse(result["cursor_advanced"])
        self.assertEqual(queue.get_poll_cursor(), "1000")
        continuation = queue.get_poll_continuation()
        assert continuation is not None
        self.assertEqual(continuation["pagination_token"], "t2")

    def test_overlong_pagination_tokens_are_rejected_not_truncated(self):
        with patch.object(
            xbot_xapi, "request", side_effect=AssertionError("no request")
        ), self.assertRaises(xbot_xapi.XApiError):
            xbot_xapi.get_mentions("42", pagination_token="x" * 513)
        summary = xbot_xapi.fetch_mentions_paginated(
            "42", pagination_token="x" * 513
        )
        self.assertEqual(summary["reason"], "poll_malformed_pagination_token")
        self.assertFalse(summary["complete"])
        queue = self._queue()
        with self.assertRaises(ValueError):
            queue.set_poll_continuation("x" * 513, since_id="1")
        self.assertIsNone(queue.get_poll_continuation())

        def fake(user_id, since_id=None, max_results=5, pagination_token=None):
            return _page([1020, 1011], next_token="x" * 513)

        result = self._fetch(fake)
        self.assertEqual(result["reason"], "poll_malformed_pagination_token")
        self.assertFalse(result["cursor_advanced"])
        self.assertIsNone(self._queue().get_poll_cursor())
        self.assertIsNone(self._queue().get_poll_continuation())
        self.assertEqual(len(self._rows()), 2)

        with patch.object(
            adapter.xbot_xapi,
            "get_mentions",
            side_effect=AssertionError("no request"),
        ):
            out = xbot_tools._tool_mentions(
                {"pagination_token": "x" * 513}
            )
        self.assertIn("pagination_token_too_long", out)

    def test_doctor_tolerates_malformed_persisted_poll_result(self):
        store = self._store()
        with store.transaction() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO state_kv(profile_id, key, value, updated_at)"
                " VALUES(?,?,?,?)",
                (
                    store.profile_id,
                    xbot_ingress.POLL_LAST_RESULT_KEY,
                    "{not-json",
                    1,
                ),
            )
        doctor = json.loads(
            xbot_tools._tool_doctor(_settings={}, _profile_home=self.td)
        )
        self.assertEqual(doctor["poll"]["last_reason"], "")
        self.assertEqual(doctor["poll"]["last_pages"], 0)

        with store.transaction() as conn:
            conn.execute(
                "UPDATE state_kv SET value=? WHERE profile_id=? AND key=?",
                (
                    json.dumps(
                        {
                            "reason": "r" * 1000,
                            "pages": "bad",
                            "cursor_advanced": "not-bool",
                            "enqueued": [],
                            "duplicate": {},
                            "rejected": "nan",
                        }
                    ),
                    store.profile_id,
                    xbot_ingress.POLL_LAST_RESULT_KEY,
                ),
            )
        doctor = json.loads(
            xbot_tools._tool_doctor(_settings={}, _profile_home=self.td)
        )
        self.assertLessEqual(len(doctor["poll"]["last_reason"]), 64)
        self.assertEqual(doctor["poll"]["last_pages"], 0)
        self.assertFalse(doctor["poll"]["last_cursor_advanced"])
        self.assertEqual(doctor["poll"]["last_enqueued"], 0)
        self.assertEqual(doctor["poll"]["last_duplicate"], 0)
        self.assertEqual(doctor["poll"]["last_rejected"], 0)

    def test_standalone_stream_enforces_identity_before_queue_drain(self):
        queue = self._queue()
        queue.advance_poll_cursor("500", bot_user_id="999")
        queue.ingest_poll_page(_page([900]), source="poll", advance_cursor=False)
        with patch.dict(
            os.environ, {"XBOT_USER_ID": "1234"}, clear=False
        ), patch.object(
            xbot_stream, "_access_token", return_value="app-token"
        ), patch.object(
            xbot_stream, "urlopen", side_effect=URLError("boom")
        ), patch.object(xbot_stream.time, "sleep"):
            result = xbot_stream.run()
        self.assertEqual(result["stopped"], "backoff_exceeded")
        q2 = self._queue()
        self.assertEqual(q2.get_poll_bot_id(), "1234")
        self.assertIsNone(q2.get_poll_cursor())
        self.assertEqual(self._rows(), [])

    def test_standalone_stream_unset_id_resolves_whoami_and_purges(self):
        queue = self._queue()
        queue.advance_poll_cursor("500", bot_user_id="999")
        queue.ingest_poll_page(_page([900]), source="poll", advance_cursor=False)
        with patch.dict(
            os.environ, {"XBOT_USER_ID": ""}, clear=False
        ), patch.object(
            xbot_stream.xbot_xapi,
            "whoami",
            return_value={"data": {"id": "1234"}},
        ), patch.object(
            xbot_stream, "_access_token", return_value="app-token"
        ), patch.object(
            xbot_stream, "urlopen", side_effect=URLError("boom")
        ), patch.object(xbot_stream.time, "sleep"):
            result = xbot_stream.run()
        self.assertEqual(result["stopped"], "backoff_exceeded")
        q2 = self._queue()
        self.assertEqual(q2.get_poll_bot_id(), "1234")
        self.assertIsNone(q2.get_poll_cursor())
        self.assertEqual(self._rows(), [])

    def test_standalone_stream_refuses_unresolved_identity_with_state(self):
        queue = self._queue()
        queue.advance_poll_cursor("500", bot_user_id="999")
        queue.ingest_poll_page(_page([900]), source="poll", advance_cursor=False)
        err = io.StringIO()
        with patch.dict(
            os.environ, {"XBOT_USER_ID": ""}, clear=False
        ), patch.object(
            xbot_stream.xbot_xapi,
            "whoami",
            side_effect=xbot_xapi.XApiError("no credentials"),
        ), patch.object(
            xbot_stream, "_access_token", return_value="app-token"
        ), patch.object(
            xbot_stream, "urlopen", side_effect=AssertionError("no stream")
        ), contextlib.redirect_stderr(err):
            result = xbot_stream.run()
        self.assertEqual(result["stopped"], "identity_refused")
        self.assertIn("identity_resolution_failed", err.getvalue())
        self.assertEqual(queue.get_poll_bot_id(), "999")
        self.assertEqual(queue.get_poll_cursor(), "500")
        self.assertEqual([row["tweet_id"] for row in self._rows()], ["900"])

    def test_env_unset_adapter_stream_startup_resolves_and_purges(self):
        queue = self._queue()
        queue.advance_poll_cursor("500", bot_user_id="999")
        queue.ingest_poll_page(_page([900]), source="poll", advance_cursor=False)

        async def fake_loop():
            await asyncio.Event().wait()

        with patch.dict(
            os.environ,
            {"XBOT_USER_ID": "", "XBOT_TRIGGER_MODE": "stream"},
            clear=False,
        ), patch.object(
            adapter.xbot_xapi,
            "whoami",
            return_value={"data": {"id": "1234"}},
        ), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter.xbot_oauth2, "has_user_token", return_value=True
        ), patch.object(
            adapter.xbot_oauth2, "has_app_bearer_token", return_value=True
        ), patch.object(
            self.instance, "_stream_loop", side_effect=fake_loop
        ):
            async def go():
                connected = await self.instance.connect()
                await self.instance.disconnect()
                return connected

            connected = asyncio.run(go())
        self.assertTrue(connected)
        self.assertEqual(queue.get_poll_bot_id(), "1234")
        self.assertIsNone(queue.get_poll_cursor())
        self.assertEqual(self._rows(), [])

    def test_env_unset_adapter_stream_startup_refuses_state_without_whoami(self):
        queue = self._queue()
        queue.advance_poll_cursor("500", bot_user_id="999")
        queue.ingest_poll_page(_page([900]), source="poll", advance_cursor=False)
        with patch.dict(
            os.environ,
            {"XBOT_USER_ID": "", "XBOT_TRIGGER_MODE": "stream"},
            clear=False,
        ), patch.object(
            adapter.xbot_xapi,
            "whoami",
            side_effect=xbot_xapi.XApiError("no credentials"),
        ), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), self.assertLogs(
            "plugins.platforms.xbot.adapter", level="ERROR"
        ):
            connected = asyncio.run(self.instance.connect())
        self.assertFalse(connected)
        self.assertEqual(queue.get_poll_bot_id(), "999")
        self.assertEqual(queue.get_poll_cursor(), "500")
        self.assertEqual([row["tweet_id"] for row in self._rows()], ["900"])

    def test_worker_run_once_enforces_identity_before_cursor_read(self):
        queue = self._queue()
        queue.ingest_poll_page(_page([900]), source="poll")
        self.assertIsNone(queue.get_poll_bot_id())
        with patch.dict(
            os.environ, {"XBOT_USER_ID": "1234", "XBOT_DRY_RUN": "0"}, clear=False
        ), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            xbot_worker.xbot_xapi,
            "get_mentions",
            return_value={"data": [], "meta": {"result_count": 0}},
        ) as mentions:
            report = xbot_worker.run_once(profile_home=self.td)
        self.assertEqual(report["poll_reason"], "ok")
        self.assertIsNone(mentions.call_args.kwargs.get("since_id"))
        q2 = self._queue()
        self.assertEqual(q2.get_poll_bot_id(), "1234")
        self.assertIsNone(q2.get_poll_cursor())
        self.assertEqual(self._rows(), [])

    def test_worker_run_once_refuses_identity_purge_failure(self):
        queue = self._queue()
        queue.ingest_poll_page(_page([900]), source="poll")
        with patch.dict(
            os.environ, {"XBOT_USER_ID": "1234", "XBOT_DRY_RUN": "0"}, clear=False
        ), patch.object(
            xbot_ingress.IngressQueue,
            "purge",
            side_effect=xbot_store.StoreError("busy"),
        ), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            xbot_worker.xbot_xapi,
            "get_mentions",
            side_effect=AssertionError("no fetch"),
        ):
            report = xbot_worker.run_once(profile_home=self.td)
        self.assertEqual(report["poll_identity_refused"], "identity_purge_unavailable")
        self.assertTrue(any("poll identity" in e for e in report["errors"]))
        self.assertEqual(queue.get_poll_cursor(), "900")
        self.assertIsNone(queue.get_poll_bot_id())
        self.assertEqual([row["tweet_id"] for row in self._rows()], ["900"])

    def test_worker_run_once_bounds_processed_mentions_to_max_run(self):
        cfg = dict(self.cfg, max_run=2, allowlist=["42"])
        data = {
            "data": [
                _mention(tid) for tid in range(10, 0, -1)
            ],
            "includes": {"users": [{"id": "42", "username": "stranger"}]},
            "meta": {"result_count": 10},
        }
        with patch.object(
            xbot_worker, "load_config", return_value=cfg
        ), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            xbot_worker.xbot_xapi, "get_mentions", return_value=data
        ), patch.object(
            xbot_worker, "owner_thread_check", return_value=(False, "")
        ), patch.object(
            xbot_worker.xbot_approval, "submit_reply_request"
        ) as submit:
            report = xbot_worker.run_once(profile_home=self.td)
        self.assertEqual(report["processed"], 2)
        self.assertEqual(submit.call_count, 2)
        queue = self._queue()
        self.assertEqual(queue.get_poll_cursor(), "2")
        self.assertEqual(self._store().get_since_id(), "2")

    def test_worker_run_once_uses_continuation_and_queue_bound_cursor(self):
        cfg = dict(self.cfg, max_run=2, allowlist=[])
        calls = []

        def fake(user_id, since_id=None, max_results=5, pagination_token=None):
            calls.append((since_id, pagination_token))
            lower = int(since_id or 0)
            ids = [tid for tid in range(12, 0, -1) if tid > lower]
            offset = int(pagination_token.split(":")[1]) if pagination_token else 0
            chunk = ids[offset : offset + max_results]
            meta: dict = {"result_count": len(chunk)}
            next_offset = offset + max_results
            if next_offset < len(ids):
                meta["next_token"] = f"off:{next_offset}"
            return {
                "data": [_mention(tid) for tid in chunk],
                "includes": {"users": [{"id": "42", "username": "alice"}]},
                "meta": meta,
            }

        with patch.dict(
            os.environ,
            {
                "XBOT_DRY_RUN": "0",
                "XBOT_POLL_PAGE_SIZE": "5",
                "XBOT_POLL_MAX_PAGES": "2",
            },
            clear=False,
        ), patch.object(
            xbot_worker, "load_config", return_value=cfg
        ), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            xbot_worker.xbot_xapi, "get_mentions", side_effect=fake
        ):
            first = xbot_worker.run_once(profile_home=self.td)
            queue = self._queue()
            self.assertEqual(first["processed"], 2)
            self.assertEqual(first["poll_reason"], "poll_page_cap_reached")
            self.assertEqual(calls, [(None, None), (None, "off:5")])
            self.assertIsNone(queue.get_poll_cursor())
            continuation = queue.get_poll_continuation()
            assert continuation is not None
            self.assertEqual(continuation["pagination_token"], "off:10")
            self.assertEqual(continuation["newest_id"], "4")

            second = xbot_worker.run_once(profile_home=self.td)
            self.assertEqual(second["processed"], 2)
            self.assertEqual(second["poll_reason"], "ok")
            calls_after_second = calls[2:]
            self.assertEqual(
                calls_after_second, [(None, "off:10")]
            )
            self.assertEqual(queue.get_poll_cursor(), "2")
            self.assertEqual(self._store().get_since_id(), "2")
            self.assertIsNone(queue.get_poll_continuation())

            third = xbot_worker.run_once(profile_home=self.td)
            self.assertEqual(third["processed"], 2)
            self.assertEqual(queue.get_poll_cursor(), "4")
            self.assertEqual(self._store().get_since_id(), "4")

    def test_worker_max_run_partial_continuation_does_not_skip_older_mentions(self):
        cfg = dict(self.cfg, max_run=2, allowlist=[])

        def fake(user_id, since_id=None, max_results=5, pagination_token=None):
            lower = int(since_id or 0)
            ids = [tid for tid in range(15, 0, -1) if tid > lower]
            offset = int(pagination_token.split(":")[1]) if pagination_token else 0
            chunk = ids[offset : offset + max_results]
            meta: dict = {"result_count": len(chunk)}
            next_offset = offset + max_results
            if next_offset < len(ids):
                meta["next_token"] = f"off:{next_offset}"
            return {
                "data": [_mention(tid) for tid in chunk],
                "includes": {"users": [{"id": "42", "username": "alice"}]},
                "meta": meta,
            }

        with patch.dict(
            os.environ,
            {
                "XBOT_DRY_RUN": "0",
                "XBOT_POLL_PAGE_SIZE": "5",
                "XBOT_POLL_MAX_PAGES": "2",
            },
            clear=False,
        ), patch.object(
            xbot_worker, "load_config", return_value=cfg
        ), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            xbot_worker.xbot_xapi, "get_mentions", side_effect=fake
        ):
            first = xbot_worker.run_once(profile_home=self.td)
            queue = self._queue()
            self.assertEqual(first["processed"], 2)
            first_cont = queue.get_poll_continuation()
            assert first_cont is not None
            self.assertEqual(first_cont["newest_id"], "7")
            self.assertIsNone(queue.get_poll_cursor())

            second = xbot_worker.run_once(profile_home=self.td)
            self.assertEqual(second["processed"], 2)
            self.assertEqual(queue.get_poll_cursor(), "2")
            self.assertEqual(self._store().get_since_id(), "2")
            self.assertIsNone(queue.get_poll_continuation())

            with patch.dict(
                os.environ, {"XBOT_POLL_MAX_PAGES": "5"}, clear=False
            ):
                third = xbot_worker.run_once(profile_home=self.td)
            self.assertEqual(third["processed"], 2)
            self.assertEqual(queue.get_poll_cursor(), "4")
            self.assertEqual(self._store().get_since_id(), "4")

    def test_worker_page2_error_resume_does_not_skip_older_mentions(self):
        cfg = dict(self.cfg, max_run=3, allowlist=[])
        failed = {"page2": False}

        def fake(user_id, since_id=None, max_results=5, pagination_token=None):
            lower = int(since_id or 0)
            ids = [tid for tid in range(10, 0, -1) if tid > lower]
            offset = int(pagination_token.split(":")[1]) if pagination_token else 0
            if pagination_token == "off:5" and not failed["page2"]:
                failed["page2"] = True
                raise xbot_xapi.XApiError("page fetch boom", status=503)
            chunk = ids[offset : offset + max_results]
            meta: dict = {"result_count": len(chunk)}
            next_offset = offset + max_results
            if next_offset < len(ids):
                meta["next_token"] = f"off:{next_offset}"
            return {
                "data": [_mention(tid) for tid in chunk],
                "includes": {"users": [{"id": "42", "username": "alice"}]},
                "meta": meta,
            }

        with patch.dict(
            os.environ,
            {
                "XBOT_DRY_RUN": "0",
                "XBOT_POLL_PAGE_SIZE": "5",
                "XBOT_POLL_MAX_PAGES": "2",
            },
            clear=False,
        ), patch.object(
            xbot_worker, "load_config", return_value=cfg
        ), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            xbot_worker.xbot_xapi, "get_mentions", side_effect=fake
        ):
            first = xbot_worker.run_once(profile_home=self.td)
            queue = self._queue()
            self.assertEqual(first["processed"], 3)
            self.assertEqual(first["poll_reason"], "poll_page_error")
            first_cont = queue.get_poll_continuation()
            assert first_cont is not None
            self.assertEqual(first_cont["pagination_token"], "off:5")
            self.assertEqual(first_cont["newest_id"], "8")
            self.assertIsNone(queue.get_poll_cursor())

            second = xbot_worker.run_once(profile_home=self.td)
            self.assertEqual(second["processed"], 3)
            self.assertEqual(second["poll_reason"], "ok")
            self.assertEqual(queue.get_poll_cursor(), "3")
            self.assertEqual(self._store().get_since_id(), "3")
            self.assertIsNone(queue.get_poll_continuation())

            third = xbot_worker.run_once(profile_home=self.td)
            self.assertEqual(third["processed"], 3)
            self.assertEqual(queue.get_poll_cursor(), "6")
            self.assertEqual(self._store().get_since_id(), "6")

    def test_stream_main_identity_refused_exits_nonzero(self):
        out = io.StringIO()
        with patch.object(
            xbot_stream,
            "run",
            return_value={
                "seen": 0,
                "handled": 0,
                "stopped": "identity_refused",
                "reason": "identity_resolution_failed",
            },
        ), contextlib.redirect_stdout(out):
            rc = xbot_stream.main([])
        self.assertEqual(rc, 1)

    def test_doctor_surfaces_invalid_identity_startup_refusal(self):
        for bad in ("abc", "1" * 33, "١٢٣"):
            for trigger_mode in ("poll", "auto"):
                with self.subTest(bad=bad, trigger=trigger_mode):
                    with patch.dict(
                        os.environ,
                        {
                            "XBOT_TRIGGER_MODE": trigger_mode,
                            "XBOT_USER_ID": bad,
                            "XBOT_DRY_RUN": "0",
                        },
                        clear=False,
                    ), patch.object(
                        xbot_tools.xbot_worker,
                        "load_config",
                        return_value=self.cfg,
                    ), patch.object(
                        xbot_tools.xbot_oauth2,
                        "has_user_token",
                        return_value=True,
                    ), patch.object(
                        xbot_tools.xbot_oauth2,
                        "has_app_bearer_token",
                        return_value=True,
                    ), patch.object(
                        xbot_tools.xbot_xapi,
                        "credentials_present",
                        return_value=True,
                    ):
                        info = json.loads(
                            xbot_tools._tool_doctor(
                                _settings={}, _profile_home=self.td
                            )
                        )
                    self.assertEqual(info["trigger_mode_effective"], "refused")
                    self.assertEqual(
                        info["trigger_mode_fallback_reason"],
                        "invalid_bot_identity",
                    )
                    self.assertTrue(info["startup_refused"])
                    self.assertEqual(
                        info["startup_refusal_reason"], "invalid_bot_identity"
                    )
                    self.assertTrue(
                        any(
                            "invalid_bot_identity" in warning
                            for warning in info["warnings"]
                        )
                    )

    def test_poll_config_clamps_page_cap_and_page_size(self):
        with patch.dict(
            os.environ,
            {"XBOT_POLL_MAX_PAGES": "99", "XBOT_POLL_PAGE_SIZE": "1"},
            clear=False,
        ):
            cfg = xbot_settings.PluginConfig(
                settings={}, profile_home=self.td
            ).poll_cfg()
        self.assertEqual(cfg, {"max_pages": 10, "page_size": 5})
        with patch.dict(
            os.environ,
            {"XBOT_POLL_MAX_PAGES": "0", "XBOT_POLL_PAGE_SIZE": "999"},
            clear=False,
        ):
            cfg = xbot_settings.PluginConfig(
                settings={}, profile_home=self.td
            ).poll_cfg()
        self.assertEqual(cfg, {"max_pages": 1, "page_size": 100})


class StreamParseStreakTest(unittest.TestCase):
    def _malformed(self, raw_text="SECRET-RAW-STREAM-CONTENT"):
        return json.dumps(
            {
                "event_type": "post.mention.create",
                "payload": raw_text,
                "secret_key": raw_text,
            }
        )

    def _valid(self):
        return json.dumps(
            {
                "data": {
                    "event_type": "post.mention.create",
                    "event_uuid": "evt-valid",
                    "payload": {
                        "id": "111",
                        "author_id": "42",
                        "text": "@bot hi",
                        "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                    },
                    "includes": {"users": [{"id": "42", "username": "alice"}]},
                }
            }
        )

    def test_three_malformed_events_warn_once_without_raw_content_then_reset(self):
        lines = [
            self._malformed(),
            self._malformed(),
            self._malformed(),
            self._valid(),
            self._malformed(),
            self._malformed(),
            self._malformed(),
        ]
        with self.assertLogs(
            "plugins.platforms.xbot.events", level="WARNING"
        ) as captured:
            list(xbot_events.iter_stream_events(lines))
        warnings = [
            line for line in captured.output if "malformed event streak=3" in line
        ]
        self.assertEqual(len(warnings), 2, captured.output)
        for line in warnings:
            self.assertIn("post.mention.create", line)
            self.assertIn("event_type,payload,secret_key", line)
            self.assertNotIn("SECRET-RAW-STREAM-CONTENT", line)

    def test_malformed_warning_bounds_type_and_key_summary(self):
        long_type = "t" * 150
        long_key = "k" * 100
        event = {"event_type": long_type, "payload": "secret"}
        for index in range(25):
            event[f"{long_key}_{index:02d}"] = "secret"
        lines = [json.dumps(event)] * 3
        with self.assertLogs(
            "plugins.platforms.xbot.events", level="WARNING"
        ) as captured:
            list(xbot_events.iter_stream_events(lines))
        line = captured.output[0]
        self.assertNotIn("t" * 97, line)
        self.assertIn("t" * 96, line)
        self.assertNotIn("k" * 65, line)
        self.assertNotIn("k" * 64 + "_", line)
        self.assertNotIn("secret", line)


if __name__ == "__main__":
    unittest.main()
