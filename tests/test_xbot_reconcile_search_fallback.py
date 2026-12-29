"""Regression tests for search-recent reconciliation fallback when mentions timeline is stale."""
import os
import sys
import tempfile
import unittest
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)
TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
if TESTS_DIR not in sys.path:
    sys.path.insert(0, TESTS_DIR)

import gateway_stub

gateway_stub.ensure_gateway_stub()

import adapter
import xbot_store
import xbot_xapi


def _mention(tweet_id, author_id="42", text="@testbot hi"):
    return {
        "id": str(tweet_id),
        "author_id": str(author_id),
        "conversation_id": str(tweet_id),
        "text": text,
    }


def _page(ids, author_id="42", username="alice"):
    mentions = [_mention(tid, author_id=author_id) for tid in ids]
    return {
        "data": mentions,
        "includes": {"users": [{"id": str(author_id), "username": username}]},
        "meta": {"result_count": len(mentions)},
    }


def _summary(page, *, max_id, complete=True, reason="", error=None):
    return {
        "pages": [page],
        "page_count": 1,
        "max_id": str(max_id) if max_id is not None else None,
        "complete": complete,
        "reason": reason,
        "error": error,
        "failed_token": None,
        "next_token": None,
    }


def _snowflake_at_ms(timestamp_ms):
    return (int(timestamp_ms) - xbot_xapi.X_SNOWFLAKE_EPOCH_MS) << 22


class ReconcileSearchFallbackTest(unittest.TestCase):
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

    def _fetch(self, normal_page, search_summary):
        def _search_fallback(*args, **kwargs):
            on_page = kwargs.get("on_page")
            if callable(on_page):
                for page in search_summary.get("pages") or []:
                    on_page(page)
            return search_summary

        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(
            adapter.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            adapter.xbot_xapi, "get_mentions", return_value=normal_page
        ), patch.object(
            adapter.xbot_xapi,
            "fetch_search_recent_mentions_paginated",
            side_effect=_search_fallback,
        ) as search_mock:
            result = self.instance._fetch_and_ingest_poll_page()
        self.assertIsNotNone(result)
        return result, search_mock

    def _rows(self):
        store = xbot_store.open_store(profile_home=self.td)
        with store.read() as conn:
            return [
                dict(row)
                for row in conn.execute(
                    "SELECT tweet_id, status, source FROM ingress_events ORDER BY tweet_id"
                ).fetchall()
            ]

    def test_empty_stale_mentions_falls_back_to_recent_search_and_ingests(self):
        result, search_mock = self._fetch(
            {"data": [], "meta": {"result_count": 0}},
            _summary(_page(["2002"]), max_id="2002"),
        )
        self.assertTrue(result["search_fallback"])
        self.assertEqual(result["enqueued"], 1)
        self.assertEqual(result["max_id"], "2002")
        self.assertEqual(result["reason"], "ok")
        self.assertTrue(result["cursor_advanced"])
        search_mock.assert_called_once()
        self.assertEqual(search_mock.call_args.args[0], "testbot")
        self.assertIsNone(search_mock.call_args.kwargs["since_id"])
        self.assertEqual(self._rows()[0]["tweet_id"], "2002")

    def test_stale_duplicate_mentions_also_falls_back_and_dedupes(self):
        first, _ = self._fetch(
            _page(["2001"]),
            _summary({"data": [], "meta": {"result_count": 0}}, max_id=None),
        )
        self.assertEqual(first["enqueued"], 1)
        self.assertFalse(first["search_fallback"])
        second, search_mock = self._fetch(
            _page(["2001"]),
            _summary(_page(["2002"]), max_id="2002"),
        )
        self.assertTrue(second["search_fallback"])
        self.assertEqual(second["enqueued"], 1)
        self.assertEqual(second["duplicate"], 1)
        self.assertEqual(second["max_id"], "2002")
        self.assertEqual(
            [row["tweet_id"] for row in self._rows()], ["2001", "2002"]
        )
        search_mock.assert_called_once()

    def test_healthy_mentions_poll_skips_search_fallback(self):
        result, search_mock = self._fetch(
            _page(["2001"]),
            _summary(_page(["9999"]), max_id="9999"),
        )
        self.assertFalse(result["search_fallback"])
        self.assertEqual(result["enqueued"], 1)
        self.assertEqual(result["max_id"], "2001")
        search_mock.assert_not_called()

    def test_search_fallback_failure_does_not_advance_cursor_or_break_poll(self):
        result, search_mock = self._fetch(
            {"data": [], "meta": {"result_count": 0}},
            {
                "pages": [],
                "page_count": 0,
                "max_id": None,
                "complete": False,
                "reason": "poll_page_error",
                "error": xbot_xapi.XApiError("search recent boom", status=503),
                "failed_token": None,
                "next_token": None,
            },
        )
        self.assertTrue(result["search_fallback"])
        self.assertEqual(result["reason"], "poll_page_error")
        self.assertFalse(result["cursor_advanced"])
        self.assertIsNone(self.instance._ingress_queue(self.instance._state_store()).get_poll_cursor())
        self.assertEqual(result["enqueued"], 0)
        search_mock.assert_called_once()

    def test_missing_bot_username_skips_search_fallback(self):
        with patch.dict(os.environ, {"XBOT_BOT_USERNAME": ""}, clear=False):
            result, search_mock = self._fetch(
                {"data": [], "meta": {"result_count": 0}},
                _summary(_page(["2002"]), max_id="2002"),
            )
        self.assertFalse(result["search_fallback"])
        self.assertEqual(result["enqueued"], 0)
        search_mock.assert_not_called()

    def _seed_cursor(self, cursor):
        queue = self.instance._ingress_queue(self.instance._state_store())
        queue.advance_poll_cursor(cursor, bot_user_id="999")

    def _clamp_at(self, cursor, now_ms):
        return xbot_xapi.clamp_recent_search_since_id(
            cursor, now=now_ms / 1000.0
        )

    def test_stale_snowflake_cursor_is_omitted_and_new_mention_advances(self):
        now_ms = 1_800_000_000_000
        stale_cursor = str(
            _snowflake_at_ms(now_ms - 8 * 24 * 60 * 60 * 1000)
        )
        new_id = str(_snowflake_at_ms(now_ms - 60 * 60 * 1000))
        self._seed_cursor(stale_cursor)
        with patch.object(
            adapter.xbot_xapi.time, "time", return_value=now_ms / 1000.0
        ):
            result, search_mock = self._fetch(
                {"data": [], "meta": {"result_count": 0}},
                _summary(_page([new_id]), max_id=new_id),
            )
        self.assertTrue(result["search_fallback"])
        self.assertEqual(result["enqueued"], 1)
        self.assertEqual(result["max_id"], new_id)
        self.assertTrue(result["cursor_advanced"])
        search_mock.assert_called_once()
        self.assertIsNone(search_mock.call_args.kwargs["since_id"])
        queue = self.instance._ingress_queue(self.instance._state_store())
        self.assertEqual(queue.get_poll_cursor(), new_id)
        self.assertEqual(self._rows()[0]["tweet_id"], new_id)

    def test_recent_snowflake_cursor_is_passed_through(self):
        now_ms = 1_800_000_000_000
        recent_cursor = str(
            _snowflake_at_ms(now_ms - 24 * 60 * 60 * 1000)
        )
        new_id = str(_snowflake_at_ms(now_ms - 60 * 1000))
        self._seed_cursor(recent_cursor)
        with patch.object(
            adapter.xbot_xapi.time, "time", return_value=now_ms / 1000.0
        ):
            result, search_mock = self._fetch(
                {"data": [], "meta": {"result_count": 0}},
                _summary(_page([new_id]), max_id=new_id),
            )
        self.assertTrue(result["search_fallback"])
        self.assertEqual(result["enqueued"], 1)
        self.assertEqual(result["max_id"], new_id)
        self.assertTrue(result["cursor_advanced"])
        search_mock.assert_called_once()
        self.assertEqual(
            search_mock.call_args.kwargs["since_id"], recent_cursor
        )

    def test_recent_search_cursor_window_boundaries(self):
        now_ms = 1_800_000_000_000
        cutoff_ms = (
            now_ms - xbot_xapi.RECENT_SEARCH_WINDOW_SECONDS * 1000
        )
        boundary = str(_snowflake_at_ms(cutoff_ms))
        older = str(_snowflake_at_ms(cutoff_ms - 1))
        newer = str(_snowflake_at_ms(cutoff_ms + 1))
        self.assertEqual(
            xbot_xapi.snowflake_timestamp_ms(boundary), cutoff_ms
        )
        self.assertEqual(self._clamp_at(boundary, now_ms), boundary)
        self.assertIsNone(self._clamp_at(older, now_ms))
        self.assertEqual(self._clamp_at(newer, now_ms), newer)
        self.assertEqual(
            xbot_xapi.parse_snowflake_id(boundary), int(boundary)
        )

    def test_recent_search_cursor_rejects_malformed_and_out_of_range(self):
        now_ms = 1_800_000_000_000
        bad_values = (
            None,
            "",
            " ",
            "abc",
            "123abc",
            " 123",
            "123 ",
            "-123",
            "+123",
            "١٢٣",
            "１２３",
            "123\n",
            "1" * 21,
            str(xbot_xapi._UINT64_MAX + 1),
            "99999999999999999999",
            True,
            1.5,
            -1,
            1 << 64,
        )
        for value in bad_values:
            with self.subTest(value=value):
                self.assertIsNone(xbot_xapi.parse_snowflake_id(value))
                self.assertIsNone(xbot_xapi.snowflake_timestamp_ms(value))
                self.assertIsNone(self._clamp_at(value, now_ms))

    def test_search_fallback_query_shape_and_pagination_validation(self):
        seen = []

        def fake_request(method, path, query=None, json_body=None, **opts):
            seen.append((method, path, dict(query or {})))
            if query and query.get("pagination_token") == "next":
                return {"data": [_mention("2003")], "includes": {"users": []}, "meta": {"result_count": 1}}
            return {
                "data": [_mention("2004")],
                "includes": {"users": []},
                "meta": {"result_count": 1, "next_token": "next"},
            }

        with patch.object(xbot_xapi, "request", fake_request):
            summary = xbot_xapi.fetch_search_recent_mentions_paginated(
                "@testbot",
                since_id="2000",
                max_results=5,
                max_pages=2,
            )
        self.assertTrue(summary["complete"])
        self.assertEqual(summary["max_id"], "2004")
        self.assertEqual(len(seen), 2)
        self.assertEqual(seen[0][0], "GET")
        self.assertEqual(seen[0][1], "/tweets/search/recent")
        self.assertEqual(seen[0][2]["query"], "@testbot -is:retweet")
        self.assertEqual(seen[0][2]["since_id"], "2000")
        self.assertEqual(seen[0][2]["max_results"], 10)
        self.assertIn("referenced_tweets.id.author_id", seen[0][2]["expansions"])
        self.assertEqual(seen[1][2]["pagination_token"], "next")


if __name__ == "__main__":
    unittest.main()
