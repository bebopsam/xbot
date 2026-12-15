"""Tests for the shared quoted-context resolver, classifier, cache, and notes."""
import asyncio
import os
import sys
import threading
import unittest
from unittest.mock import Mock, patch
from urllib.error import URLError

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_oauth2  # noqa: E402
import xbot_quoted  # noqa: E402
import xbot_xapi  # noqa: E402


def _tweet(tweet_id="50", author_id="5", text="quoted post"):
    return {"id": tweet_id, "author_id": author_id, "text": text}


class ClassifierTest(unittest.TestCase):
    def test_status_codes_and_terminal_reasons(self):
        cases = [
            (xbot_xapi.XApiError("HTTP 401 on GET /tweets/50", 401), "deleted_or_protected", "http_401"),
            (xbot_xapi.XApiError("HTTP 403 on GET /tweets/50", 403), "deleted_or_protected", "http_403"),
            (xbot_xapi.XApiError("HTTP 404 on GET /tweets/50", 404), "deleted_or_protected", "http_404"),
            (xbot_xapi.XApiError("HTTP 429 on GET /tweets/50", 429), "rate_limited", "http_429"),
            (xbot_xapi.XApiError("HTTP 400 on GET /tweets/50", 400), "fetch_error", "http_400"),
            (xbot_xapi.XApiError("HTTP 422 on GET /tweets/50", 422), "fetch_error", "http_422"),
            (xbot_xapi.XApiError("missing credentials: set OAuth"), "fetch_error", "missing_credentials"),
            (RuntimeError("boom Bearer secret-token-value"), "fetch_error", "unknown_error"),
        ]
        for exc, status, reason in cases:
            got = xbot_quoted.classify_exception(exc)
            self.assertEqual(got[0], status, (exc, got))
            self.assertEqual(got[1], reason, (exc, got))
            self.assertFalse(got[2], got)
            self.assertNotIn("secret-token-value", got[1])
            self.assertLessEqual(len(got[1]), xbot_quoted.MAX_REASON_CHARS)

    def test_message_fallback_status_and_timeout_network(self):
        exc = xbot_oauth2.OAuth2Error("HTTP 404 on GET /tweets/50: hidden body")
        self.assertEqual(
            xbot_quoted.classify_exception(exc),
            ("deleted_or_protected", "http_404", False),
        )
        self.assertEqual(
            xbot_quoted.extract_http_status(
                xbot_oauth2.OAuth2Error("refresh HTTP 503: x")
            ),
            503,
        )
        self.assertTrue(
            xbot_quoted.classify_exception(TimeoutError("timed out"))[2]
        )
        self.assertEqual(
            xbot_quoted.classify_exception(URLError(TimeoutError("timed out")))[:2],
            ("timeout", "timeout"),
        )
        self.assertEqual(
            xbot_quoted.classify_exception(URLError(ConnectionRefusedError()))[:2],
            ("fetch_error", "network_error"),
        )
        self.assertTrue(
            xbot_quoted.classify_exception(xbot_xapi.XApiError("HTTP 503 on GET"))[2]
        )


class OAuthStatusPreservationTest(unittest.TestCase):
    def test_xapi_preserves_oauth2_status_attr_and_message(self):
        exc = xbot_oauth2.OAuth2Error("HTTP 404 on GET /tweets/50: body", status=404)
        with patch.object(xbot_oauth2, "has_user_token", return_value=True), patch.object(
            xbot_oauth2, "request", side_effect=exc
        ):
            with self.assertRaises(xbot_xapi.XApiError) as ctx:
                xbot_xapi.request("GET", "/tweets/50")
        self.assertEqual(ctx.exception.status, 404)

        msg_only = xbot_oauth2.OAuth2Error("HTTP 429 on GET /tweets/50: body")
        with patch.object(xbot_oauth2, "has_user_token", return_value=True), patch.object(
            xbot_oauth2, "request", side_effect=msg_only
        ):
            with self.assertRaises(xbot_xapi.XApiError) as ctx2:
                xbot_xapi.request("GET", "/tweets/50")
        self.assertEqual(ctx2.exception.status, 429)


class ResolverTest(unittest.TestCase):
    def test_included_valid_author_hit_does_not_fetch(self):
        fetch = Mock(side_effect=AssertionError("no fetch expected"))
        res = xbot_quoted.resolve_quoted(
            "50",
            included_tweets={"50": _tweet()},
            users={"5": {"id": "5", "username": "bob"}},
            fetch=fetch,
        )
        self.assertEqual(res.status, "ok")
        self.assertEqual(res.reason, "")
        self.assertEqual(res.author, "bob")
        self.assertEqual(res.attempts, 0)
        self.assertFalse(res.fetched)
        self.assertFalse(res.cached)
        fetch.assert_not_called()

    def test_included_missing_author_hydrates_once(self):
        calls = []

        def fetch(tid):
            calls.append(tid)
            return _tweet(), "bob", {}

        res = xbot_quoted.resolve_quoted(
            "50", included_tweets={"50": _tweet()}, users={}, fetch=fetch
        )
        self.assertEqual(res.status, "ok")
        self.assertEqual(calls, ["50"])
        self.assertEqual(res.attempts, 1)
        self.assertTrue(res.fetched)

    def test_included_malformed_or_mismatch_is_missing_without_fetch(self):
        fetch = Mock(side_effect=AssertionError("no fetch expected"))
        for included, reason in (
            ({"50": "not-a-dict"}, "malformed_payload"),
            ({"50": None}, "missing_data"),
            ({"50": {"id": "99", "text": "wrong"}}, "id_mismatch"),
        ):
            res = xbot_quoted.resolve_quoted(
                "50", included_tweets=included, users={}, fetch=fetch
            )
            self.assertEqual(res.status, "missing")
            self.assertEqual(res.reason, reason)
            self.assertFalse(res.fetched)
        fetch.assert_not_called()

    def test_fetch_payload_validation_and_author_unresolved(self):
        def make_fetch(value):
            return lambda tid: value

        cases = [
            (({"id": "50", "text": "x"}, "", {}), "missing", "author_unresolved"),
            (({"id": "99", "text": "x"}, "bob", {}), "missing", "id_mismatch"),
            ((None, "bob", {}), "missing", "missing_data"),
            (("not-a-tweet", "bob", {}), "missing", "malformed_payload"),
            ({"data": {"id": "50"}}, "missing", "malformed_payload"),
        ]
        for result, status, reason in cases:
            res = xbot_quoted.resolve_quoted("50", fetch=make_fetch(result))
            self.assertEqual(res.status, status, (result, res))
            self.assertEqual(res.reason, reason, (result, res))
            self.assertEqual(res.attempts, 1, (result, res))

    def test_retryable_http_5xx_network_timeout_retry_once(self):
        retry_cases = [
            (xbot_xapi.XApiError("HTTP 503 on GET", 503), "http_503"),
            (xbot_xapi.XApiError("network error on GET: refused"), "network_error"),
            (TimeoutError("timed out"), "timeout"),
        ]
        for exc, base_reason in retry_cases:
            calls = []
            sleeps = []

            def fetch(tid, exc=exc, calls=calls):
                calls.append(tid)
                if len(calls) == 1:
                    raise exc
                return _tweet(), "bob", {}

            res = xbot_quoted.resolve_quoted(
                "50", fetch=fetch, sleep=sleeps.append, backoff=0.5
            )
            self.assertEqual(res.status, "ok", exc)
            self.assertEqual(res.attempts, 2, exc)
            self.assertEqual(calls, ["50", "50"])
            self.assertEqual(sleeps, [0.5])

            calls2 = []
            sleeps2 = []

            def fail_twice(tid, exc=exc, calls=calls2):
                calls.append(tid)
                raise exc

            res2 = xbot_quoted.resolve_quoted(
                "50", fetch=fail_twice, sleep=sleeps2.append, backoff=0.5
            )
            self.assertEqual(res2.reason, f"{base_reason}_after_retry", exc)
            self.assertEqual(res2.attempts, 2, exc)
            self.assertEqual(len(calls2), 2)
            self.assertEqual(sleeps2, [0.5])

    def test_terminal_errors_are_not_retried(self):
        terminal = [
            xbot_xapi.XApiError("HTTP 401", 401),
            xbot_xapi.XApiError("HTTP 403", 403),
            xbot_xapi.XApiError("HTTP 404", 404),
            xbot_xapi.XApiError("HTTP 429", 429),
            xbot_xapi.XApiError("HTTP 400", 400),
            xbot_xapi.XApiError("HTTP 422", 422),
            xbot_xapi.XApiError("missing credentials: none"),
            RuntimeError("unknown"),
        ]
        for exc in terminal:
            calls = []
            sleeps = []

            def fetch(tid, exc=exc, calls=calls):
                calls.append(tid)
                raise exc

            res = xbot_quoted.resolve_quoted("50", fetch=fetch, sleep=sleeps.append)
            self.assertEqual(res.attempts, 1, exc)
            self.assertEqual(calls, ["50"], exc)
            self.assertEqual(sleeps, [], exc)
            self.assertNotIn("after_retry", res.reason, exc)

    def test_429_default_retry_after_budget_is_zero(self):
        self.assertEqual(xbot_quoted.RETRY_AFTER_BUDGET_SECONDS, 0)
        calls = []
        res = xbot_quoted.resolve_quoted(
            "50",
            fetch=lambda tid: calls.append(tid) or (_ for _ in ()).throw(
                xbot_xapi.XApiError("HTTP 429", 429)
            ),
            sleep=lambda _s: self.fail("429 must not sleep"),
        )
        self.assertEqual(res.status, "rate_limited")
        self.assertEqual(res.reason, "http_429")
        self.assertEqual(len(calls), 1)

    def test_default_fetch_uses_worker_patch_and_merges_media(self):
        media = {"m1": {"media_key": "m1", "url": "https://pbs.twimg.com/media/x.jpg"}}
        with patch(
            "xbot_worker._fetch_tweet",
            return_value=(_tweet(), "bob", media),
        ) as fetch:
            res = xbot_quoted.resolve_quoted("50", media_map={"m0": {"media_key": "m0"}})
        fetch.assert_called_once_with("50")
        self.assertEqual(res.status, "ok")
        self.assertEqual(res.media_map["m0"]["media_key"], "m0")
        self.assertEqual(res.media_map["m1"]["media_key"], "m1")

    def test_redaction_never_leaks_raw_error_or_url(self):
        secret = "Bearer supersecret123 https://t.co/secret"
        res = xbot_quoted.resolve_quoted(
            "50",
            fetch=lambda tid: (_ for _ in ()).throw(RuntimeError(secret)),
        )
        self.assertEqual(res.status, "fetch_error")
        self.assertEqual(res.reason, "unknown_error")
        diagnostic = xbot_quoted.diagnostic_line(res)
        note = xbot_quoted.model_note(res.status, res.reason)
        for text in (res.reason, diagnostic, note):
            self.assertNotIn("supersecret123", text)
            self.assertNotIn("https://t.co/secret", text)
            self.assertNotIn("RuntimeError", text)
            self.assertNotIn("HTTP 500", text)
        self.assertLessEqual(len(res.reason), 120)
        self.assertIn("could not be resolved", note)

    def test_bounded_diagnostic_redacts_malformed_quoted_id(self):
        res = xbot_quoted.QuotedResolution(
            quoted_id="Bearer supersecret https://x.example/private?token=abc",
            status="missing",
            reason="http_404",
        )
        diagnostic = xbot_quoted.bounded_diagnostic(res)
        line = xbot_quoted.diagnostic_line(res)
        for text in (diagnostic["quoted_id"], line):
            self.assertNotIn("supersecret", text)
            self.assertNotIn("https://", text)
            self.assertNotIn("token=abc", text)
        self.assertLessEqual(len(diagnostic["quoted_id"]), 64)
        self.assertEqual(diagnostic["reason"], "http_404")


class CacheTest(unittest.TestCase):
    def test_cycle_cache_hit_and_failure_cached(self):
        calls = []

        def fetch(tid):
            calls.append(tid)
            if tid == "50":
                return _tweet("50"), "bob", {}
            raise xbot_xapi.XApiError("HTTP 404", 404)

        with xbot_quoted.cycle_scope():
            first = xbot_quoted.resolve_quoted("50", fetch=fetch)
            second = xbot_quoted.resolve_quoted("50", fetch=fetch)
            fail1 = xbot_quoted.resolve_quoted("60", fetch=fetch)
            fail2 = xbot_quoted.resolve_quoted("60", fetch=fetch)
        self.assertFalse(first.cached)
        self.assertTrue(second.cached)
        self.assertEqual(second.attempts, 0)
        self.assertEqual(second.status, "ok")
        self.assertEqual(fail1.status, "deleted_or_protected")
        self.assertTrue(fail2.cached)
        self.assertEqual(fail2.status, "deleted_or_protected")
        self.assertEqual(calls, ["50", "60"])

    def test_scope_reset_nested_and_concurrent_isolation(self):
        calls = []

        def fetch(tid):
            calls.append(tid)
            return _tweet(tid), "bob", {}

        with xbot_quoted.cycle_scope():
            xbot_quoted.resolve_quoted("50", fetch=fetch)
            with xbot_quoted.cycle_scope():
                res = xbot_quoted.resolve_quoted("50", fetch=fetch)
                self.assertTrue(res.cached)
        # New scope after exit is fresh.
        with xbot_quoted.cycle_scope():
            res2 = xbot_quoted.resolve_quoted("50", fetch=fetch)
            self.assertFalse(res2.cached)
        self.assertEqual(calls, ["50", "50"])

        # Separate threads have isolated caches.
        barrier = threading.Barrier(2)
        results = {}
        thread_calls = []

        def run(name, tid):
            with xbot_quoted.cycle_scope():
                barrier.wait(timeout=2)
                r1 = xbot_quoted.resolve_quoted(tid, fetch=lambda t: thread_calls.append((name, t)) or (_tweet(t), "bob", {}))
                r2 = xbot_quoted.resolve_quoted(tid, fetch=lambda t: thread_calls.append((name, t)) or (_tweet(t), "bob", {}))
                results[name] = (r1.cached, r2.cached)

        threads = [
            threading.Thread(target=run, args=("a", "50")),
            threading.Thread(target=run, args=("b", "60")),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5)
        self.assertEqual(results, {"a": (False, True), "b": (False, True)})
        self.assertEqual(sorted(thread_calls), [("a", "50"), ("b", "60")])

    def test_asyncio_to_thread_shares_cycle_cache(self):
        calls = []

        def fetch(tid):
            calls.append(tid)
            return _tweet(tid), "bob", {}

        async def scenario():
            with xbot_quoted.cycle_scope():
                first = await asyncio.to_thread(
                    xbot_quoted.resolve_quoted, "50", fetch=fetch
                )
                second = await asyncio.to_thread(
                    xbot_quoted.resolve_quoted, "50", fetch=fetch
                )
            return first, second

        first, second = asyncio.run(scenario())
        self.assertFalse(first.cached)
        self.assertTrue(second.cached)
        self.assertEqual(calls, ["50"])


class ModelNoteTest(unittest.TestCase):
    def test_statuses(self):
        self.assertEqual(xbot_quoted.model_note(None, ""), "")
        self.assertEqual(xbot_quoted.model_note("ok", ""), "")
        for status in (
            "missing",
            "deleted_or_protected",
            "rate_limited",
            "fetch_error",
            "timeout",
        ):
            note = xbot_quoted.model_note(status, "http_404")
            self.assertIn("could not be resolved", note)
            self.assertIn("never invent or guess", note)
            self.assertIn("never promise to check, look up, resolve, download, or inspect", note)
            self.assertIn(status, note)

    def test_no_reference_resolution_fields(self):
        res = xbot_quoted.resolve_quoted("")
        self.assertIsNone(res.status)
        self.assertEqual(res.reason, "")
        self.assertEqual(
            res.presentation_fields(),
            {"quoted_status": None, "quoted_reason": ""},
        )


if __name__ == "__main__":
    unittest.main()
