"""Tests for xbot_xapi: RFC 3986 encoding and OAuth 1.0a signature shape.

Stdlib unittest only. These do not touch the network.
"""
import os
import sys
import unittest
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_xapi  # noqa: E402


class PercentEncodeTest(unittest.TestCase):
    def test_reserved_and_unicode(self):
        # RFC 3986 unreserved set: A-Z a-z 0-9 - . _ ~
        self.assertEqual(xbot_xapi.pct("Ladies + Gentlemen"), "Ladies%20%2B%20Gentlemen")
        self.assertEqual(xbot_xapi.pct("An encoded string!"), "An%20encoded%20string%21")
        self.assertEqual(xbot_xapi.pct("a-b_c.d~e"), "a-b_c.d~e")
        self.assertEqual(xbot_xapi.pct("☃"), "%E2%98%83")


class SignatureTest(unittest.TestCase):
    def _args(self):
        return dict(
            method="GET",
            url="https://api.x.com/2/users/me",
            params={"user.fields": "id,name"},
            consumer_key="ck",
            consumer_secret="cs",
            token="tk",
            token_secret="ts",
            nonce="fixednonce",
            timestamp=1700000000,
        )

    def test_deterministic_for_fixed_nonce_and_timestamp(self):
        header1, base1, sig1 = xbot_xapi.oauth1_header(**self._args())
        header2, base2, sig2 = xbot_xapi.oauth1_header(**self._args())
        self.assertEqual(base1, base2)
        self.assertEqual(sig1, sig2)
        self.assertEqual(header1, header2)

    def test_base_string_shape(self):
        _, base, _ = xbot_xapi.oauth1_header(**self._args())
        self.assertTrue(
            base.startswith("GET&https%3A%2F%2Fapi.x.com%2F2%2Fusers%2Fme&"),
            base,
        )
        self.assertIn("oauth_signature_method%3DHMAC-SHA1", base)
        self.assertIn("oauth_consumer_key%3Dck", base)
        # The param string is percent-encoded again inside the base string,
        # so the comma in "id,name" legitimately appears as %252C here.
        self.assertIn("user.fields%3Did%252Cname", base)

    def test_header_carries_signature_and_required_fields(self):
        header, _, sig = xbot_xapi.oauth1_header(**self._args())
        self.assertTrue(header.startswith("OAuth "))
        for field in (
            "oauth_consumer_key",
            "oauth_nonce",
            "oauth_signature=",
            "oauth_signature_method",
            "oauth_timestamp",
            "oauth_token",
            "oauth_version",
        ):
            self.assertIn(field, header)
        self.assertTrue(sig)


class NoteTweetTextTest(unittest.TestCase):
    def test_prefers_nonempty_note_tweet_text(self):
        tweet = {
            "text": "truncated...",
            "note_tweet": {
                "text": "full long-form body with https://example.com and @bot",
                "entities": {
                    "mentions": [{"username": "bot", "id": "55"}],
                    "urls": [],
                },
            },
            "entities": None,
        }
        self.assertEqual(
            xbot_xapi.tweet_text(tweet),
            "full long-form body with https://example.com and @bot",
        )
        self.assertEqual(
            xbot_xapi.tweet_mentions(tweet),
            [{"username": "bot", "id": "55"}],
        )

    def test_falls_back_to_text_for_short_or_empty_note(self):
        for tweet in (
            {"text": "short post"},
            {"text": "short post", "note_tweet": {"text": "   "}},
            {"text": "short post", "note_tweet": {}},
            {"text": "short post", "entities": {"mentions": [{"username": "bot"}]}},
        ):
            self.assertEqual(xbot_xapi.tweet_text(tweet), "short post")
        self.assertEqual(
            xbot_xapi.tweet_mentions(
                {"text": "short", "entities": {"mentions": [{"username": "bot"}]}}
            ),
            [{"username": "bot"}],
        )


class MentionsQueryTest(unittest.TestCase):
    def test_mentions_request_expands_parent_posts(self):
        seen = {}

        def fake_request(method, path, query=None, json_body=None):
            seen.update(method=method, path=path, query=query)
            return {}

        with patch.object(xbot_xapi, "request", fake_request):
            xbot_xapi.get_mentions("42", since_id="99", max_results=5)

        query = seen["query"]
        self.assertIn("referenced_tweets", query["tweet.fields"])
        self.assertIn("note_tweet", query["tweet.fields"])
        self.assertIn("referenced_tweets.id", query["expansions"])
        self.assertIn("referenced_tweets.id.author_id", query["expansions"])
        self.assertIn("attachments.media_keys", query["expansions"])
        self.assertEqual(query["since_id"], "99")


class TweetQueryTest(unittest.TestCase):
    def test_get_tweet_requests_thread_fields(self):
        seen = {}

        def fake_request(method, path, query=None, json_body=None):
            seen.update(method=method, path=path, query=query)
            return {}

        with patch.object(xbot_xapi, "request", fake_request):
            xbot_xapi.get_tweet("123")

        self.assertEqual(seen["path"], "/tweets/123")
        self.assertIn("referenced_tweets", seen["query"]["tweet.fields"])
        self.assertIn("attachments", seen["query"]["tweet.fields"])
        self.assertIn("note_tweet", seen["query"]["tweet.fields"])
        self.assertIn("entities", seen["query"]["tweet.fields"])
        self.assertEqual(
            seen["query"]["expansions"], "author_id,attachments.media_keys"
        )

    def test_other_tweet_reads_request_note_tweet(self):
        queries = []

        def fake_request(method, path, query=None, json_body=None, **kwargs):
            queries.append(query)
            return {}

        with patch.object(xbot_xapi, "request", fake_request):
            xbot_xapi.get_user_tweets("42")
            xbot_xapi.search_recent_mentions("bot")
            xbot_xapi.get_user_tweets_page("42")
            xbot_xapi.search_recent("@bot")

        self.assertEqual(len(queries), 4)
        for query in queries:
            self.assertIn("note_tweet", query["tweet.fields"])


class CostTest(unittest.TestCase):
    def test_estimate_matches_unit_costs(self):
        # 2 reads + 1 user read + 1 write
        est = xbot_xapi.estimate_cost(reads=2, user_reads=1, writes=1)
        expected = round(
            2 * xbot_xapi.COSTS["post_read"]
            + xbot_xapi.COSTS["user_read"]
            + xbot_xapi.COSTS["post_create"],
            4,
        )
        self.assertAlmostEqual(est, expected, places=6)


class PathValidationTest(unittest.TestCase):
    def test_get_tweet_rejects_path_and_query_injection(self):
        bad_ids = [
            "search/recent?query=from:someone&x=",
            "12345?tweet.fields=non_public_metrics&x=",
            "12345#",
            "../users/me",
            "0",
            "0042",
            "",
            "abc",
            True,
            str(1 << 64),
        ]
        with patch.object(xbot_xapi, "request") as req:
            for bad in bad_ids:
                with self.subTest(bad=bad):
                    with self.assertRaises(xbot_xapi.XApiError):
                        xbot_xapi.get_tweet(bad)
            req.assert_not_called()

    def test_user_and_like_helpers_reject_non_numeric_ids(self):
        with patch.object(xbot_xapi, "request") as req:
            with self.assertRaises(xbot_xapi.XApiError):
                xbot_xapi.get_mentions("42?x=1")
            with self.assertRaises(xbot_xapi.XApiError):
                xbot_xapi.get_user_tweets("42/../me")
            with self.assertRaises(xbot_xapi.XApiError):
                xbot_xapi.like_tweet("42", "10?x=1")
            with self.assertRaises(xbot_xapi.XApiError):
                xbot_xapi.unlike_tweet("42", "../10")
            req.assert_not_called()

    def test_request_rejects_query_fragment_and_traversal_in_path(self):
        for bad_path in (
            "/tweets/search/recent?query=foo",
            "/tweets/123#frag",
            "/tweets/../users/me",
            "/tweets/123%2f..%2fusers%2fme",
            "/tweets/123%3fids=1",
            "/tweets//123",
            "/tweets/123\n",
            "/tweets/123\x85",
            "tweets/123",
        ):
            with self.subTest(path=bad_path):
                with self.assertRaises(xbot_xapi.XApiError):
                    xbot_xapi.request("GET", bad_path)

    def test_get_user_by_username_rejects_traversal_and_invalid_handles(self):
        with patch.object(xbot_xapi, "request") as req:
            for bad in ("", "../../me", "alice/bob", "a" * 16, "alice?x=1", "alice-bob", True):
                with self.subTest(bad=bad):
                    with self.assertRaises(xbot_xapi.XApiError):
                        xbot_xapi.get_user_by_username(bad)
            req.assert_not_called()


if __name__ == "__main__":
    unittest.main()
