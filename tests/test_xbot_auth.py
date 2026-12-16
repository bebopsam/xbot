"""Tests for OAuth 2.0 PKCE helpers and token storage."""
import io
import os
import sys
import tempfile
import unittest
from unittest.mock import patch
from email.message import Message
from urllib.error import HTTPError

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_auth  # noqa: E402
import xbot_oauth2  # noqa: E402


class PkceTest(unittest.TestCase):
    def test_default_scopes_include_like_read_and_like_write(self):
        scopes = set(xbot_auth.DEFAULT_SCOPES.split())
        self.assertTrue(
            {
                "tweet.read",
                "tweet.write",
                "users.read",
                "like.read",
                "like.write",
                "offline.access",
            }
            <= scopes
        )

    def test_rfc7636_vector(self):
        # RFC 7636 Appendix B worked example.
        verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
        self.assertEqual(
            xbot_auth.challenge_for(verifier),
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM",
        )

    def test_authorize_url_shape(self):
        url = xbot_auth.authorize_url(
            "cid", "http://127.0.0.1:8721/callback", "tweet.read tweet.write offline.access", "st", "chal"
        )
        self.assertIn("response_type=code", url)
        self.assertIn("code_challenge_method=S256", url)
        self.assertIn("code_challenge=chal", url)
        self.assertIn("scope=tweet.read%20tweet.write%20offline.access", url)


class CodeParseTest(unittest.TestCase):
    def test_full_redirect(self):
        self.assertEqual(
            xbot_auth.parse_code("http://127.0.0.1:8721/callback?state=s&code=abc123"),
            "abc123",
        )

    def test_bare_code(self):
        self.assertEqual(xbot_auth.parse_code(" abc123 "), "abc123")


class ExchangeErrorTest(unittest.TestCase):
    def test_token_endpoint_error_body_is_redacted(self):
        error = HTTPError(
            "https://api.x.com/2/oauth2/token",
            400,
            "Bad Request",
            Message(),
            io.BytesIO(
                b'{"error":"invalid_grant","access_token":"supersecret123"}'
            ),
        )
        with patch.object(xbot_auth, "urlopen", side_effect=error):
            with self.assertRaises(SystemExit) as ctx:
                xbot_auth.exchange("cid", "csecret", "code", "http://127.0.0.1/cb", "verifier")
        message = str(ctx.exception)
        self.assertNotIn("supersecret123", message)
        self.assertIn("[redacted]", message)


class TokenStoreTest(unittest.TestCase):
    def test_roundtrip(self):
        with tempfile.TemporaryDirectory() as tmp:
            os.environ["XBOT_TOKEN_FILE"] = os.path.join(tmp, "oauth2.json")
            os.environ.pop("XBOT_USER_ACCESS_TOKEN", None)
            try:
                self.assertFalse(xbot_oauth2.has_user_token())
                xbot_oauth2.store_response(
                    {"access_token": "a", "refresh_token": "r", "expires_in": 7200, "scope": "tweet.write"},
                    "cid",
                )
                self.assertTrue(xbot_oauth2.has_user_token())
                tokens = xbot_oauth2.load_tokens()
                self.assertEqual(tokens["access_token"], "a")
                self.assertEqual(tokens["refresh_token"], "r")
                self.assertGreater(tokens["expires_at"], 0)
            finally:
                os.environ.pop("XBOT_TOKEN_FILE", None)


if __name__ == "__main__":
    unittest.main()
