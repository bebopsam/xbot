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


class LoginStateAndPendingFileTest(unittest.TestCase):
    def test_login_finish_rejects_missing_or_empty_state_in_url(self):
        with tempfile.TemporaryDirectory() as tmp:
            pending = os.path.join(tmp, "oauth2-pending.json")
            xbot_auth.login_start("cid", "http://127.0.0.1:8721/callback", "tweet.read", path=pending)
            with patch.dict(os.environ, {"XBOT_CLIENT_ID": "cid"}, clear=False):
                with patch.object(xbot_auth, "exchange") as exch:
                    with open(pending, encoding="utf-8") as fh:
                        valid_state = __import__("json").load(fh)["state"]
                    for bad_url in (
                        "http://127.0.0.1:8721/callback?code=abc123",
                        "http://127.0.0.1:8721/callback?code=abc123&state=",
                        "http://127.0.0.1:8721/callback?code=abc123&state=wrong",
                        "http://127.0.0.1:8721/callback?code=abc123&state=%C3%A9",
                        f"http://127.0.0.1:8721/callback?code=abc123&state=&state={valid_state}",
                        "HTTP://127.0.0.1:8721/callback?code=abc123&state=wrong",
                        "//127.0.0.1:8721/callback?code=abc123&state=wrong",
                        "/callback?code=abc123&state=wrong",
                    ):
                        with self.subTest(url=bad_url):
                            with self.assertRaises(SystemExit) as ctx:
                                xbot_auth.login_finish(bad_url, path=pending)
                            self.assertIn("state mismatch", str(ctx.exception))
                    exch.assert_not_called()

    def test_login_start_uses_private_dir_and_does_not_follow_tmp_symlink(self):
        with tempfile.TemporaryDirectory() as tmp:
            new_sub = os.path.join(tmp, "new_private")
            pending_new = os.path.join(new_sub, "oauth2-pending.json")
            xbot_auth.login_start("cid", "http://127.0.0.1:8721/callback", "tweet.read", path=pending_new)
            self.assertEqual(os.stat(new_sub).st_mode & 0o777, 0o700)
            self.assertEqual(os.stat(pending_new).st_mode & 0o777, 0o600)

            existing_sub = os.path.join(tmp, "existing")
            os.makedirs(existing_sub, mode=0o755)
            victim = os.path.join(tmp, "victim.txt")
            with open(victim, "w", encoding="utf-8") as fh:
                fh.write("untouched")
            pending = os.path.join(existing_sub, "oauth2-pending.json")
            os.symlink(victim, pending + ".tmp")
            xbot_auth.login_start("cid", "http://127.0.0.1:8721/callback", "tweet.read", path=pending)
            with open(victim, encoding="utf-8") as fh:
                self.assertEqual(fh.read(), "untouched")
            self.assertEqual(os.stat(existing_sub).st_mode & 0o777, 0o755)
            self.assertEqual(os.stat(pending).st_mode & 0o777, 0o600)


if __name__ == "__main__":
    unittest.main()
