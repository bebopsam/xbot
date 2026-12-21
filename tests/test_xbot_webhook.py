"""Tests for xbot_webhook: CRC handshake and signature verification."""
import base64
import hashlib
import hmac
import os
import sys
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_webhook  # noqa: E402


def _expected_crc(token, secret):
    digest = hmac.new(secret.encode(), token.encode(), hashlib.sha256).digest()
    return "sha256=" + base64.b64encode(digest).decode()


def _expected_sig(body, secret):
    digest = hmac.new(secret.encode(), body, hashlib.sha256).digest()
    return "sha256=" + base64.b64encode(digest).decode()


TOKEN = "A" * 48


class CrcTest(unittest.TestCase):
    def test_crc_matches_hmac_sha256(self):
        token, secret = TOKEN, "topsecret"
        self.assertEqual(xbot_webhook.crc_response(token, secret), _expected_crc(token, secret))

    def test_crc_has_sha256_prefix(self):
        self.assertTrue(xbot_webhook.crc_response(TOKEN, "s").startswith("sha256="))

    def test_crc_changes_with_secret(self):
        self.assertNotEqual(
            xbot_webhook.crc_response(TOKEN, "a"),
            xbot_webhook.crc_response(TOKEN, "b"),
        )

    def test_crc_refuses_short_token(self):
        with self.assertRaises(ValueError):
            xbot_webhook.crc_response("abc123", "secret")


class CrcRequestTest(unittest.TestCase):
    def setUp(self):
        patcher = mock.patch.dict(
            os.environ,
            {"XBOT_WEBHOOK_SECRET": "client_secret", "XBOT_CONSUMER_SECRET": "consumer_secret"},
        )
        patcher.start()
        self.addCleanup(patcher.stop)

    def _request_headers(self, message, header, secret):
        return {header: _expected_sig(message, secret)}

    def test_valid_oauth2_crc_request(self):
        nonce = "nonce123"
        message = f"crc_token={TOKEN}&nonce={nonce}".encode()
        headers = self._request_headers(
            message, "X-Twitter-Webhooks-Signature-OAuth2", "client_secret"
        )
        status, payload = xbot_webhook.crc_answer({"crc_token": TOKEN, "nonce": nonce}, headers)
        self.assertEqual(status, 200)
        self.assertEqual(
            payload["response_token"], xbot_webhook.crc_response(TOKEN, "client_secret")
        )

    def test_valid_legacy_crc_request_uses_consumer_secret(self):
        nonce = "nonce123"
        message = f"crc_token={TOKEN}&nonce={nonce}".encode()
        headers = self._request_headers(
            message, "X-Twitter-Webhooks-Signature", "consumer_secret"
        )
        status, payload = xbot_webhook.crc_answer({"crc_token": TOKEN, "nonce": nonce}, headers)
        self.assertEqual(status, 200)
        self.assertEqual(
            payload["response_token"], xbot_webhook.crc_response(TOKEN, "consumer_secret")
        )

    def test_invalid_token_format_is_not_signed(self):
        status, payload = xbot_webhook.crc_answer({"crc_token": "abc123", "nonce": "n"}, {})
        self.assertEqual(status, 400)
        self.assertNotIn("response_token", payload)

    def test_bad_signature_is_rejected(self):
        headers = {"X-Twitter-Webhooks-Signature-OAuth2": "sha256=invalid"}
        status, _ = xbot_webhook.crc_answer({"crc_token": TOKEN, "nonce": "n"}, headers)
        self.assertEqual(status, 401)

    def test_missing_signature_is_rejected(self):
        status, _ = xbot_webhook.crc_answer({"crc_token": TOKEN, "nonce": "n"}, {})
        self.assertEqual(status, 401)

    def test_non_ascii_signature_header_is_rejected_not_raised(self):
        headers = {"X-Twitter-Webhooks-Signature-OAuth2": "sha256=é"}
        status, payload = xbot_webhook.crc_answer({"crc_token": TOKEN, "nonce": "n"}, headers)
        self.assertEqual(status, 401)
        self.assertNotIn("response_token", payload)


class BodyLimitTest(unittest.TestCase):
    def _handler(self, content_length):
        handler = object.__new__(xbot_webhook.Handler)
        handler.path = "/webhook"
        handler.headers = {"Content-Length": content_length}
        handler.rfile = mock.Mock()
        handler.connection = mock.Mock()
        handler._json = mock.Mock()
        return handler

    def test_negative_content_length_is_rejected_before_read(self):
        handler = self._handler("-1")
        handler.do_POST()
        handler.rfile.read.assert_not_called()
        handler._json.assert_called_once_with(400, {"error": "invalid Content-Length"})

    def test_oversized_content_length_is_rejected_before_read(self):
        handler = self._handler(str(xbot_webhook.MAX_BODY_BYTES + 1))
        handler.do_POST()
        handler.rfile.read.assert_not_called()
        handler._json.assert_called_once_with(413, {"error": "request body too large"})

    def test_missing_content_length_is_rejected(self):
        handler = self._handler(None)
        handler.do_POST()
        handler.rfile.read.assert_not_called()
        handler._json.assert_called_once_with(400, {"error": "missing Content-Length"})


class SignatureTest(unittest.TestCase):
    def test_accepts_correct_signature(self):
        body = b'{"data":{"event_type":"post.mention.create"}}'
        secret = "client_secret"
        self.assertTrue(xbot_webhook.verify_signature(body, _expected_sig(body, secret), secret))

    def test_rejects_wrong_secret(self):
        body = b"payload"
        sig = _expected_sig(body, "right")
        self.assertFalse(xbot_webhook.verify_signature(body, sig, "wrong"))

    def test_rejects_missing_signature(self):
        self.assertFalse(xbot_webhook.verify_signature(b"x", "", "secret"))

    def test_rejects_non_ascii_signature_without_raising(self):
        self.assertFalse(xbot_webhook.verify_signature(b"x", "sha256=\xe9", "secret"))

    def test_missing_or_malformed_signature_rejected_before_body_read(self):
        with mock.patch.dict(
            os.environ,
            {"XBOT_WEBHOOK_SECRET": "client_secret"},
            clear=False,
        ):
            for headers in (
                {"Content-Length": str(xbot_webhook.MAX_BODY_BYTES)},
                {
                    "Content-Length": str(xbot_webhook.MAX_BODY_BYTES),
                    xbot_webhook.OAUTH2_HEADER: "not-sha256",
                },
            ):
                handler = object.__new__(xbot_webhook.Handler)
                handler.path = "/webhook"
                handler.command = "POST"
                handler.headers = headers
                handler.rfile = mock.Mock()
                handler.connection = mock.Mock()
                handler._json = mock.Mock()
                handler.do_POST()
                handler.rfile.read.assert_not_called()
                handler._json.assert_called_once_with(401, {"error": "invalid signature"})


if __name__ == "__main__":
    unittest.main()
