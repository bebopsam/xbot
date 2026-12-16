"""Tests for xbot_stream: bounded reconnect backoff."""
import contextlib
import importlib
import io
import os
import sys
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError, URLError

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_stream  # noqa: E402


class StreamBackoffTest(unittest.TestCase):
    def test_persistent_errors_stop_with_backoff_exceeded(self):
        with tempfile.TemporaryDirectory() as td:
            err = io.StringIO()
            with patch.dict(
                os.environ,
                {"HERMES_HOME": td, "XBOT_STATE_DIR": td},
            ), patch.object(
                xbot_stream, "_access_token", return_value="app-token"
            ), patch.object(
                xbot_stream, "urlopen", side_effect=URLError("boom")
            ) as urlopen, patch.object(xbot_stream.time, "sleep") as sleep, contextlib.redirect_stderr(err):
                result = xbot_stream.run()
        self.assertEqual(result["stopped"], "backoff_exceeded")
        self.assertEqual(urlopen.call_count, 7)
        self.assertEqual(sleep.call_count, 6)
        self.assertIn("boom", err.getvalue())

    def test_malformed_idle_timeout_env_is_tolerated_at_import_and_runtime(self):
        for raw in ("nan", "inf", "-inf", "not-a-number", ""):
            with self.subTest(raw=raw), patch.dict(
                os.environ, {"XBOT_STREAM_IDLE_TIMEOUT": raw}, clear=False
            ):
                importlib.reload(xbot_stream)
                self.assertEqual(xbot_stream.stream_read_timeout(), 25.0)
        with patch.dict(
            os.environ,
            {"XBOT_STREAM_IDLE_TIMEOUT": "7.5", "XBOT_STREAM_READ_TIMEOUT": "90"},
            clear=False,
        ):
            self.assertEqual(xbot_stream.stream_read_timeout(), 7.5)
        with patch.dict(
            os.environ,
            {"XBOT_STREAM_IDLE_TIMEOUT": "7.5", "XBOT_STREAM_READ_TIMEOUT": "5"},
            clear=False,
        ):
            self.assertEqual(xbot_stream.stream_read_timeout(), 5.0)

    def test_http_401_403_exits_immediately_without_backoff(self):
        for status in (401, 403):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as td:
                err = io.StringIO()
                exc = HTTPError(
                    "https://api.x.com/2/activity/stream",
                    status,
                    "Unauthorized",
                    {},
                    io.BytesIO(b"Bearer supersecret rawbody"),
                )
                with patch.dict(
                    os.environ, {"HERMES_HOME": td, "XBOT_STATE_DIR": td}
                ), patch.object(
                    xbot_stream, "_access_token", return_value="app-token"
                ), patch.object(
                    xbot_stream, "urlopen", side_effect=exc
                ) as urlopen, patch.object(
                    xbot_stream.time, "sleep"
                ) as sleep, contextlib.redirect_stderr(err):
                    result = xbot_stream.run()
                self.assertEqual(result["stopped"], "auth_failed")
                self.assertEqual(result["status"], status)
                self.assertEqual(result["classification"], "auth_failed")
                self.assertEqual(urlopen.call_count, 1)
                sleep.assert_not_called()
                self.assertNotIn("supersecret", err.getvalue())
                self.assertNotIn("rawbody", err.getvalue())


if __name__ == "__main__":
    unittest.main()
