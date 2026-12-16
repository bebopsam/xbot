"""Tests for xbot_stream: bounded reconnect backoff."""
import contextlib
import importlib
import io
import json
import os
import sys
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError, URLError

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_ingress  # noqa: E402
import xbot_store  # noqa: E402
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


class StreamMainExitTest(unittest.TestCase):
    def test_main_exit_status_for_terminal_and_graceful_stops(self):
        cases = [
            ("auth_failed", 1),
            ("backoff_exceeded", 1),
            ("lease_unavailable", 1),
            ("lease_lost", 1),
            ("shutdown_incomplete", 1),
            ("max_events", 0),
            ("timeout", 0),
            ("stopped", 0),
        ]
        for stopped, expected in cases:
            with self.subTest(stopped=stopped):
                out = io.StringIO()
                with patch.object(
                    xbot_stream,
                    "run",
                    return_value={"seen": 0, "handled": 0, "stopped": stopped},
                ) as run, contextlib.redirect_stdout(out):
                    code = xbot_stream.main([])
                self.assertEqual(code, expected)
                self.assertEqual(json.loads(out.getvalue())["stopped"], stopped)
                run.assert_called_once_with(max_events=0, timeout_s=0)

    def test_main_shutdown_incomplete_flag_returns_nonzero(self):
        for stopped in ("timeout", "max_events", "stopped"):
            with self.subTest(stopped=stopped):
                out = io.StringIO()
                with patch.object(
                    xbot_stream,
                    "run",
                    return_value={
                        "seen": 0,
                        "handled": 0,
                        "stopped": stopped,
                        "shutdown_incomplete": True,
                    },
                ), contextlib.redirect_stdout(out):
                    code = xbot_stream.main([])
                self.assertNotEqual(code, 0)
                self.assertTrue(json.loads(out.getvalue())["shutdown_incomplete"])

    def test_main_mocked_401_403_returns_nonzero_redacts_stdout_and_stderr(self):
        for status in (401, 403):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as td:
                err = io.StringIO()
                out = io.StringIO()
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
                ), patch.object(
                    xbot_stream.time, "sleep"
                ) as sleep, contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                    code = xbot_stream.main([])
                self.assertNotEqual(code, 0)
                result = json.loads(out.getvalue())
                self.assertEqual(result["stopped"], "auth_failed")
                self.assertEqual(result["status"], status)
                sleep.assert_not_called()
                self.assertNotIn("supersecret", err.getvalue())
                self.assertNotIn("rawbody", err.getvalue())
                self.assertNotIn("supersecret", out.getvalue())
                self.assertNotIn("rawbody", out.getvalue())

    def test_main_backoff_exceeded_returns_nonzero(self):
        with tempfile.TemporaryDirectory() as td, contextlib.redirect_stdout(
            io.StringIO()
        ) as out, contextlib.redirect_stderr(io.StringIO()):
            with patch.dict(
                os.environ, {"HERMES_HOME": td, "XBOT_STATE_DIR": td}
            ), patch.object(
                xbot_stream, "_access_token", return_value="app-token"
            ), patch.object(
                xbot_stream, "urlopen", side_effect=URLError("boom")
            ), patch.object(xbot_stream.time, "sleep"):
                code = xbot_stream.main([])
        self.assertNotEqual(code, 0)
        self.assertEqual(json.loads(out.getvalue())["stopped"], "backoff_exceeded")

    def test_main_lease_unavailable_returns_nonzero_without_opening_stream(self):
        with tempfile.TemporaryDirectory() as td:
            store = xbot_store.open_store(
                profile_home=td, state_dir=os.path.join(td, "xbot")
            )
            lease = store.acquire_lease(
                xbot_ingress.stream_lease_name("42"), "other", 60
            )
            self.assertIsNotNone(lease)
            out = io.StringIO()
            err = io.StringIO()
            with patch.dict(
                os.environ,
                {
                    "HERMES_HOME": td,
                    "XBOT_STATE_DIR": os.path.join(td, "xbot"),
                    "XBOT_USER_ID": "42",
                },
            ), patch.object(
                xbot_stream, "_access_token", return_value="app-token"
            ), patch.object(
                xbot_stream, "urlopen", side_effect=AssertionError("opened stream")
            ), contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                code = xbot_stream.main([])
        self.assertNotEqual(code, 0)
        result = json.loads(out.getvalue())
        self.assertEqual(result["stopped"], "lease_unavailable")
        self.assertNotIn("app-token", out.getvalue() + err.getvalue())


if __name__ == "__main__":
    unittest.main()
