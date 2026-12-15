"""Tests for xbot_stream: bounded reconnect backoff."""
import contextlib
import io
import os
import sys
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import URLError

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
        self.assertEqual(urlopen.call_count, 6)
        self.assertEqual(sleep.call_count, 5)
        self.assertIn("boom", err.getvalue())


if __name__ == "__main__":
    unittest.main()
