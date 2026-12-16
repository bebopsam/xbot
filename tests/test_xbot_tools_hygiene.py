"""Offline tests for xbot_tools doctor signature and process_event hygiene."""
import json
import os
import sys
import tempfile
import unittest
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_tools  # noqa: E402


def _event():
    return {
        "data": {
            "event_type": "post.mention.create",
            "event_uuid": "evt-1",
            "payload": {
                "id": "111",
                "author_id": "42",
                "conversation_id": "111",
                "text": "@bot hi",
            },
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }
    }


class ToolsHygieneTest(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self._env = patch.dict(
            os.environ,
            {
                "HERMES_HOME": self.td,
                "XBOT_STATE_DIR": os.path.join(self.td, "state"),
                "XBOT_ALLOWLIST": "alice",
                "XBOT_DRY_RUN": "1",
                "XBOT_REPLY_SIGNATURE": "🤖 automated reply",
            },
            clear=False,
        )
        self._env.start()

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def test_doctor_reports_validated_reply_signature_and_ignores_invalid(self):
        info = json.loads(
            xbot_tools._tool_doctor(_profile_home=self.td)
        )
        self.assertEqual(info["reply_signature"], "🤖 automated reply")
        with patch.dict(
            os.environ, {"XBOT_REPLY_SIGNATURE": "bad\nsecret token=abc"}, clear=False
        ):
            invalid = json.loads(
                xbot_tools._tool_doctor(_profile_home=self.td)
            )
        self.assertEqual(invalid["reply_signature"], "")

    def test_process_event_withholds_exact_sentinel(self):
        with patch.object(
            xbot_tools.xbot_worker, "generate_reply", return_value=" NO_REPLY\n"
        ):
            out = json.loads(
                xbot_tools._tool_process_event(
                    {"event": _event()}, _profile_home=self.td
                )
            )
        self.assertTrue(out["actionable"])
        self.assertTrue(out["abstained"])
        self.assertEqual(out["draft"], "")
        self.assertNotIn("NO_REPLY", json.dumps(out))

    def test_process_event_withholds_sanitized_sentinel(self):
        for draft in (
            "@evil NO_REPLY",
            "NO_REPLY https://example.com/x",
            "NO_REPLY @other",
            "NO_REPLY\u200b",
            "NO_REPLY\ufe0f",
            "NO\u200d_REPLY",
            "NO_REPLY\u034f",
            "NO_REPLY\u200b 🤖 automated reply",
            "NO_REPLY 🤖 automated reply\u200b",
            "NO_REPLY 🤖 automated reply\ufe0f",
            "NO_REPLY 🤖 automated reply\u034f",
        ):
            with self.subTest(draft=draft), patch.object(
                xbot_tools.xbot_worker, "generate_reply", return_value=draft
            ):
                out = json.loads(
                    xbot_tools._tool_process_event(
                        {"event": _event()}, _profile_home=self.td
                    )
                )
            self.assertTrue(out["actionable"])
            self.assertTrue(out["abstained"])
            self.assertEqual(out["draft"], "")
            self.assertNotIn("NO_REPLY", json.dumps(out))

    def test_process_event_substring_sentinel_and_signature_are_sanitized(self):
        draft = "NO_REPLY is not a sentinel @evil"
        with patch.object(
            xbot_tools.xbot_worker, "generate_reply", return_value=draft
        ):
            out = json.loads(
                xbot_tools._tool_process_event(
                    {"event": _event()}, _profile_home=self.td
                )
            )
        self.assertFalse(out.get("abstained"))
        self.assertNotIn("@evil", out["draft"])
        self.assertEqual(out["draft"], "NO_REPLY is not a sentinel 🤖 automated reply")
        with patch.dict(
            os.environ,
            {"XBOT_REPLY_SIGNATURE": "bad @handle example.com"},
            clear=False,
        ), patch.object(
            xbot_tools.xbot_worker, "generate_reply", return_value="hello"
        ):
            unsigned = json.loads(
                xbot_tools._tool_process_event(
                    {"event": _event()}, _profile_home=self.td
                )
            )
        self.assertEqual(unsigned["draft"], "hello")


if __name__ == "__main__":
    unittest.main()
