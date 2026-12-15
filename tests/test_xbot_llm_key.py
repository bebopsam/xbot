"""Tests for LLM key resolution (literal vs env-named)."""
import os
import sys
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_worker  # noqa: E402


class LlmKeyTest(unittest.TestCase):
    def test_literal_key_wins(self):
        with mock.patch.dict(
            os.environ,
            {"XBOT_LLM_API_KEY": "literal", "XBOT_LLM_API_KEY_ENV": "RELAY_TOKEN", "RELAY_TOKEN": "injected"},
        ):
            self.assertEqual(xbot_worker.llm_api_key(), "literal")

    def test_named_env_is_used(self):
        with mock.patch.dict(
            os.environ,
            {"XBOT_LLM_API_KEY": "", "XBOT_LLM_API_KEY_ENV": "RELAY_TOKEN", "RELAY_TOKEN": "injected"},
        ):
            self.assertEqual(xbot_worker.llm_api_key(), "injected")

    def test_missing_everything_is_empty(self):
        with mock.patch.dict(
            os.environ,
            {"XBOT_LLM_API_KEY": "", "XBOT_LLM_API_KEY_ENV": "", "RELAY_TOKEN": "injected"},
        ):
            self.assertEqual(xbot_worker.llm_api_key(), "")


if __name__ == "__main__":
    unittest.main()
