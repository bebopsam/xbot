"""Tests for the X reply-length backstop (prompt budget + transform hook)."""
import importlib.util
import os
import unittest

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _load(name):
    path = os.path.join(HERE, f"{name}.py")
    spec = importlib.util.spec_from_file_location(f"{name}_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


xbot_reply_length = _load("xbot_reply_length")


class TrimToBudgetTest(unittest.TestCase):
    def test_short_text_is_unchanged(self):
        text = "A short reply."
        self.assertEqual(xbot_reply_length.trim_to_budget(text), text)

    def test_overlong_text_is_trimmed_at_the_last_sentence(self):
        text = "First sentence. Second sentence. Third sentence that runs on and on and on."
        trimmed = xbot_reply_length.trim_to_budget(text, 40)
        self.assertLessEqual(len(trimmed), 40)
        self.assertTrue(trimmed.endswith("."))
        self.assertNotIn("…", trimmed)
        self.assertTrue(text.startswith(trimmed))

    def test_overlong_text_without_a_sentence_ends_on_a_word_boundary(self):
        text = "word " * 100
        trimmed = xbot_reply_length.trim_to_budget(text, 50)
        self.assertLessEqual(len(trimmed), 50)
        self.assertFalse(trimmed.endswith(" "))
        self.assertTrue(text.startswith(trimmed.rstrip(".")))

    def test_trimmed_reply_never_ends_mid_word(self):
        text = "A" * 300
        trimmed = xbot_reply_length.trim_to_budget(text, 100)
        self.assertLessEqual(len(trimmed), 100)
        self.assertTrue(trimmed.endswith("."))

    def test_empty_text_is_unchanged(self):
        self.assertEqual(xbot_reply_length.trim_to_budget(""), "")


class TransformHookTest(unittest.TestCase):
    def test_non_x_platform_is_untouched(self):
        text = "word " * 100
        self.assertIsNone(
            xbot_reply_length.transform_llm_output(text, platform="matrix")
        )
        self.assertIsNone(xbot_reply_length.transform_llm_output(text, platform="cli"))
        self.assertIsNone(xbot_reply_length.transform_llm_output(text, platform=""))

    def test_x_platform_within_budget_is_untouched(self):
        text = "A perfectly short reply."
        self.assertIsNone(xbot_reply_length.transform_llm_output(text, platform="x"))

    def test_x_platform_over_budget_is_trimmed(self):
        text = "First sentence here. " + ("padding words " * 40)
        result = xbot_reply_length.transform_llm_output(text, platform="x")
        self.assertIsNotNone(result)
        self.assertLessEqual(len(result), 280)
        self.assertNotIn("…", result)
        self.assertTrue(result.endswith("."))
        self.assertTrue(text.startswith(result.rstrip(".")))

    def test_x_platform_trim_prefers_a_complete_sentence(self):
        text = (
            "A wall-mounted TV showing the PlayStation menu with God of War lit up "
            "above a standing desk, three monitors all synced to the same Kylo Ren "
            "red-saber wallpaper, a backlit keyboard and oversized mousepad on top, "
            "and an RGB-glowing PC humming underneath. A second complete sentence here."
        )
        result = xbot_reply_length.transform_llm_output(text, platform="x")
        self.assertIsNotNone(result)
        self.assertLessEqual(len(result), 280)
        self.assertTrue(result.endswith("."))
        self.assertNotIn("…", result)

    def test_empty_and_non_string_input_is_untouched(self):
        self.assertIsNone(xbot_reply_length.transform_llm_output("", platform="x"))
        self.assertIsNone(xbot_reply_length.transform_llm_output(None, platform="x"))

    def test_hook_never_raises_on_bad_input(self):
        self.assertIsNone(xbot_reply_length.transform_llm_output(12345, platform="x"))

    def test_rule_text_states_the_exact_budget(self):
        rule = xbot_reply_length.reply_length_rule()
        self.assertIn("hard budget of exactly 280 characters total", rule)
        self.assertIn("200-240", rule)


if __name__ == "__main__":
    unittest.main()
