"""Tests for the reply-outcome tag parser."""
import importlib.util
import os
import sys
import unittest

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _load(name):
    path = os.path.join(HERE, f"{name}.py")
    spec = importlib.util.spec_from_file_location(f"{name}_under_test", path)
    module = importlib.util.module_from_spec(spec)
    # Register before exec: dataclasses resolves string annotations (from the
    # module's ``from __future__ import annotations``) via sys.modules.
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


xbot_reply_outcome = _load("xbot_reply_outcome")


class ReplyOutcomeTest(unittest.TestCase):
    def test_plain_text_is_unclassified_and_trimmed(self):
        result = xbot_reply_outcome.read_reply_outcome("  Just a reply.  ")
        self.assertEqual(result.outcome, "unclassified")
        self.assertEqual(result.text, "Just a reply.")

    def test_success_tag_is_removed(self):
        result = xbot_reply_outcome.read_reply_outcome("[[x_success]] Answer.")
        self.assertEqual(result.outcome, "success")
        self.assertEqual(result.text, "Answer.")

    def test_failure_tag_is_removed(self):
        result = xbot_reply_outcome.read_reply_outcome("[[x_failure]] no")
        self.assertEqual(result.outcome, "failure")
        self.assertEqual(result.text, "no")

    def test_failure_is_sticky_regardless_of_order(self):
        for text in (
            "[[x_success]] [[x_failure]] body",
            "[[x_failure]] [[x_success]] body",
        ):
            with self.subTest(text=text):
                result = xbot_reply_outcome.read_reply_outcome(text)
                self.assertEqual(result.outcome, "failure")
                self.assertEqual(result.text, "body")

    def test_unicode_case_homoglyph_failure_markers_stay_failure(self):
        # re.IGNORECASE matches Unicode simple-case equivalents (dotless i,
        # dotted capital I), so classification must branch on the matched
        # alternative, not on lowercasing the matched spelling.
        for text in ("[[x_fa\u0131lure]] no", "[[x_fa\u0130lure]] no"):
            with self.subTest(text=text):
                result = xbot_reply_outcome.read_reply_outcome(text)
                self.assertEqual(result.outcome, "failure")
                self.assertEqual(result.text, "no")

    def test_case_and_internal_whitespace_variants_are_recognized(self):
        cases = {
            "[[X_SUCCESS]] Answer.": ("success", "Answer."),
            "[[ x_failure ]] no": ("failure", "no"),
            "[[x_success ]] yes": ("success", "yes"),
            "[[ X_Failure]] nope": ("failure", "nope"),
        }
        for text, expected in cases.items():
            with self.subTest(text=text):
                result = xbot_reply_outcome.read_reply_outcome(text)
                self.assertEqual((result.outcome, result.text), expected)

    def test_multiple_tags_removed_and_unknown_tags_kept(self):
        result = xbot_reply_outcome.read_reply_outcome(
            "[[x_other]] alpha [[x_success]] beta [[ x_success ]] gamma"
        )
        self.assertEqual(result.outcome, "success")
        self.assertEqual(result.text, "[[x_other]] alpha  beta  gamma")

    def test_tags_only_produce_empty_text(self):
        result = xbot_reply_outcome.read_reply_outcome(" [[x_failure]] [[x_success]] ")
        self.assertEqual(result.outcome, "failure")
        self.assertEqual(result.text, "")

    def test_unknown_tag_does_not_affect_outcome(self):
        result = xbot_reply_outcome.read_reply_outcome("[[x_other]] text")
        self.assertEqual(result.outcome, "unclassified")
        self.assertEqual(result.text, "[[x_other]] text")

    def test_non_string_input_raises_type_error(self):
        for bad in (None, 123, b"[[x_success]] hi", ["text"]):
            with self.subTest(bad=bad):
                with self.assertRaises(TypeError):
                    xbot_reply_outcome.read_reply_outcome(bad)

    def test_result_is_frozen(self):
        result = xbot_reply_outcome.read_reply_outcome("[[x_success]] hi")
        with self.assertRaises(Exception):
            result.outcome = "failure"


if __name__ == "__main__":
    unittest.main()
