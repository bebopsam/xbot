"""Tests for the X reply-length backstop (prompt budget + transform hook)."""
import importlib.util
import os
import tempfile
import unicodedata
import unittest
from unittest.mock import patch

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

    def test_retokenizing_suffix_candidates_stay_within_budget(self):
        for text in (
            "A" * 267 + ")example.com.x",
            "A" * 265 + ")example.com.qzr",
        ):
            with self.subTest(text=text[-20:]):
                trimmed = xbot_reply_length.trim_to_budget(text, 280)
                self.assertLessEqual(
                    xbot_reply_length.weighted_length(trimmed), 280
                )
                self.assertTrue(text.startswith(trimmed.rstrip(".")))
                hooked = xbot_reply_length.transform_llm_output(
                    text, platform="x"
                )
                if hooked is not None:
                    self.assertLessEqual(
                        xbot_reply_length.weighted_length(hooked), 280
                    )

    def test_weighted_prefix_never_exceeds_its_own_limit(self):
        for text in (
            "example.com.x",
            "example.comx",
            "A" * 267 + ")example.com.x",
            "A" * 265 + ")example.com.qzr",
        ):
            for limit in (5, 11, 40, 279):
                with self.subTest(text=text[-15:], limit=limit):
                    prefix = xbot_reply_length.weighted_prefix(text, limit)
                    self.assertTrue(text.startswith(prefix))
                    self.assertLessEqual(
                        xbot_reply_length.weighted_length(prefix), limit
                    )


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
        self.assertIn("NO_REPLY", rule)


class WeightedLengthTest(unittest.TestCase):
    def test_ascii_default_weight_is_one(self):
        self.assertEqual(xbot_reply_length.weighted_length("hello"), 5)
        self.assertEqual(xbot_reply_length.weighted_length("a b!"), 4)

    def test_http_https_and_www_urls_weigh_23(self):
        for url in (
            "https://example.com/" + "a" * 200,
            "http://example.com/x",
            "www.example.com/path",
        ):
            self.assertEqual(xbot_reply_length.weighted_length(url), 23, url)
        # Sentence punctuation outside the URL is not absorbed into its weight.
        self.assertEqual(
            xbot_reply_length.weighted_length("Read https://example.com/x."),
            5 + 23 + 1,
        )


    def test_bare_domains_weigh_23_and_are_stripped(self):
        for domain in (
            "example.com",
            "sub.example.co.uk",
            "x.io",
            "foo.dev",
            "example.museum",
            "example.sh",
            "example.py",
            "example.md",
            "example.rs",
            "example.so",
            "example.xn--p1ai",
            "example.com/path?x=y",
            "example.com/path?x=y#frag",
        ):
            self.assertEqual(xbot_reply_length.weighted_length(domain), 23, domain)
            self.assertTrue(xbot_reply_length.has_url("see " + domain))
            self.assertEqual(
                xbot_reply_length.strip_urls("see " + domain + " ok"),
                "see  ok",
                domain,
            )
        self.assertEqual(
            xbot_reply_length.weighted_length("see example.com/path?x=y."),
            4 + 23 + 1,
        )
        self.assertEqual(
            xbot_reply_length.strip_urls("example.com/path?x=y."), "."
        )
        self.assertTrue(xbot_reply_length.has_url("README.md"))
        self.assertFalse(xbot_reply_length.has_url("README.txt"))
        self.assertFalse(xbot_reply_length.has_url("Node.js"))
        self.assertFalse(xbot_reply_length.has_url("file.txt"))
        self.assertFalse(xbot_reply_length.has_url("e.g."))
        self.assertEqual(xbot_reply_length.strip_urls("keep README.txt"), "keep README.txt")

    def test_file_extensions_and_unknown_tlds_are_not_urls(self):
        for name in (
            "photo.webp",
            "script.rb",
            "mod.lua",
            "nb.ipynb",
            "index.php",
            "notes.rtf",
            "example.zz",
            "example.xn--zz",
            "archive.zip",
            "Main.java",
            "bundle.tar",
            "file.gz",
            "file.tgz",
            "main.go",
        ):
            with self.subTest(name=name):
                self.assertFalse(xbot_reply_length.has_url(name))
                self.assertFalse(xbot_reply_length.has_url("see " + name + " ok"))
                self.assertEqual(
                    xbot_reply_length.strip_urls("see " + name + " ok"),
                    "see " + name + " ok",
                )

    def test_scheme_and_www_always_span_userinfo_or_invalid_hosts(self):
        cases = (
            "https://example.com@evil.com",
            "https://example.com+x",
            "https://example.comX",
            "https://example.com:80@evil.com",
            "https://user:pass@example.com/path?x=1",
            "www.example.com@evil.com",
            "www.example.com+x",
            "http://example.com:80X",
        )
        for token in cases:
            with self.subTest(token=token):
                self.assertEqual(xbot_reply_length.weighted_length(token), 23)
                self.assertTrue(xbot_reply_length.has_url(token))
                spans = xbot_reply_length._url_spans(token)
                self.assertEqual(
                    [token[start:end] for start, end in spans], [token]
                )
                self.assertEqual(
                    xbot_reply_length.strip_urls("x " + token + " y"), "x  y"
                )
        token = "https://example.com@evil.com"
        self.assertEqual(
            xbot_reply_length.weighted_prefix(token + " tail", 23), token
        )
        self.assertEqual(
            xbot_reply_length.weighted_prefix(token + " tail", 22), ""
        )
        text = "A" * 258 + " " + token
        trimmed = xbot_reply_length.trim_to_budget(text, 280)
        self.assertLessEqual(xbot_reply_length.weighted_length(trimmed), 280)
        self.assertNotIn("https://exa", trimmed)
        for sig in (
            "https://example.com@evil.com",
            "www.example.com@evil.com",
            "see https://example.com+x",
        ):
            with self.subTest(sig=sig):
                self.assertEqual(xbot_reply_length.validate_reply_signature(sig), "")

    def test_scheme_fallback_spans_non_latin_idn_and_userinfo(self):
        cases = (
            "https://пример.рф@evil.com",
            "https://пример.рф:80X",
            "www.пример.рф@evil.com",
            "https://用户:pass@例子.中国/path",
        )
        for token in cases:
            with self.subTest(token=token):
                self.assertEqual(xbot_reply_length.weighted_length(token), 23)
                self.assertTrue(xbot_reply_length.has_url(token))
                spans = xbot_reply_length._url_spans(token)
                self.assertEqual(
                    [token[start:end] for start, end in spans], [token]
                )
                self.assertEqual(
                    xbot_reply_length.strip_urls("x " + token + " y"), "x  y"
                )
                self.assertEqual(
                    xbot_reply_length.weighted_prefix(token + " tail", 23),
                    token,
                )
                self.assertEqual(
                    xbot_reply_length.weighted_prefix(token + " tail", 22), ""
                )
                self.assertEqual(
                    xbot_reply_length.validate_reply_signature(
                        "see " + token
                    ),
                    "",
                )

    def test_valid_punycode_tlds_only(self):
        self.assertTrue(xbot_reply_length.has_url("example.xn--p1ai"))
        self.assertEqual(xbot_reply_length.weighted_length("example.xn--p1ai"), 23)
        for name in (
            "example.xn--bcher-kva",
            "example.xn--zz",
            "example.xn--abcdefghijklmnop",
            "example.xn--aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        ):
            with self.subTest(name=name):
                self.assertFalse(xbot_reply_length.has_url(name))
                self.assertEqual(
                    xbot_reply_length.weighted_length(name), len(name)
                )
                self.assertEqual(
                    xbot_reply_length.strip_urls("see " + name + " ok"),
                    "see " + name + " ok",
                )

    def test_bare_and_scheme_port_rules_match_twitter_text(self):
        cases = {
            "example.com:80": (26, ["example.com"]),
            "example.com:" + "1" * 100: (
                124,
                ["example.com"],
            ),
            "example.com:80?x=1": (30, ["example.com"]),
            "example.com:80#frag": (31, ["example.com"]),
            "example.com:80/": (23, ["example.com:80/"]),
            "example.com:80/path": (23, ["example.com:80/path"]),
            "https://example.com:80": (23, ["https://example.com:80"]),
            "https://example.com:80?x=1": (
                23,
                ["https://example.com:80?x=1"],
            ),
            "https://example.com:80#frag": (
                28,
                ["https://example.com:80"],
            ),
            "https://example.com:80/": (23, ["https://example.com:80/"]),
            "https://example.com:80/path": (
                23,
                ["https://example.com:80/path"],
            ),
        }
        for text, (weight, urls) in cases.items():
            with self.subTest(text=text):
                self.assertEqual(xbot_reply_length.weighted_length(text), weight)
                spans = xbot_reply_length._url_spans(text)
                self.assertEqual(
                    [text[start:end] for start, end in spans], urls
                )

    def test_tld_backtracking_boundaries_and_bare_idn(self):
        cases = {
            "example.com.zz": (26, True, ["example.com"]),
            "example.com.a": (25, True, ["example.com"]),
            "example.com.unknowntld": (34, True, ["example.com"]),
            "example.рф": (23, True, ["example.рф"]),
            "пример.рф": (9, False, []),
            "example.com@evil.com": (20, False, []),
            "example.com+x": (13, False, []),
            "example.com-": (12, False, []),
            "example.comX": (12, False, []),
            "example.comX.com": (23, True, ["example.comX.com"]),
            "https://example.com.zz": (26, True, ["https://example.com"]),
            "https://example.com@evil.com": (23, True, ["https://example.com@evil.com"]),
            "https://example.com+x": (23, True, ["https://example.com+x"]),
            "https://example.comX": (23, True, ["https://example.comX"]),
            "https://example.рф": (23, True, ["https://example.рф"]),
            "https://пример.рф": (23, True, ["https://пример.рф"]),
        }
        for text, (weight, is_url, urls) in cases.items():
            with self.subTest(text=text):
                self.assertEqual(xbot_reply_length.weighted_length(text), weight)
                self.assertEqual(xbot_reply_length.has_url(text), is_url)
                spans = xbot_reply_length._url_spans(text)
                self.assertEqual(
                    [text[start:end] for start, end in spans], urls
                )

    def test_url_spans_stop_at_cjk_emoji_and_non_url_punctuation(self):
        self.assertEqual(
            xbot_reply_length.weighted_length("请访问 https://example.com，谢谢"), 36
        )
        self.assertEqual(
            xbot_reply_length.strip_urls("请访问 https://example.com，谢谢"),
            "请访问 ，谢谢",
        )
        self.assertEqual(
            xbot_reply_length.weighted_length("看https://example.com很好"), 29
        )
        self.assertEqual(
            xbot_reply_length.strip_urls("看https://example.com很好"), "看很好"
        )
        self.assertEqual(
            xbot_reply_length.weighted_length("https://example.com😀ok"), 27
        )
        self.assertEqual(
            xbot_reply_length.strip_urls("https://example.com😀ok"), "😀ok"
        )
        self.assertEqual(
            xbot_reply_length.weighted_length("see https://example.com)next"), 32
        )
        self.assertEqual(
            xbot_reply_length.strip_urls("see https://example.com)next"),
            "see )next",
        )
        self.assertEqual(
            xbot_reply_length.weighted_length(
                "see https://en.wikipedia.org/wiki/Primer_(film) ok"
            ),
            30,
        )
        self.assertEqual(
            xbot_reply_length.strip_urls(
                "see https://example.com/path_(x)) ok"
            ),
            "see ) ok",
        )
        self.assertTrue(xbot_reply_length.has_url("bücher.de"))
        self.assertEqual(xbot_reply_length.weighted_length("bücher.de"), 23)
        self.assertEqual(xbot_reply_length.strip_urls("see bücher.de ok"), "see  ok")

    def test_invalid_url_like_tokens_are_counted_conservatively(self):
        for token in ("https://", "http://", "http:/", "www."):
            self.assertEqual(
                xbot_reply_length.weighted_length(token), 23, token
            )
            self.assertTrue(xbot_reply_length.has_url(token), token)
            self.assertEqual(xbot_reply_length.strip_urls("x " + token), "x ")

    def test_adjacent_word_does_not_turn_into_a_url(self):
        text = "xhttps://example"
        self.assertFalse(xbot_reply_length.has_url(text))
        self.assertEqual(xbot_reply_length.weighted_length(text), len(text))

    def test_cjk_hangul_japanese_korean_weigh_two(self):
        self.assertEqual(xbot_reply_length.weighted_length("你好"), 4)
        self.assertEqual(xbot_reply_length.weighted_length("안녕"), 4)
        self.assertEqual(xbot_reply_length.weighted_length("こんにちは"), 10)
        self.assertEqual(xbot_reply_length.weighted_length("漢字"), 4)

    def test_emoji_and_clusters_weigh_two(self):
        self.assertEqual(xbot_reply_length.weighted_length("😀"), 2)
        self.assertEqual(xbot_reply_length.weighted_length("👨‍👩‍👧‍👦"), 2)
        self.assertEqual(xbot_reply_length.weighted_length("🇺🇸"), 2)
        self.assertEqual(xbot_reply_length.weighted_length("1\ufe0f\u20e3"), 2)

    def test_emoji_tag_sequences_require_cancel_tag(self):
        base = "\U0001F3F4"
        tag_g = "\U000E0067"
        tag_b = "\U000E0062"
        cancel = "\U000E007F"
        self.assertEqual(
            xbot_reply_length.weighted_length(base + tag_g + tag_b + cancel), 2
        )
        self.assertEqual(
            xbot_reply_length.weighted_length(base + tag_g + "\U000E007E" + cancel),
            2,
        )
        self.assertEqual(
            xbot_reply_length.weighted_length(base + tag_g + tag_b), 6
        )
        self.assertEqual(xbot_reply_length.weighted_length(base), 2)
        self.assertEqual(
            xbot_reply_length.weighted_length(base + cancel), 4
        )
        self.assertEqual(
            xbot_reply_length.weighted_length(base + "\U000E001F"), 4
        )

    def test_default_ignorable_marks_do_not_bypass_screening(self):
        for mark in ("\u034f", "\ufe0f", "\U000E0100"):
            with self.subTest(mark=hex(ord(mark))):
                for value in (
                    "pass" + mark + "word: abcdef123456",
                    "to" + mark + "ken: abc123456",
                    "sk-" + mark + "abcdefghijklmnop",
                    "Bearer" + mark + " abcdefghijklmnopqrstuvwxyz",
                    "xai_" + mark + "key: abcdef123456",
                    "-----BEGI" + mark + "N PRIVATE KEY-----",
                ):
                    with self.subTest(value=value[:16]):
                        self.assertTrue(
                            xbot_reply_length.contains_secret_like(value)
                        )
                for sig in (
                    "Exam" + mark + "ple.com automated reply",
                    "see https://exam" + mark + "ple.com",
                    "my @ali" + mark + "ce automated reply",
                    "to" + mark + "ken: abc123456",
                    "sk-" + mark + "abcdefghijklmnop",
                ):
                    with self.subTest(sig=sig[:20]):
                        self.assertEqual(
                            xbot_reply_length.validate_reply_signature(sig), ""
                        )

    def test_vs15_not_emoji_and_only_vs16_collapses_recognized_bases(self):
        cases = {
            "☺\ufe0e": 4,
            "☺\ufe0f": 2,
            "©\ufe0e": 3,
            "©\ufe0f": 2,
            "®\ufe0e": 3,
            "®\ufe0f": 2,
            "↔\ufe0e": 4,
            "↔\ufe0f": 2,
            "1\ufe0e\u20e3": 5,
            "1\ufe0f\u20e3": 2,
            "⏰\ufe0f": 4,
            "⏰\ufe0e": 4,
            "✅\ufe0f": 4,
            "❤\ufe0f": 2,
            "❤\ufe0e": 4,
            "#\ufe0e\u20e3": 5,
            "#\ufe0f\u20e3": 2,
        }
        for text, weight in cases.items():
            with self.subTest(text=repr(text)):
                self.assertEqual(xbot_reply_length.weighted_length(text), weight)

    def test_combining_marks_weigh_one_and_stay_attached(self):
        self.assertEqual(xbot_reply_length.weighted_length("e\u0301"), 1)
        self.assertEqual(
            xbot_reply_length.weighted_length("a" + "\u0301" * 500), 500
        )
        trimmed = xbot_reply_length.trim_to_budget("e\u0301" * 300, 5)
        self.assertLessEqual(xbot_reply_length.weighted_length(trimmed), 5)
        self.assertFalse(unicodedata.combining(trimmed[0]))
        self.assertTrue(trimmed.rstrip(".").endswith("e\u0301"))

    def test_twitter_text_v3_default_weight_nfc_and_zwj(self):
        self.assertEqual(
            xbot_reply_length.weighted_length("a" + "\u200d" * 998 + "b"), 1000
        )
        self.assertEqual(xbot_reply_length.weighted_length("…" * 100), 200)
        self.assertEqual(
            xbot_reply_length.weighted_length("\u1112\u1161\u11ab"), 2
        )
        self.assertEqual(xbot_reply_length.weighted_length("한"), 2)

    def test_trim_to_budget_enforces_weighted_limit_for_cjk(self):
        text = "你" * 200
        trimmed = xbot_reply_length.trim_to_budget(text)
        self.assertLessEqual(xbot_reply_length.weighted_length(trimmed), 280)
        self.assertLessEqual(len(trimmed), 140)

    def test_trim_to_budget_keeps_zwj_cluster_intact(self):
        cluster = "👨‍👩‍👧‍👦"
        text = "a" + cluster + "b" * 200
        trimmed = xbot_reply_length.trim_to_budget(text, 5)
        self.assertTrue(trimmed.startswith("a" + cluster))
        self.assertNotIn("\u200d", trimmed.replace(cluster, ""))
        self.assertLessEqual(xbot_reply_length.weighted_length(trimmed), 5)

    def test_trim_to_budget_counts_url_as_23(self):
        url = "https://example.com/" + "a" * 400
        text = "See " + url
        self.assertEqual(xbot_reply_length.weighted_length(text), 4 + 23)
        self.assertEqual(xbot_reply_length.trim_to_budget(text), text)

    def test_transform_hook_trims_weighted_but_codepoint_short_cjk(self):
        text = "你" * 200  # 200 code points, 400 weighted
        self.assertLessEqual(len(text), 280)
        result = xbot_reply_length.transform_llm_output(text, platform="x")
        self.assertIsNotNone(result)
        self.assertLessEqual(xbot_reply_length.weighted_length(result), 280)
        self.assertLessEqual(len(result), 280)

    def test_transform_hook_keeps_exact_abstain_sentinel_unchanged(self):
        self.assertIsNone(
            xbot_reply_length.transform_llm_output(" NO_REPLY\n", platform="x")
        )

    def test_transform_hook_sentinel_guard_bypasses_overbudget_trim(self):
        # Leading whitespace makes this >280 weighted but still an exact sentinel
        # after stripping. The guard must return None without calling trim.
        text = " " * 300 + "NO_REPLY"
        self.assertGreater(xbot_reply_length.weighted_length(text), 280)
        with patch.object(
            xbot_reply_length, "trim_to_budget", return_value="TRUNCATED"
        ) as trim:
            self.assertIsNone(
                xbot_reply_length.transform_llm_output(text, platform="x")
            )
        trim.assert_not_called()

    def test_trim_does_not_cut_inside_url(self):
        url = "https://example.com/a.b?c=d"
        text = "x" * 40 + " " + url + " " + ("y" * 100)
        trimmed = xbot_reply_length.trim_to_budget(text, 70)
        self.assertIn(url, trimmed)
        self.assertNotIn("example.", trimmed.replace(url, ""))
        self.assertLessEqual(xbot_reply_length.weighted_length(trimmed), 70)


class SignatureTest(unittest.TestCase):
    def test_valid_signature_is_accepted(self):
        self.assertEqual(
            xbot_reply_length.validate_reply_signature("  🤖 automated reply  "),
            "🤖 automated reply",
        )
        self.assertEqual(xbot_reply_length.validate_reply_signature(""), "")
        self.assertEqual(xbot_reply_length.validate_reply_signature(None), "")

    def test_control_bidi_secret_and_oversized_signatures_are_rejected(self):
        invalid = [
            "line1\nline2",
            "carriage\rreturn",
            "tab\there",
            "evil\u202esig",
            "Bearer abcdefghijklmnop",
            "api_key=abcdef123456",
            "sk-abcdefghijklmnop",
            "a" * 61,
            "a" * 1001,
            "secret token: abcdef1234567890",
            "\u0301" * 121,
            "by @other",
            "🤖 https://example.com/s",
            "see example.com",
            "NO_REPLY",
        ]
        for value in invalid:
            with self.subTest(value=value[:20]):
                self.assertEqual(xbot_reply_length.validate_reply_signature(value), "")

    def test_signature_key_prefix_false_positives_stay_valid(self):
        for value in ("task_manager2024", "desk_automation", "normal text"):
            self.assertEqual(
                xbot_reply_length.validate_reply_signature(value), value
            )
        self.assertEqual(
            xbot_reply_length.validate_reply_signature("sk-abcdefghijkl"), ""
        )

    def test_signature_is_read_from_env_at_call_time(self):
        with patch.dict(os.environ, {"XBOT_REPLY_SIGNATURE": "sig one"}, clear=False):
            self.assertEqual(xbot_reply_length.reply_signature(), "sig one")
        with patch.dict(os.environ, {"XBOT_REPLY_SIGNATURE": "sig two"}, clear=False):
            self.assertEqual(xbot_reply_length.reply_signature(), "sig two")
        with patch.dict(os.environ, {"XBOT_REPLY_SIGNATURE": "bad\nsig"}, clear=False):
            self.assertEqual(xbot_reply_length.reply_signature(), "")
        self.assertEqual(
            xbot_reply_length.resolve_signature({"reply_signature": "cfg sig"}),
            "cfg sig",
        )

    def test_compose_appends_once_and_preserves_budget(self):
        signature = "🤖 automated reply"
        self.assertEqual(
            xbot_reply_length.compose_signed_reply("hello", signature),
            "hello " + signature,
        )
        already = "hello " + signature
        self.assertEqual(
            xbot_reply_length.compose_signed_reply(already, signature), already
        )
        trimmed = xbot_reply_length.compose_signed_reply("word " * 100, signature)
        self.assertTrue(trimmed.endswith(" " + signature))
        self.assertEqual(trimmed.count(signature), 1)
        self.assertLessEqual(xbot_reply_length.weighted_length(trimmed), 280)

    def test_compose_deduplicates_overlong_body_ending_with_signature(self):
        signature = "🤖 automated reply"
        body = ("word " * 100) + signature
        result = xbot_reply_length.compose_signed_reply(body, signature)
        self.assertEqual(result.count(signature), 1)
        self.assertTrue(result.endswith(" " + signature))
        self.assertLessEqual(xbot_reply_length.weighted_length(result), 280)

    def test_signature_suffix_tolerates_trailing_invisible_and_emoji_vs(self):
        signature = "🤖 automated reply"
        for marker in ("\u200b", "\ufe0f", "\u034f", "\u200d"):
            text = "hello " + signature + marker
            with self.subTest(marker=repr(marker)):
                self.assertEqual(
                    xbot_reply_length.split_signature_suffix(text, signature),
                    ("hello", True),
                )
                self.assertEqual(
                    xbot_reply_length.compose_signed_reply(text, signature),
                    "hello " + signature,
                )
                self.assertTrue(
                    xbot_reply_length.is_abstain_reply(
                        "NO_REPLY " + signature + marker, signature
                    )
                )
        vs_sig = "⚠️ important"
        for marker in ("\u200b", "\ufe0f", "\u034f"):
            with self.subTest(vs_marker=repr(marker)):
                text = "hello ⚠︎ important" + marker
                self.assertEqual(
                    xbot_reply_length.split_signature_suffix(text, vs_sig),
                    ("hello", True),
                )
                self.assertEqual(
                    xbot_reply_length.compose_signed_reply(text, vs_sig),
                    "hello " + vs_sig,
                )
                self.assertTrue(
                    xbot_reply_length.is_abstain_reply(
                        "NO_REPLY ⚠︎ important" + marker, vs_sig
                    )
                )
        self.assertEqual(
            xbot_reply_length.split_signature_suffix("hello ❤️", "AI"),
            ("hello ❤️", False),
        )
        self.assertEqual(
            xbot_reply_length.split_signature_suffix("hello ❤️", "❤"),
            ("hello ❤️", False),
        )
        self.assertEqual(
            xbot_reply_length.split_signature_suffix("hello ❤︎", "❤️"),
            ("hello", True),
        )
        self.assertEqual(
            xbot_reply_length.compose_signed_reply("hello ❤️", "❤️"),
            "hello ❤️",
        )
        self.assertEqual(
            xbot_reply_length.compose_signed_reply("hello ❤︎", "❤️"),
            "hello ❤️",
        )
        self.assertEqual(
            xbot_reply_length.split_signature_suffix(
                "hello 1️⃣\u200b", "1️⃣"
            ),
            ("hello", True),
        )
        flag = (
            "\U0001F3F4\U000E0067\U000E0062\U000E0065"
            "\U000E006E\U000E0067\U000E007F"
        )
        self.assertEqual(
            xbot_reply_length.split_signature_suffix(
                "hello " + flag + "\u200b", flag
            ),
            ("hello", True),
        )
        for combining_sig in ("Cafe\u0301", "नमस्ते", "A\u20e3"):
            with self.subTest(combining_sig=combining_sig):
                self.assertEqual(
                    xbot_reply_length.split_signature_suffix(
                        "hello " + combining_sig, combining_sig
                    ),
                    ("hello", True),
                )
                self.assertEqual(
                    xbot_reply_length.compose_signed_reply(
                        "hello " + combining_sig, combining_sig
                    ),
                    "hello " + combining_sig,
                )
                self.assertTrue(
                    xbot_reply_length.is_abstain_reply(
                        "NO_REPLY " + combining_sig, combining_sig
                    )
                )
                for marker in ("\u200b", "\u034f", "\ufe0f"):
                    with self.subTest(marker=repr(marker)):
                        text = "hello " + combining_sig + marker
                        self.assertEqual(
                            xbot_reply_length.split_signature_suffix(
                                text, combining_sig
                            ),
                            ("hello", True),
                        )
                        self.assertEqual(
                            xbot_reply_length.compose_signed_reply(
                                text, combining_sig
                            ),
                            "hello " + combining_sig,
                        )
                        self.assertTrue(
                            xbot_reply_length.is_abstain_reply(
                                "NO_REPLY " + combining_sig + marker,
                                combining_sig,
                            )
                        )
        for emoji_sig in ("🤖", "❤️"):
            for marker in ("\u034f", "\u0301", "\ufe0f", "\u200b"):
                with self.subTest(emoji_sig=emoji_sig, marker=repr(marker)):
                    self.assertEqual(
                        xbot_reply_length.split_signature_suffix(
                            "NO_REPLY " + emoji_sig + marker, emoji_sig
                        ),
                        ("NO_REPLY", True),
                    )
                    self.assertTrue(
                        xbot_reply_length.is_abstain_reply(
                            "NO_REPLY " + emoji_sig + marker, emoji_sig
                        )
                    )
        self.assertEqual(
            xbot_reply_length.split_signature_suffix("hello AI\u0301", "AI"),
            ("hello AI\u0301", False),
        )
        self.assertEqual(
            xbot_reply_length.compose_signed_reply(
                "I love cafe\u0301", "cafe"
            ),
            "I love cafe\u0301 cafe",
        )
        for text in (
            "NO_REPLY\u200b AI\u0301",
            "NO_REPLY\ufe0f AI\u0301",
            "NO_REPL\u0301Y AI\u0301",
        ):
            with self.subTest(signed_sentinel=repr(text)):
                self.assertEqual(
                    xbot_reply_length.split_signature_suffix(text, "AI"),
                    ("NO_REPLY", True),
                )
                self.assertTrue(
                    xbot_reply_length.is_abstain_reply(text, "AI")
                )

    def test_signature_suffix_requires_exact_appended_separator(self):
        self.assertEqual(
            xbot_reply_length.compose_signed_reply("OpenAI", "AI"), "OpenAI AI"
        )
        self.assertEqual(
            xbot_reply_length.compose_signed_reply("Great!", "!"), "Great! !"
        )
        self.assertEqual(
            xbot_reply_length.compose_signed_reply("I am a chatbot", "bot"),
            "I am a chatbot bot",
        )
        self.assertEqual(
            xbot_reply_length.split_signature_suffix("OpenAI", "AI"), ("OpenAI", False)
        )
        self.assertEqual(
            xbot_reply_length.split_signature_suffix("hello AI", "AI"),
            ("hello", True),
        )
        self.assertEqual(
            xbot_reply_length.split_signature_suffix(" AI", "AI"), (" AI", False)
        )
        self.assertEqual(
            xbot_reply_length.compose_signed_reply("hello 🤖 automated reply", "🤖 automated reply"),
            "hello 🤖 automated reply",
        )

    def test_zwj_obfuscated_secret_signature_rejected_but_emoji_zwj_allowed(self):
        for value in (
            "to\u200dken: abc123456",
            "sk-\u200dabcdefghijklmnop",
            "api\u200d_key=abcdef123456",
            "xai_\u200dkey: abcdef123456",
            "xai_key: abcdef123456",
            "cookie: abcdef123456",
            "coo\u200dkie: abcdef123456",
            "-----BEGIN PRIVATE KEY-----",
            "A" * 41,
        ):
            with self.subTest(value=value[:20]):
                self.assertEqual(
                    xbot_reply_length.validate_reply_signature(value), ""
                )
        emoji_sig = "👨‍👩‍👧‍👦 automated reply"
        self.assertEqual(
            xbot_reply_length.validate_reply_signature(emoji_sig), emoji_sig
        )

    def test_raw_and_joined_secret_representations_screen_consistently(self):
        for value in (
            "a\u200dtoken: abcdef123456",
            "a\u200dsk-abcdefghijklmnop",
            "to\u200dken: abcdef123456",
            "a\u0301token: abcdef123456",
            "ａtoken: abcdef123456",
        ):
            with self.subTest(value=value):
                self.assertTrue(
                    xbot_reply_length.contains_secret_like(value)
                )
                self.assertEqual(
                    xbot_reply_length.validate_reply_signature(value), ""
                )

    def test_emoji_variation_selector_signatures_allowed(self):
        for signature in (
            "❤️ automated reply",
            "⚠️ important",
            "1️⃣ automated reply",
            "☺︎ automated reply",
        ):
            with self.subTest(signature=signature):
                self.assertEqual(
                    xbot_reply_length.validate_reply_signature(signature),
                    signature,
                )
        for signature in (
            "pass\ufe0fword automated reply",
            "variation\ufe0f text",
            "AI\ufe0f",
            "\ufe0f leading",
            "x\ufe0ey",
        ):
            with self.subTest(signature=signature):
                self.assertEqual(
                    xbot_reply_length.validate_reply_signature(signature), ""
                )

    def test_custom_profile_signature_reserves_prompt_and_hook_budget(self):
        signature = "🤖 custom profile reply"
        with tempfile.TemporaryDirectory() as profile, tempfile.TemporaryDirectory() as default:
            with open(os.path.join(profile, ".env"), "w", encoding="utf-8") as fh:
                fh.write(f"XBOT_REPLY_SIGNATURE={signature}\n")
            with patch.dict(os.environ, {"HERMES_HOME": default}, clear=False):
                os.environ.pop("XBOT_REPLY_SIGNATURE", None)
                budget = xbot_reply_length.reply_body_budget(
                    profile_home=profile
                )
                expected = (
                    280
                    - xbot_reply_length.weighted_length(signature)
                    - xbot_reply_length.weighted_length(" ")
                )
                self.assertEqual(budget, expected)
                rule = xbot_reply_length.reply_length_rule(
                    profile_home=profile
                )
                self.assertIn(
                    f"at most {expected} weighted characters", rule
                )
                result = xbot_reply_length.transform_llm_output(
                    "word " * 100, platform="x", profile_home=profile
                )
                self.assertIsNotNone(result)
                self.assertLessEqual(
                    xbot_reply_length.weighted_length(result), expected
                )
                self.assertLessEqual(
                    xbot_reply_length.weighted_length(result + " " + signature),
                    280,
                )

    def test_hook_reads_profile_dotenv_signature(self):
        signature = "🤖 automated reply"
        with tempfile.TemporaryDirectory() as td:
            with open(os.path.join(td, ".env"), "w", encoding="utf-8") as fh:
                fh.write(f"XBOT_REPLY_SIGNATURE={signature}\n")
            with patch.dict(os.environ, {"HERMES_HOME": td}, clear=False):
                os.environ.pop("XBOT_REPLY_SIGNATURE", None)
                self.assertEqual(
                    xbot_reply_length.reply_signature(), signature
                )
                result = xbot_reply_length.transform_llm_output(
                    "word " * 100, platform="x"
                )
                self.assertIsNotNone(result)
                self.assertLessEqual(
                    xbot_reply_length.weighted_length(
                        result + " " + signature
                    ),
                    280,
                )

    def test_prompt_rule_and_hook_reserve_signature_budget(self):
        signature = "🤖 automated reply"
        with patch.dict(
            os.environ, {"XBOT_REPLY_SIGNATURE": signature}, clear=False
        ):
            rule = xbot_reply_length.reply_length_rule()
            body_budget = (
                xbot_reply_length.MAX_LEN
                - xbot_reply_length.weighted_length(signature)
                - 1
            )
            self.assertIn("hard budget of exactly 280 characters total", rule)
            self.assertIn(
                f"at most {body_budget} weighted characters", rule
            )
            self.assertEqual(
                xbot_reply_length.reply_body_budget(), body_budget
            )
            result = xbot_reply_length.transform_llm_output(
                "word " * 100, platform="x"
            )
            self.assertIsNotNone(result)
            self.assertLessEqual(
                xbot_reply_length.weighted_length(result), body_budget
            )
            self.assertLessEqual(
                xbot_reply_length.weighted_length(result + " " + signature), 280
            )
            signed = result + " " + signature
            self.assertIsNone(
                xbot_reply_length.transform_llm_output(signed, platform="x")
            )
            already = "word " * 100 + " " + signature
            trimmed = xbot_reply_length.transform_llm_output(
                already, platform="x"
            )
            self.assertIsNotNone(trimmed)
            self.assertTrue(trimmed.endswith(" " + signature))
            self.assertLessEqual(
                xbot_reply_length.weighted_length(trimmed), 280
            )


class AbstainSentinelTest(unittest.TestCase):
    def test_exact_after_whitespace_only(self):
        self.assertTrue(xbot_reply_length.is_abstain("NO_REPLY"))
        self.assertTrue(xbot_reply_length.is_abstain("  NO_REPLY\n\t"))
        self.assertFalse(xbot_reply_length.is_abstain("no_reply"))
        self.assertFalse(xbot_reply_length.is_abstain("No_Reply"))
        self.assertFalse(xbot_reply_length.is_abstain("NO_REPLY please"))
        self.assertFalse(xbot_reply_length.is_abstain("prefix NO_REPLY"))
        self.assertFalse(xbot_reply_length.is_abstain("NO_REPLY!"))
        self.assertFalse(xbot_reply_length.is_abstain(""))
        self.assertFalse(xbot_reply_length.is_abstain(None))

    def test_invisible_mark_variants_normalize_to_sentinel(self):
        variants = (
            "NO_REPLY\u200b",
            "NO_REPLY\ufe0f",
            "NO\u200d_REPLY",
            "NO_REPLY\u034f",
            "\ufe0f NO_REPLY \u200b",
        )
        for value in variants:
            with self.subTest(value=repr(value)):
                self.assertTrue(xbot_reply_length.is_abstain(value))
                for signature in ("", "AI"):
                    signed = value if not signature else value + " " + signature
                    self.assertTrue(
                        xbot_reply_length.is_abstain_reply(signed, signature)
                    )
        for value in ("NO_REPLY extra", "NO_REPLYAI", "NO\u200bREPLY", "no_reply"):
            with self.subTest(value=repr(value)):
                self.assertFalse(xbot_reply_length.is_abstain(value))


if __name__ == "__main__":
    unittest.main()
