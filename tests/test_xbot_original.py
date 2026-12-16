"""Tests for gated original-post publishing (no network)."""
import calendar
import os
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_original  # noqa: E402
import xbot_worker  # noqa: E402

NOW = float(calendar.timegm((2026, 12, 15, 12, 0, 0)))
TODAY = "2026-12-15"


class ValidateTest(unittest.TestCase):
    def test_valid_post_passes(self):
        clean, err = xbot_original.validate("  The bot watches the rain.  ")
        self.assertIsNone(err)
        self.assertEqual(clean, "The bot watches the rain.")

    def test_rejects_url(self):
        _, err = xbot_original.validate("read https://example.com now")
        self.assertIsNotNone(err)
        self.assertIn("URL", err)

    def test_rejects_bare_domains(self):
        for text in (
            "visit example.com today",
            "check bit.ly/abc",
            "see t.co/xyz",
        ):
            with self.subTest(text=text):
                _, err = xbot_original.validate(text)
                self.assertIsNotNone(err)
                self.assertIn("URL", err)

    def test_allows_dotted_identifiers_and_abbreviations(self):
        for text in (
            "Node.js and README.md are useful file.txt tools",
            "e.g. a quiet morning in the garden",
        ):
            with self.subTest(text=text):
                _, err = xbot_original.validate(text)
                self.assertIsNone(err)

    def test_rejects_mention(self):
        _, err = xbot_original.validate("hello @alice")
        self.assertIsNotNone(err)
        self.assertIn("@mention", err)

    def test_rejects_too_long(self):
        _, err = xbot_original.validate("x" * 281)
        self.assertIsNotNone(err)
        self.assertIn("281", err)

    def test_rejects_empty(self):
        _, err = xbot_original.validate("   ")
        self.assertIsNotNone(err)
        self.assertIn("empty", err)

    def test_rejects_duplicate(self):
        recent = ["The bot is watching the rain fall tonight."]
        _, err = xbot_original.validate(
            "The bot is watching the rain fall tonight!", recent
        )
        self.assertIsNotNone(err)
        self.assertIn("similar", err)

    def test_accepts_distinct_text(self):
        recent = ["The bot is watching the rain fall tonight."]
        clean, err = xbot_original.validate(
            "A quiet morning in the garden with tea.", recent
        )
        self.assertIsNone(err)
        self.assertTrue(clean)


class PostOriginalTest(unittest.TestCase):
    def _cfg(self, **kw):
        cfg = {
            "dry_run": True,
            "allow_originals": False,
            "originals_daily": 20,
            "original_min_interval": 3600,
        }
        cfg.update(kw)
        return cfg

    def test_dry_run_returns_preview_without_posting(self):
        state = {}
        with patch.object(xbot_original.xbot_xapi, "post_tweet") as post:
            out = xbot_original.post_original(
                "A quiet morning in the garden.", cfg=self._cfg(), state=state
            )
        self.assertTrue(out["dry_run"])
        self.assertFalse(out["posted"])
        self.assertEqual(out["would_post"], "A quiet morning in the garden.")
        post.assert_not_called()
        self.assertNotIn("originals", state)

    def test_dry_run_still_rejects_invalid_text(self):
        out = xbot_original.post_original(
            "see https://example.com", cfg=self._cfg(), state={}
        )
        self.assertFalse(out["posted"])
        self.assertIn("URL", out["error"])
        self.assertNotIn("dry_run", out)

    def test_allow_originals_false_blocks_live(self):
        state = {}
        with patch.object(xbot_original.xbot_xapi, "post_tweet") as post:
            out = xbot_original.post_original(
                "A quiet morning in the garden.",
                cfg=self._cfg(dry_run=False),
                state=state,
            )
        self.assertFalse(out["posted"])
        self.assertIn("disabled", out["error"])
        post.assert_not_called()

    def test_interval_gate_blocks(self):
        state = {
            "originals": {
                "last_post_at": NOW - 100,
                "day": TODAY,
                "day_count": 1,
                "recent": [],
            }
        }
        cfg = self._cfg(dry_run=False, allow_originals=True)
        with patch.object(xbot_original.xbot_xapi, "get_user_tweets") as recent:
            out = xbot_original.post_original(
                "A quiet morning in the garden.", cfg=cfg, state=state, now=NOW
            )
        self.assertFalse(out["posted"])
        self.assertIn("interval", out["error"])
        recent.assert_not_called()

    def test_daily_cap_blocks(self):
        state = {
            "originals": {
                "last_post_at": 0,
                "day": TODAY,
                "day_count": 20,
                "recent": [],
            }
        }
        cfg = self._cfg(dry_run=False, allow_originals=True)
        with patch.object(xbot_original.xbot_xapi, "get_user_tweets") as recent:
            out = xbot_original.post_original(
                "A quiet morning in the garden.", cfg=cfg, state=state, now=NOW
            )
        self.assertFalse(out["posted"])
        self.assertIn("cap", out["error"])
        recent.assert_not_called()

    def test_live_post_records_state_and_has_no_reply(self):
        with tempfile.TemporaryDirectory() as td:
            state = {
                "originals": {
                    "last_post_at": 0,
                    "day": "2026-12-14",
                    "day_count": 5,
                    "recent": [],
                }
            }
            cfg = self._cfg(dry_run=False, allow_originals=True)
            with patch.dict(
                os.environ,
                {"XBOT_USER_ID": "42", "XBOT_STATE_DIR": td},
                clear=False,
            ), patch.object(
                xbot_original.xbot_xapi,
                "get_user_tweets",
                return_value={"data": [{"id": "1", "text": "old post"}]},
            ) as recent, patch.object(
                xbot_original.xbot_xapi,
                "post_tweet",
                return_value={"data": {"id": "99"}},
            ) as post:
                out = xbot_original.post_original(
                    "A quiet morning in the garden.", cfg=cfg, state=state, now=NOW
                )
            self.assertTrue(out["posted"])
            self.assertEqual(out["tweet_id"], "99")
            post.assert_called_once_with("A quiet morning in the garden.")
            recent.assert_called_once_with("42", max_results=20)
            orig = state["originals"]
            self.assertEqual(float(orig["last_post_at"]), NOW)
            self.assertEqual(orig["day"], TODAY)
            self.assertEqual(orig["day_count"], 1)
            self.assertEqual(orig["recent"][-1]["id"], "99")
            self.assertTrue(Path(td, "state.json").exists())

    def test_lookup_failure_fails_closed(self):
        state = {}
        cfg = self._cfg(dry_run=False, allow_originals=True)
        with patch.dict(os.environ, {"XBOT_USER_ID": "42"}, clear=False), patch.object(
            xbot_original.xbot_xapi,
            "get_user_tweets",
            side_effect=xbot_original.xbot_xapi.XApiError("boom"),
        ), patch.object(xbot_original.xbot_xapi, "post_tweet") as post:
            out = xbot_original.post_original(
                "A quiet morning in the garden.", cfg=cfg, state=state, now=NOW
            )
        self.assertFalse(out["posted"])
        self.assertIn("recent post lookup failed", out["error"])
        post.assert_not_called()

    def test_duplicate_in_recent_blocks(self):
        state = {}
        cfg = self._cfg(dry_run=False, allow_originals=True)
        with patch.dict(os.environ, {"XBOT_USER_ID": "42"}, clear=False), patch.object(
            xbot_original.xbot_xapi,
            "get_user_tweets",
            return_value={"data": [{"text": "A quiet morning in the garden."}]},
        ), patch.object(xbot_original.xbot_xapi, "post_tweet") as post:
            out = xbot_original.post_original(
                "A quiet morning in the garden.", cfg=cfg, state=state, now=NOW
            )
        self.assertFalse(out["posted"])
        self.assertIn("similar", out["error"])
        post.assert_not_called()

    def test_post_failure_does_not_record_state(self):
        state = {}
        cfg = self._cfg(dry_run=False, allow_originals=True)
        with patch.dict(os.environ, {"XBOT_USER_ID": "42"}, clear=False), patch.object(
            xbot_original.xbot_xapi,
            "get_user_tweets",
            return_value={"data": []},
        ), patch.object(
            xbot_original.xbot_xapi,
            "post_tweet",
            side_effect=xbot_original.xbot_xapi.XApiError("HTTP 403"),
        ):
            out = xbot_original.post_original(
                "A quiet morning in the garden.", cfg=cfg, state=state, now=NOW
            )
        self.assertFalse(out["posted"])
        self.assertIn("post failed", out["error"])
        self.assertNotIn("originals", state)


class ConfigTest(unittest.TestCase):
    def test_allow_originals_requires_both_sources(self):
        with tempfile.TemporaryDirectory() as td:
            Path(td, ".env").write_text(
                "XBOT_ALLOW_ORIGINALS=0\nXBOT_DRY_RUN=1\n", encoding="utf-8"
            )
            with patch.dict(
                os.environ,
                {"HERMES_HOME": td, "XBOT_ALLOW_ORIGINALS": "1"},
                clear=False,
            ):
                self.assertFalse(xbot_worker.load_config()["allow_originals"])
            Path(td, ".env").write_text(
                "XBOT_ALLOW_ORIGINALS=1\nXBOT_DRY_RUN=1\n", encoding="utf-8"
            )
            with patch.dict(
                os.environ,
                {"HERMES_HOME": td, "XBOT_ALLOW_ORIGINALS": "1"},
                clear=False,
            ):
                cfg = xbot_worker.load_config()
                self.assertTrue(cfg["allow_originals"])
                self.assertEqual(cfg["originals_daily"], 20)
                self.assertEqual(cfg["original_min_interval"], 3600)

    def test_dotenv_orig_on_but_process_missing_is_false(self):
        with tempfile.TemporaryDirectory() as td:
            Path(td, ".env").write_text(
                "XBOT_ALLOW_ORIGINALS=1\nXBOT_DRY_RUN=1\n", encoding="utf-8"
            )
            env = {"HERMES_HOME": td}
            with patch.dict(os.environ, env, clear=False):
                os.environ.pop("XBOT_ALLOW_ORIGINALS", None)
                self.assertFalse(xbot_worker.load_config()["allow_originals"])

    def test_missing_dotenv_allow_originals_fails_closed(self):
        with tempfile.TemporaryDirectory() as td:
            Path(td, ".env").write_text("XBOT_DRY_RUN=0\n", encoding="utf-8")
            with patch.dict(
                os.environ,
                {"HERMES_HOME": td, "XBOT_ALLOW_ORIGINALS": "1"},
                clear=False,
            ):
                self.assertFalse(
                    xbot_worker.load_config(profile_home=td)["allow_originals"]
                )

    def test_concurrent_original_posts_respect_interval(self):
        with tempfile.TemporaryDirectory() as td:
            cfg = {
                "dry_run": False,
                "allow_originals": True,
                "originals_daily": 20,
                "original_min_interval": 3600,
            }
            results = []
            with patch.dict(
                os.environ,
                {
                    "XBOT_STATE_DIR": td,
                    "XBOT_USER_ID": "42",
                },
                clear=False,
            ), patch.object(
                xbot_original.xbot_xapi,
                "get_user_tweets",
                return_value={"data": []},
            ), patch.object(
                xbot_original.xbot_xapi,
                "post_tweet",
                return_value={"data": {"id": "99"}},
            ) as post:
                def worker():
                    results.append(
                        xbot_original.post_original(
                            "A quiet morning in the garden.",
                            cfg=cfg,
                            now=NOW,
                            profile_home=td,
                        )
                    )

                threads = [threading.Thread(target=worker) for _ in range(2)]
                for thread in threads:
                    thread.start()
                for thread in threads:
                    thread.join()
            self.assertEqual(post.call_count, 1)
            self.assertEqual(sum(1 for item in results if item.get("posted")), 1)
            self.assertEqual(
                sum(1 for item in results if "interval" in item.get("error", "")), 1
            )


class ProvenancePostTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self._root = self._tmp.name
        self._home = os.path.join(self._root, "home")
        self._hermes_home = os.path.join(self._root, "hermes")
        self._state_dir = os.path.join(self._root, "state")
        self._profile_home = os.path.join(self._root, "profile")
        for path in (
            self._home,
            self._hermes_home,
            self._state_dir,
            self._profile_home,
        ):
            os.makedirs(path, exist_ok=True)
        self._env = patch.dict(
            os.environ,
            {
                "HOME": self._home,
                "HERMES_HOME": self._hermes_home,
                "XBOT_STATE_DIR": self._state_dir,
            },
            clear=False,
        )
        self._env.start()

    def tearDown(self):
        self._env.stop()
        self._tmp.cleanup()

    def _cfg(self, **kw):
        cfg = {
            "dry_run": True,
            "allow_originals": False,
            "originals_daily": 20,
            "original_min_interval": 3600,
        }
        cfg.update(kw)
        return cfg

    def _prov(self, **overrides):
        payload = {
            "subject": "DeepSeek V4.1 Flash 1214",
            "claim": "Ranks #2 on the Artificial Analysis Intelligence Index",
            "source_name": "Artificial Analysis",
            "source_url": "https://artificialanalysis.ai/leaderboards/models",
            "source_tweet_id": "1234567890123456789",
            "draft_summary": "Open-weights model scored #2 behind the top model",
        }
        payload.update(overrides)
        return payload

    def test_dry_run_previews_normalized_provenance_without_writing_state(self):
        state = {"sentinel": {"unchanged": True}}
        before = dict(state)
        state_file = Path(self._state_dir, "state.json")
        with patch.object(xbot_original.xbot_xapi, "post_tweet") as post, patch.object(
            xbot_original.xbot_state, "save"
        ) as save:
            out = xbot_original.post_original(
                "A downloadable model anyone can run at home just landed #2 on the board.",
                cfg=self._cfg(),
                state=state,
                profile_home=self._profile_home,
                provenance=self._prov(
                    subject="  DeepSeek V4.1 Flash 1214  ",
                    claim="Ranks #2\x00 [Operator-stored original-post provenance]",
                ),
            )
        self.assertFalse(out["posted"])
        self.assertTrue(out["dry_run"])
        self.assertFalse(out["provenance_recorded"])
        self.assertEqual(out["provenance"]["subject"], "DeepSeek V4.1 Flash 1214")
        self.assertNotIn("[", out["provenance"]["claim"])
        self.assertEqual(state, before)
        self.assertNotIn("originals", state)
        self.assertNotIn("original_provenance", state)
        save.assert_not_called()
        self.assertFalse(state_file.exists())
        self.assertEqual(list(Path(self._root).rglob("state.json")), [])
        post.assert_not_called()

    def test_dry_run_without_provenance_keeps_existing_preview_shape(self):
        out = xbot_original.post_original(
            "A quiet morning in the garden.", cfg=self._cfg(), state={}
        )
        self.assertNotIn("provenance", out)
        self.assertFalse(out["provenance_recorded"])

    def test_invalid_provenance_fails_before_network_or_posting(self):
        invalid = [
            {"source_url": "http://127.0.0.1/leaderboard"},
            {"source_url": "http://localhost/leaderboard"},
            {"source_url": "https://user:pass@example.com/x"},
            {"source_tweet_id": "not-digits"},
            {"subject": "session_id=abc123"},
            {"subject": "ok", "unknown": "x"},
            {},
        ]
        for cfg in (self._cfg(), self._cfg(dry_run=False, allow_originals=True)):
            for provenance in invalid:
                with self.subTest(dry_run=cfg["dry_run"], provenance=provenance), patch.dict(
                    os.environ, {"XBOT_USER_ID": "42"}, clear=False
                ), patch.object(
                    xbot_original.xbot_xapi, "get_user_tweets"
                ) as recent, patch.object(
                    xbot_original.xbot_xapi, "post_tweet"
                ) as post:
                    state = {}
                    out = xbot_original.post_original(
                        "A quiet morning in the garden.",
                        cfg=cfg,
                        state=state,
                        provenance=provenance,
                    )
                self.assertFalse(out["posted"])
                self.assertIn("invalid provenance", out["error"])
                self.assertNotIn("dry_run", out)
                self.assertEqual(state, {})
                recent.assert_not_called()
                post.assert_not_called()

    def test_live_post_stores_provenance_keyed_by_posted_tweet_id(self):
        with tempfile.TemporaryDirectory() as td:
            state = {
                "originals": {
                    "last_post_at": 0,
                    "day": "2026-12-14",
                    "day_count": 0,
                    "recent": [],
                }
            }
            cfg = self._cfg(dry_run=False, allow_originals=True)
            with patch.dict(
                os.environ,
                {"XBOT_USER_ID": "42", "XBOT_STATE_DIR": td},
                clear=False,
            ), patch.object(
                xbot_original.xbot_xapi,
                "get_user_tweets",
                return_value={"data": []},
            ), patch.object(
                xbot_original.xbot_xapi,
                "post_tweet",
                return_value={"data": {"id": "777"}},
            ) as post:
                out = xbot_original.post_original(
                    "A downloadable model anyone can run at home just landed #2 on the board.",
                    cfg=cfg,
                    state=state,
                    now=NOW,
                    provenance=self._prov(),
                )
            self.assertTrue(out["posted"])
            self.assertEqual(out["tweet_id"], "777")
            self.assertTrue(out["provenance_recorded"])
            self.assertEqual(out["provenance"]["tweet_id"], "777")
            self.assertEqual(out["provenance"]["subject"], "DeepSeek V4.1 Flash 1214")
            stored = state["original_provenance"]["777"]
            self.assertEqual(stored["claim"], self._prov()["claim"])
            self.assertEqual(stored["source_url"], self._prov()["source_url"])
            self.assertEqual(stored["source_tweet_id"], "1234567890123456789")
            self.assertEqual(float(stored["saved_at"]), NOW)
            post.assert_called_once()
            saved = Path(td, "state.json").read_text(encoding="utf-8")
            self.assertIn('"original_provenance"', saved)
            self.assertIn('"777"', saved)

    def test_captured_profile_state_wins_over_ambient_state(self):
        cfg = self._cfg(dry_run=False, allow_originals=True)
        ambient_subject = "Ambient wrong model"
        with patch.dict(
            os.environ,
            {
                "XBOT_USER_ID": "42",
                "XBOT_STATE_DIR": "",
                "HOME": self._home,
                "HERMES_HOME": self._hermes_home,
            },
            clear=False,
        ):
            xbot_original.xbot_state.save(
                {
                    "original_provenance": {
                        "778": {
                            "tweet_id": "778",
                            "subject": ambient_subject,
                            "saved_at": 1,
                        }
                    }
                },
                profile_home=self._hermes_home,
            )
            ambient_path = Path(self._hermes_home, "xbot", "state.json")
            ambient_before = ambient_path.read_bytes()
            with patch.object(
                xbot_original.xbot_xapi,
                "get_user_tweets",
                return_value={"data": []},
            ), patch.object(
                xbot_original.xbot_xapi,
                "post_tweet",
                return_value={"data": {"id": "778"}},
            ):
                out = xbot_original.post_original(
                    "A quiet morning in the garden.",
                    cfg=cfg,
                    state=None,
                    now=NOW,
                    profile_home=self._profile_home,
                    provenance=self._prov(subject="DeepSeek V4.1 Flash 1214"),
                )
            self.assertTrue(out["provenance_recorded"])
            profile_path = Path(self._profile_home, "xbot", "state.json")
            self.assertTrue(profile_path.exists())
            profile_state = xbot_original.xbot_state.load(
                profile_home=self._profile_home
            )
            self.assertEqual(
                profile_state["original_provenance"]["778"]["subject"],
                "DeepSeek V4.1 Flash 1214",
            )
            self.assertEqual(ambient_path.read_bytes(), ambient_before)
            ambient_state = xbot_original.xbot_state.load(
                profile_home=self._hermes_home
            )
            self.assertEqual(
                ambient_state["original_provenance"]["778"]["subject"],
                ambient_subject,
            )
            self.assertFalse(Path(self._home, ".hermes", "xbot", "state.json").exists())
            self.assertFalse(Path(self._state_dir, "state.json").exists())

    def test_live_post_without_provenance_is_backward_compatible(self):
        state = {}
        cfg = self._cfg(dry_run=False, allow_originals=True)
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ, {"XBOT_USER_ID": "42"}, clear=False
        ), patch.object(
            xbot_original.xbot_xapi,
            "get_user_tweets",
            return_value={"data": []},
        ), patch.object(
            xbot_original.xbot_xapi,
            "post_tweet",
            return_value={"data": {"id": "778"}},
        ):
            out = xbot_original.post_original(
                "A quiet morning in the garden.",
                cfg=cfg,
                state=state,
                now=NOW,
                profile_home=td,
            )
        self.assertTrue(out["posted"])
        self.assertFalse(out["provenance_recorded"])
        self.assertNotIn("provenance", out)
        self.assertNotIn("original_provenance", state)

    def test_live_post_prunes_provenance_window(self):
        state = {
            "original_provenance": {
                str(index): {
                    "tweet_id": str(index),
                    "subject": f"old {index}",
                    "saved_at": float(index),
                }
                for index in range(1, 201)
            }
        }
        cfg = self._cfg(dry_run=False, allow_originals=True)
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            {"XBOT_USER_ID": "42", "XBOT_STATE_DIR": td},
            clear=False,
        ), patch.object(
            xbot_original.xbot_xapi,
            "get_user_tweets",
            return_value={"data": []},
        ), patch.object(
            xbot_original.xbot_xapi,
            "post_tweet",
            return_value={"data": {"id": "900"}},
        ):
            out = xbot_original.post_original(
                "A quiet morning in the garden.",
                cfg=cfg,
                state=state,
                now=NOW,
                provenance=self._prov(),
            )
        self.assertTrue(out["provenance_recorded"])
        self.assertEqual(len(state["original_provenance"]), 200)
        self.assertNotIn("1", state["original_provenance"])
        self.assertIn("2", state["original_provenance"])
        self.assertIn("900", state["original_provenance"])

    def test_missing_posted_tweet_id_records_no_provenance(self):
        state = {}
        cfg = self._cfg(dry_run=False, allow_originals=True)
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            {"XBOT_USER_ID": "42", "XBOT_STATE_DIR": td},
            clear=False,
        ), patch.object(
            xbot_original.xbot_xapi,
            "get_user_tweets",
            return_value={"data": []},
        ), patch.object(
            xbot_original.xbot_xapi,
            "post_tweet",
            return_value={"data": {}},
        ):
            out = xbot_original.post_original(
                "A quiet morning in the garden.",
                cfg=cfg,
                state=state,
                now=NOW,
                provenance=self._prov(),
            )
        self.assertTrue(out["posted"])
        self.assertFalse(out["provenance_recorded"])
        self.assertNotIn("provenance", out)
        self.assertIn("provenance_error", out)
        self.assertNotIn("original_provenance", state)

if __name__ == "__main__":
    unittest.main()
