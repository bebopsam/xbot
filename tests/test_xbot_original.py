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
import xbot_store  # noqa: E402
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
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self._env = patch.dict(
            os.environ,
            {"HERMES_HOME": self.td, "XBOT_STATE_DIR": ""},
            clear=False,
        )
        self._env.start()

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def _store(self):
        return xbot_store.open_store(profile_home=self.td, now=lambda: NOW)

    def _seed_originals(self, *, last_post_at=0, day=TODAY, day_count=0, recent=()):
        store = self._store()
        with store.transaction() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO original_state(profile_id, last_post_at,"
                " day, day_count, updated_at) VALUES(?,?,?,?,?)",
                (store.profile_id, float(last_post_at), day, int(day_count), int(NOW)),
            )
            for entry in recent:
                seq = store._next_seq(conn, "original_recent")
                conn.execute(
                    "INSERT INTO original_recent(profile_id, seq, tweet_id, text, at)"
                    " VALUES(?,?,?,?,?)",
                    (
                        store.profile_id,
                        seq,
                        str(entry.get("id") or ""),
                        str(entry.get("text") or ""),
                        int(entry.get("at") or 0),
                    ),
                )

    def _rows(self, table):
        store = self._store()
        with store.read() as conn:
            return [
                dict(row)
                for row in conn.execute(
                    f"SELECT * FROM {table} WHERE profile_id=?",
                    (store.profile_id,),
                ).fetchall()
            ]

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
        with patch.object(xbot_original.xbot_xapi, "post_tweet") as post:
            out = xbot_original.post_original(
                "A quiet morning in the garden.",
                cfg=self._cfg(),
                profile_home=self.td,
                now=NOW,
            )
        self.assertTrue(out["dry_run"])
        self.assertFalse(out["posted"])
        self.assertEqual(out["would_post"], "A quiet morning in the garden.")
        post.assert_not_called()
        self.assertEqual(self._rows("original_state"), [])
        self.assertEqual(self._rows("original_recent"), [])
        self.assertEqual(self._rows("usage_counters"), [])

    def test_dry_run_still_rejects_invalid_text(self):
        out = xbot_original.post_original(
            "see https://example.com",
            cfg=self._cfg(),
            profile_home=self.td,
            now=NOW,
        )
        self.assertFalse(out["posted"])
        self.assertIn("URL", out["error"])
        self.assertNotIn("dry_run", out)

    def test_allow_originals_false_blocks_live(self):
        with patch.object(xbot_original.xbot_xapi, "post_tweet") as post:
            out = xbot_original.post_original(
                "A quiet morning in the garden.",
                cfg=self._cfg(dry_run=False),
                profile_home=self.td,
                now=NOW,
            )
        self.assertFalse(out["posted"])
        self.assertIn("disabled", out["error"])
        post.assert_not_called()

    def test_interval_gate_blocks(self):
        self._seed_originals(last_post_at=NOW - 100, day=TODAY, day_count=1)
        cfg = self._cfg(dry_run=False, allow_originals=True)
        with patch.object(xbot_original.xbot_xapi, "get_user_tweets") as recent:
            out = xbot_original.post_original(
                "A quiet morning in the garden.",
                cfg=cfg,
                profile_home=self.td,
                now=NOW,
            )
        self.assertFalse(out["posted"])
        self.assertIn("interval", out["error"])
        recent.assert_not_called()

    def test_daily_cap_blocks(self):
        self._seed_originals(last_post_at=0, day=TODAY, day_count=20)
        cfg = self._cfg(dry_run=False, allow_originals=True)
        with patch.object(xbot_original.xbot_xapi, "get_user_tweets") as recent:
            out = xbot_original.post_original(
                "A quiet morning in the garden.",
                cfg=cfg,
                profile_home=self.td,
                now=NOW,
            )
        self.assertFalse(out["posted"])
        self.assertIn("cap", out["error"])
        recent.assert_not_called()

    def test_live_post_records_state_and_has_no_reply(self):
        self._seed_originals(last_post_at=0, day="2026-12-14", day_count=5)
        cfg = self._cfg(dry_run=False, allow_originals=True)
        with patch.dict(
            os.environ,
            {"XBOT_USER_ID": "42", "XBOT_STATE_DIR": ""},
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
                "A quiet morning in the garden.",
                cfg=cfg,
                profile_home=self.td,
                now=NOW,
            )
        self.assertTrue(out["posted"])
        self.assertEqual(out["tweet_id"], "99")
        post.assert_called_once_with("A quiet morning in the garden.")
        recent.assert_called_once_with("42", max_results=20)
        orig = self._rows("original_state")[0]
        self.assertEqual(float(orig["last_post_at"]), NOW)
        self.assertEqual(orig["day"], TODAY)
        self.assertEqual(orig["day_count"], 1)
        recent_rows = self._rows("original_recent")
        self.assertEqual(recent_rows[-1]["tweet_id"], "99")
        self.assertTrue(Path(self.td, "xbot", "xbot.sqlite3").exists())
        self.assertFalse(Path(self.td, "xbot", "state.json").exists())

    def test_lookup_failure_fails_closed(self):
        cfg = self._cfg(dry_run=False, allow_originals=True)
        with patch.dict(
            os.environ, {"XBOT_USER_ID": "42", "XBOT_STATE_DIR": ""}, clear=False
        ), patch.object(
            xbot_original.xbot_xapi,
            "get_user_tweets",
            side_effect=xbot_original.xbot_xapi.XApiError("boom"),
        ), patch.object(xbot_original.xbot_xapi, "post_tweet") as post:
            out = xbot_original.post_original(
                "A quiet morning in the garden.",
                cfg=cfg,
                profile_home=self.td,
                now=NOW,
            )
        self.assertFalse(out["posted"])
        self.assertIn("recent post lookup failed", out["error"])
        post.assert_not_called()

    def test_duplicate_in_recent_blocks(self):
        cfg = self._cfg(dry_run=False, allow_originals=True)
        with patch.dict(
            os.environ, {"XBOT_USER_ID": "42", "XBOT_STATE_DIR": ""}, clear=False
        ), patch.object(
            xbot_original.xbot_xapi,
            "get_user_tweets",
            return_value={"data": [{"text": "A quiet morning in the garden."}]},
        ), patch.object(xbot_original.xbot_xapi, "post_tweet") as post:
            out = xbot_original.post_original(
                "A quiet morning in the garden.",
                cfg=cfg,
                profile_home=self.td,
                now=NOW,
            )
        self.assertFalse(out["posted"])
        self.assertIn("similar", out["error"])
        post.assert_not_called()

    def test_post_failure_stays_fail_closed(self):
        cfg = self._cfg(dry_run=False, allow_originals=True)
        with patch.dict(
            os.environ, {"XBOT_USER_ID": "42", "XBOT_STATE_DIR": ""}, clear=False
        ), patch.object(
            xbot_original.xbot_xapi,
            "get_user_tweets",
            return_value={"data": []},
        ), patch.object(
            xbot_original.xbot_xapi,
            "post_tweet",
            side_effect=xbot_original.xbot_xapi.XApiError("HTTP 403"),
        ):
            out = xbot_original.post_original(
                "A quiet morning in the garden.",
                cfg=cfg,
                profile_home=self.td,
                now=NOW,
            )
        self.assertFalse(out["posted"])
        self.assertIn("post failed", out["error"])
        self.assertTrue(self._rows("original_state"))
        with patch.dict(
            os.environ, {"XBOT_USER_ID": "42", "XBOT_STATE_DIR": ""}, clear=False
        ), patch.object(
            xbot_original.xbot_xapi,
            "get_user_tweets",
            return_value={"data": []},
        ), patch.object(xbot_original.xbot_xapi, "post_tweet") as post:
            retry = xbot_original.post_original(
                "A quiet morning in the garden.",
                cfg=cfg,
                profile_home=self.td,
                now=NOW + 1,
            )
        self.assertFalse(retry["posted"])
        self.assertIn("interval", retry["error"])
        post.assert_not_called()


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


if __name__ == "__main__":
    unittest.main()
