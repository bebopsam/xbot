"""Offline tests for reaction policy summary and xbot_doctor warnings."""
import calendar
import contextlib
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_reactions  # noqa: E402
import xbot_settings  # noqa: E402
import xbot_tools  # noqa: E402
import xbot_worker  # noqa: E402


def _env(td, **overrides):
    env = {
        "HERMES_HOME": td,
        "XBOT_STATE_DIR": os.path.join(td, "state"),
        "XBOT_TOKEN_FILE": os.path.join(td, "oauth2.json"),
        "XBOT_DRY_RUN": "1",
        "XBOT_LIKE_MODE": "off",
        "XBOT_ALLOW_LIKES": "0",
        "XBOT_LIKE_RUBRIC_PATH": "",
        "XBOT_LIKE_ALLOWED_AUTHORS": "alice,bob",
        "XBOT_LIKE_ALLOWED_TOPICS": "benchmark,release,*",
        "XBOT_LIKE_OPTOUT_AUTHORS": "",
        "XBOT_LIKE_OPTOUT_TWEET_IDS": "",
        "XBOT_LIKE_CONFIDENCE_THRESHOLD": "",
        "XBOT_LIKE_RISK_THRESHOLD": "",
        "XBOT_LIKE_MAX_PER_RUN": "1",
        "XBOT_LIKE_MAX_DAILY": "10",
        "XBOT_LIKE_MAX_PER_USER_DAY": "1",
        "XBOT_LIKE_COOLDOWN_SECONDS": "3600",
        "XBOT_LIKE_UNDO_WINDOW_SECONDS": "86400",
        "XBOT_LIKE_AUDIT_MAX": "1000",
        "XBOT_LIKE_ON_MENTION": "0",
    }
    env.update(overrides)
    return {key: value for key, value in env.items() if value is not None}


def _candidate(tweet_id="123", code="insight"):
    return {
        "tweet_id": str(tweet_id),
        "decision": "like",
        "confidence": 0.9,
        "reason_code": code,
        "reason": "solid",
    }


class PolicySummaryTestBase(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name

    def tearDown(self):
        self._td.cleanup()

    def write_dotenv(self, text):
        if text is not None:
            (Path(self.td) / ".env").write_text(text, encoding="utf-8")

    def summary(self, env, *, dry_run=None, now=None, settings=None, dotenv=None):
        self.write_dotenv(dotenv)
        with patch.dict(os.environ, env, clear=True):
            cfg = xbot_settings.PluginConfig(
                settings=settings, profile_home=self.td
            )
            return xbot_reactions.reaction_policy_summary(
                cfg, dry_run=dry_run, now=now
            )

    def doctor(self, env, *, settings=None, dotenv=None):
        self.write_dotenv(dotenv)
        with patch.dict(os.environ, env, clear=True):
            return xbot_tools._tool_doctor(
                _settings=settings, _profile_home=self.td
            )


class ReactionPolicySummaryTest(PolicySummaryTestBase):
    def test_armed_auto_with_dual_source_allow_and_dry_run_false(self):
        env = _env(
            self.td,
            XBOT_LIKE_MODE="auto",
            XBOT_ALLOW_LIKES="1",
            XBOT_DRY_RUN="0",
        )
        with patch.dict(os.environ, env, clear=True):
            dry_run = xbot_worker.load_config(profile_home=self.td)["dry_run"]
        summary = self.summary(
            env,
            dry_run=dry_run,
            dotenv="XBOT_ALLOW_LIKES=1\nXBOT_DRY_RUN=0\n",
        )
        self.assertEqual(summary["mode"], "auto")
        self.assertTrue(summary["allow_likes"])
        self.assertTrue(summary["allow_likes_configured"])
        self.assertIs(summary["allow_likes_dotenv"], True)
        self.assertIs(summary["dry_run"], False)
        self.assertTrue(summary["live_autonomous_likes_armed"])
        self.assertEqual(
            summary["warning"], xbot_reactions.LIVE_AUTONOMOUS_LIKES_WARNING
        )
        self.assertIn("ARMED", summary["warning"])
        self.assertIn("not policy-approved", summary["warning"])
        self.assertIn("restart", summary["warning"])
        self.assertEqual(
            summary["policy_review_warning"],
            xbot_reactions.LIKE_POLICY_REVIEW_WARNING,
        )
        self.assertIs(summary["counts"]["ledger_present"], False)
        self.assertIs(summary["counts"]["error"], None)
        # Passing an effective dry-run true suppresses the armed warning.
        dry_summary = self.summary(
            env, dry_run=True, dotenv="XBOT_ALLOW_LIKES=1\nXBOT_DRY_RUN=0\n"
        )
        self.assertFalse(dry_summary["live_autonomous_likes_armed"])
        self.assertIsNone(dry_summary["warning"])

    def test_unarmed_modes_off_propose_and_failed_arming_conditions(self):
        dotenv = "XBOT_ALLOW_LIKES=1\nXBOT_DRY_RUN=0\n"
        for mode in ("off", "propose"):
            with self.subTest(mode=mode):
                env = _env(
                    self.td,
                    XBOT_LIKE_MODE=mode,
                    XBOT_ALLOW_LIKES="1",
                    XBOT_DRY_RUN="0",
                )
                summary = self.summary(env, dry_run=False, dotenv=dotenv)
                self.assertEqual(summary["mode"], mode)
                self.assertFalse(summary["live_autonomous_likes_armed"])
                self.assertIsNone(summary["warning"])
                self.assertEqual(
                    summary["policy_review_warning"],
                    xbot_reactions.LIKE_POLICY_REVIEW_WARNING,
                )
        # auto but allow-likes or dry-run not effective remains unarmed.
        cases = [
            (
                _env(
                    self.td,
                    XBOT_LIKE_MODE="auto",
                    XBOT_ALLOW_LIKES="0",
                    XBOT_DRY_RUN="0",
                ),
                False,
                dotenv,
            ),
            (
                _env(
                    self.td,
                    XBOT_LIKE_MODE="auto",
                    XBOT_ALLOW_LIKES="1",
                    XBOT_DRY_RUN="0",
                ),
                False,
                "XBOT_ALLOW_LIKES=0\nXBOT_DRY_RUN=0\n",
            ),
            (
                _env(
                    self.td,
                    XBOT_LIKE_MODE="auto",
                    XBOT_ALLOW_LIKES="1",
                    XBOT_DRY_RUN="0",
                ),
                True,
                dotenv,
            ),
        ]
        for env, dry_run, dotenv_text in cases:
            with self.subTest(dry_run=dry_run, dotenv=dotenv_text):
                summary = self.summary(env, dry_run=dry_run, dotenv=dotenv_text)
                self.assertFalse(summary["live_autonomous_likes_armed"])
                self.assertIsNone(summary["warning"])

    def test_dual_source_disagreements_and_missing_dotenv(self):
        cases = [
            ("1", "XBOT_ALLOW_LIKES=0\n", True, False, False),
            ("0", "XBOT_ALLOW_LIKES=1\n", False, True, False),
            ("1", None, True, None, False),
            ("0", None, False, None, False),
            ("1", "XBOT_ALLOW_LIKES=1\n", True, True, True),
        ]
        for env_val, dotenv_text, configured, dotenv_exp, effective in cases:
            with self.subTest(env_val=env_val, dotenv=dotenv_text):
                env = _env(self.td, XBOT_ALLOW_LIKES=env_val)
                if dotenv_text is None and (Path(self.td) / ".env").exists():
                    (Path(self.td) / ".env").unlink()
                summary = self.summary(env, dry_run=True, dotenv=dotenv_text)
                self.assertIs(summary["allow_likes_configured"], configured)
                self.assertIs(summary["allow_likes_dotenv"], dotenv_exp)
                self.assertIs(summary["allow_likes"], effective)

    def test_hermes_setting_allow_with_dotenv_and_env_override(self):
        dotenv = "XBOT_ALLOW_LIKES=1\nXBOT_DRY_RUN=0\n"
        env = _env(self.td, XBOT_ALLOW_LIKES=None)
        summary = self.summary(
            env,
            dry_run=False,
            dotenv=dotenv,
            settings={"allow_likes": True},
        )
        self.assertTrue(summary["allow_likes_configured"])
        self.assertIs(summary["allow_likes_dotenv"], True)
        self.assertTrue(summary["allow_likes"])
        # Process env wins over the Hermes setting.
        summary_env_off = self.summary(
            _env(self.td, XBOT_ALLOW_LIKES="0"),
            dry_run=False,
            dotenv=dotenv,
            settings={"allow_likes": True},
        )
        self.assertFalse(summary_env_off["allow_likes_configured"])
        self.assertFalse(summary_env_off["allow_likes"])
        summary_env_on = self.summary(
            _env(self.td, XBOT_ALLOW_LIKES="1"),
            dry_run=False,
            dotenv=dotenv,
            settings={"allow_likes": False},
        )
        self.assertTrue(summary_env_on["allow_likes_configured"])
        self.assertTrue(summary_env_on["allow_likes"])

    def test_dry_run_dual_source_combinations(self):
        cases = [
            ("0", "XBOT_DRY_RUN=0\n", False),
            ("0", "XBOT_DRY_RUN=1\n", True),
            ("1", "XBOT_DRY_RUN=0\n", True),
            ("0", None, False),
            ("1", None, True),
            (None, "XBOT_DRY_RUN=0\n", True),
        ]
        for env_val, dotenv_text, expected in cases:
            with self.subTest(env_val=env_val, dotenv=dotenv_text):
                env = _env(self.td, XBOT_DRY_RUN=env_val)
                if dotenv_text is None and (Path(self.td) / ".env").exists():
                    (Path(self.td) / ".env").unlink()
                if dotenv_text is not None:
                    (Path(self.td) / ".env").write_text(
                        dotenv_text, encoding="utf-8"
                    )
                with patch.dict(os.environ, env, clear=True):
                    actual = xbot_worker.load_config(profile_home=self.td)[
                        "dry_run"
                    ]
                self.assertIs(actual, expected)

    def test_invalid_mode_normalizes_to_off_and_stays_unarmed(self):
        env = _env(
            self.td,
            XBOT_LIKE_MODE="bogus",
            XBOT_ALLOW_LIKES="1",
            XBOT_DRY_RUN="0",
        )
        summary = self.summary(
            env,
            dry_run=False,
            dotenv="XBOT_ALLOW_LIKES=1\nXBOT_DRY_RUN=0\n",
        )
        self.assertEqual(summary["mode"], "off")
        self.assertFalse(summary["live_autonomous_likes_armed"])
        self.assertIsNone(summary["warning"])

    def test_profile_dotenv_isolation(self):
        other = tempfile.TemporaryDirectory()
        self.addCleanup(other.cleanup)
        (Path(other.name) / ".env").write_text(
            "XBOT_ALLOW_LIKES=1\nXBOT_DRY_RUN=0\n", encoding="utf-8"
        )
        env = _env(
            self.td,
            HERMES_HOME=other.name,
            XBOT_ALLOW_LIKES="1",
            XBOT_DRY_RUN="0",
        )
        summary = self.summary(env, dry_run=None, dotenv=None)
        self.assertIsNone(summary["allow_likes_dotenv"])
        self.assertFalse(summary["allow_likes"])
        self.assertIs(summary["dry_run"], False)
        self.assertFalse(summary["live_autonomous_likes_armed"])
        # A profile-local .env with allow=0 also wins over the other profile.
        summary_local = self.summary(
            env, dry_run=None, dotenv="XBOT_ALLOW_LIKES=0\nXBOT_DRY_RUN=0\n"
        )
        self.assertIs(summary_local["allow_likes_dotenv"], False)
        self.assertFalse(summary_local["allow_likes"])

    def test_rubric_version_sha_and_threshold_overrides(self):
        env = _env(self.td)
        summary = self.summary(env, dry_run=True, dotenv=None)
        rubric = None
        with patch.dict(os.environ, env, clear=True):
            rubric = xbot_reactions.load_rubric(
                xbot_settings.PluginConfig(profile_home=self.td)
            )
        self.assertEqual(summary["rubric_path"], "bundled reaction_rubric.yaml")
        self.assertEqual(summary["rubric_version"], rubric.version)
        self.assertEqual(summary["rubric_sha256"], rubric.sha256)
        self.assertEqual(len(summary["rubric_sha256"]), 64)
        self.assertIsNone(summary["rubric_error"])
        self.assertEqual(
            summary["confidence_threshold"], rubric.confidence_threshold
        )
        self.assertEqual(summary["risk_threshold"], rubric.risk_threshold)
        self.assertIsNone(summary["confidence_threshold_override"])
        self.assertIsNone(summary["risk_threshold_override"])

        secret_dir = Path(self.td) / "SECRET_DIR_TOKEN"
        secret_dir.mkdir()
        custom = secret_dir / "rubric.yaml"
        custom.write_text(
            "\n".join(
                [
                    'version: "custom-2"',
                    "confidence_threshold: 0.6",
                    "risk_threshold: 0.4",
                    "allowed_reason_codes:",
                    "  - insight",
                    "dimensions:",
                    "  - name: taste",
                    "    description: nice",
                    "examples:",
                    "  - tweet: hello benchmark",
                    "    decision: like",
                    "    reason_code: insight",
                    "    reason: good",
                    "risk_rules:",
                    "  - category: politics",
                    "    terms: [election]",
                    "    score: 0.8",
                ]
            ),
            encoding="utf-8",
        )
        override_env = _env(
            self.td,
            XBOT_LIKE_RUBRIC_PATH=str(custom),
            XBOT_LIKE_CONFIDENCE_THRESHOLD="0.8",
            XBOT_LIKE_RISK_THRESHOLD="",
        )
        custom_summary = self.summary(override_env, dry_run=True, dotenv=None)
        self.assertEqual(custom_summary["rubric_path"], "rubric.yaml")
        self.assertEqual(custom_summary["rubric_version"], "custom-2")
        self.assertEqual(custom_summary["confidence_threshold"], 0.8)
        self.assertEqual(custom_summary["confidence_threshold_override"], 0.8)
        self.assertEqual(custom_summary["risk_threshold"], 0.4)
        self.assertIsNone(custom_summary["risk_threshold_override"])
        self.assertNotIn("SECRET_DIR_TOKEN", json.dumps(custom_summary))

    def test_malformed_rubric_returns_fixed_error_without_secret(self):
        secret_dir = Path(self.td) / "SECRET_PATH_TOKEN"
        secret_dir.mkdir()
        bad = secret_dir / "bad-rubric.yaml"
        bad.write_text(
            "SECRET_RUBRIC_CONTENT version: broken\n", encoding="utf-8"
        )
        env = _env(self.td, XBOT_LIKE_RUBRIC_PATH=str(bad))
        summary = self.summary(env, dry_run=True, dotenv=None)
        self.assertEqual(summary["rubric_error"], "rubric_invalid")
        self.assertIsNone(summary["rubric_version"])
        self.assertIsNone(summary["rubric_sha256"])
        self.assertIsNone(summary["confidence_threshold"])
        self.assertIsNone(summary["risk_threshold"])
        self.assertIsNone(summary["confidence_threshold_override"])
        self.assertIsNone(summary["risk_threshold_override"])
        rendered = json.dumps(summary)
        self.assertNotIn("SECRET_RUBRIC_CONTENT", rendered)
        self.assertNotIn("SECRET_PATH_TOKEN", rendered)
        # A configured numeric override remains effective even if the rubric fails.
        override_env = dict(
            env, XBOT_LIKE_CONFIDENCE_THRESHOLD="0.55"
        )
        override_summary = self.summary(
            override_env, dry_run=True, dotenv=None
        )
        self.assertEqual(override_summary["rubric_error"], "rubric_invalid")
        self.assertEqual(override_summary["confidence_threshold"], 0.55)
        self.assertIsNone(override_summary["risk_threshold"])

    def test_caps_lists_optouts_and_on_mention(self):
        env = _env(
            self.td,
            XBOT_LIKE_ALLOWED_AUTHORS="alice,bob",
            XBOT_LIKE_ALLOWED_TOPICS="benchmark,release,*",
            XBOT_LIKE_OPTOUT_AUTHORS="eve",
            XBOT_LIKE_OPTOUT_TWEET_IDS="111,222",
            XBOT_LIKE_MAX_PER_RUN="2",
            XBOT_LIKE_MAX_DAILY="7",
            XBOT_LIKE_MAX_PER_USER_DAY="3",
            XBOT_LIKE_COOLDOWN_SECONDS="120",
            XBOT_LIKE_UNDO_WINDOW_SECONDS="3600",
            XBOT_LIKE_AUDIT_MAX="77",
            XBOT_LIKE_ON_MENTION="1",
        )
        summary = self.summary(env, dry_run=True, dotenv=None)
        self.assertTrue(summary["allowed_authors_configured"])
        self.assertEqual(summary["allowed_authors_count"], 2)
        self.assertTrue(summary["allowed_topics_configured"])
        self.assertEqual(summary["allowed_topics_count"], 3)
        self.assertTrue(summary["allowed_topics_wildcard"])
        self.assertEqual(summary["optout_authors_count"], 1)
        self.assertEqual(summary["optout_tweet_ids_count"], 2)
        self.assertEqual(summary["max_per_run"], 2)
        self.assertEqual(summary["max_daily"], 7)
        self.assertEqual(summary["max_per_user_day"], 3)
        self.assertEqual(summary["cooldown_seconds"], 120)
        self.assertEqual(summary["undo_window_seconds"], 3600)
        self.assertEqual(summary["audit_max"], 77)
        self.assertTrue(summary["on_mention"])

    def test_fresh_profile_ledger_summary_creates_nothing(self):
        state_dir = os.path.join(self.td, "state")
        env = _env(self.td, XBOT_STATE_DIR=state_dir)
        summary = self.summary(env, dry_run=True, dotenv=None)
        counts = summary["counts"]
        self.assertIs(counts["ledger_present"], False)
        self.assertIsNone(counts["error"])
        for key in (
            "claims_total",
            "claims_today",
            "posted_total",
            "undone_total",
            "failed_total",
            "optout_tweets",
            "optout_authors",
            "audit_rows",
        ):
            self.assertEqual(counts[key], 0)
        self.assertFalse(os.path.exists(state_dir))
        self.assertFalse(os.path.exists(os.path.join(state_dir, "reactions.sqlite3")))

    def test_ledger_counts_read_only_populated(self):
        env = _env(
            self.td,
            XBOT_LIKE_MODE="auto",
            XBOT_ALLOW_LIKES="1",
            XBOT_DRY_RUN="0",
            XBOT_LIKE_MAX_PER_RUN="10",
            XBOT_LIKE_MAX_DAILY="10",
            XBOT_LIKE_MAX_PER_USER_DAY="10",
            XBOT_LIKE_COOLDOWN_SECONDS="0",
        )
        now = calendar.timegm((2026, 12, 15, 12, 0, 0))
        old = now - 86400
        with patch.dict(os.environ, env, clear=True):
            cfg = xbot_settings.PluginConfig(profile_home=self.td)
            rubric = xbot_reactions.load_rubric(cfg)
            ledger = xbot_reactions.ReactionLedger(
                profile_home=self.td, now=lambda: now
            )

            def claim(tweet_id, author, ts):
                ledger.claim_like(
                    _candidate(tweet_id),
                    tweet_id,
                    "42",
                    author,
                    tweet_text="benchmark release",
                    config=cfg,
                    rubric=rubric,
                    now=ts,
                )

            claim("t-old", "alice", old)
            claim("t1", "alice", now)
            claim("t2", "bob", now + 1)
            ledger.mark_posted("t2", now + 1, 86400)
            claim("t3", "bob", now + 2)
            ledger.mark_failed("t3", "boom", now + 2)
            claim("t4", "carol", now + 3)
            ledger.mark_posted("t4", now + 3, 86400)
            ledger.mark_undone("t4", now=now + 4)
            ledger.add_optout("author", "dave", now=now + 5)
            ledger.add_optout("tweet", "t9", now=now + 6)
            summary = xbot_reactions.reaction_policy_summary(
                cfg, dry_run=False, now=now
            )
        counts = summary["counts"]
        self.assertIs(counts["ledger_present"], True)
        self.assertIsNone(counts["error"])
        self.assertEqual(counts["claims_total"], 5)
        self.assertEqual(counts["claims_today"], 4)
        self.assertEqual(counts["posted_total"], 1)
        self.assertEqual(counts["undone_total"], 1)
        self.assertEqual(counts["failed_total"], 1)
        self.assertEqual(counts["optout_tweets"], 2)
        self.assertEqual(counts["optout_authors"], 1)
        self.assertEqual(counts["audit_rows"], 11)

    def test_clean_ledger_doctor_creates_no_sidecars(self):
        state_dir = Path(self.td) / "state dir"
        env = _env(self.td, XBOT_STATE_DIR=str(state_dir))
        with patch.dict(os.environ, env, clear=True):
            ledger = xbot_reactions.ReactionLedger(profile_home=self.td)
            ledger.audit("seed", tweet_id="1", status="x", now=123)
        self.assertEqual(
            sorted(os.listdir(state_dir)), [".xbot_store.open.lock", "xbot.sqlite3"]
        )
        before = sorted(os.listdir(state_dir))
        info = json.loads(self.doctor(env, dotenv=None))
        self.assertEqual(info["reactions"]["counts"]["audit_rows"], 1)
        self.assertIsNone(info["reactions"]["counts"]["error"])
        self.assertEqual(sorted(os.listdir(state_dir)), before)
        self.assertFalse((state_dir / "xbot.sqlite3-wal").exists())
        self.assertFalse((state_dir / "xbot.sqlite3-shm").exists())

    def test_readonly_state_dir_clean_ledger_still_reports_counts(self):
        state_dir = Path(self.td) / "state"
        env = _env(self.td, XBOT_STATE_DIR=str(state_dir))
        with patch.dict(os.environ, env, clear=True):
            ledger = xbot_reactions.ReactionLedger(profile_home=self.td)
            ledger.audit("seed", tweet_id="1", status="x", now=123)
        db_path = state_dir / "xbot.sqlite3"
        self.assertEqual(
            sorted(os.listdir(state_dir)), [".xbot_store.open.lock", "xbot.sqlite3"]
        )
        os.chmod(db_path, 0o444)
        os.chmod(state_dir, 0o555)
        try:
            summary = self.summary(env, dry_run=True, dotenv=None)
            after = sorted(os.listdir(state_dir))
        finally:
            os.chmod(state_dir, 0o700)
            os.chmod(db_path, 0o600)
        counts = summary["counts"]
        self.assertIs(counts["ledger_present"], True)
        self.assertIsNone(counts["error"])
        self.assertEqual(counts["audit_rows"], 1)
        self.assertEqual(after, [".xbot_store.open.lock", "xbot.sqlite3"])

    def test_live_wal_sidecars_are_read_without_modification(self):
        state_dir = Path(self.td) / "state"
        env = _env(self.td, XBOT_STATE_DIR=str(state_dir))
        with patch.dict(os.environ, env, clear=True):
            ledger = xbot_reactions.ReactionLedger(profile_home=self.td)
            ledger.audit("seed", tweet_id="1", status="x", now=123)
        profile_id = ledger.store.profile_id
        db_path = state_dir / "xbot.sqlite3"
        wal_path = state_dir / "xbot.sqlite3-wal"
        shm_path = state_dir / "xbot.sqlite3-shm"
        writer = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
        try:
            writer.execute("PRAGMA journal_mode=WAL")
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute("BEGIN")
            writer.execute(
                "INSERT INTO reaction_audit(profile_id, id, ts, tweet_id, action,"
                " status, actor, detail) VALUES(?,?,?,?,?,?,?,?)",
                (profile_id, 1000001, 124, "2", "live", "x", "", ""),
            )
            writer.execute("COMMIT")
            self.assertTrue(wal_path.exists())
            self.assertTrue(shm_path.exists())
            before_listing = sorted(os.listdir(state_dir))
            before = {
                path: (path.read_bytes(), path.stat().st_mtime_ns)
                for path in (db_path, wal_path, shm_path)
            }
            summary = self.summary(env, dry_run=True, dotenv=None)
            after_listing = sorted(os.listdir(state_dir))
            after = {
                path: (path.read_bytes(), path.stat().st_mtime_ns)
                for path in (db_path, wal_path, shm_path)
            }
        finally:
            writer.close()
        counts = summary["counts"]
        self.assertIs(counts["ledger_present"], True)
        self.assertIsNone(counts["error"])
        self.assertEqual(counts["audit_rows"], 2)
        self.assertEqual(after_listing, before_listing)
        self.assertEqual(after, before)

    def test_checkpoint_between_snapshot_copies_preserves_committed_rows(self):
        state_dir = Path(self.td) / "state"
        env = _env(self.td, XBOT_STATE_DIR=str(state_dir))
        with patch.dict(os.environ, env, clear=True):
            ledger = xbot_reactions.ReactionLedger(profile_home=self.td)
            ledger.audit("seed", tweet_id="1", status="x", now=123)
        profile_id = ledger.store.profile_id
        db_path = state_dir / "xbot.sqlite3"
        wal_path = state_dir / "xbot.sqlite3-wal"
        writer = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
        try:
            writer.execute("PRAGMA journal_mode=WAL")
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute("BEGIN")
            writer.execute(
                "INSERT INTO reaction_audit(profile_id, id, ts, tweet_id, action,"
                " status, actor, detail) VALUES(?,?,?,?,?,?,?,?)",
                (profile_id, 1000001, 124, "2", "live", "x", "", ""),
            )
            writer.execute("COMMIT")
            self.assertTrue(wal_path.exists())
            real_copyfile = shutil.copyfile
            copied = []

            def copy_and_checkpoint(src, dst):
                real_copyfile(src, dst)
                copied.append(os.fspath(src))
                if len(copied) == 1:
                    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")

            with patch.object(
                xbot_reactions.shutil,
                "copyfile",
                side_effect=copy_and_checkpoint,
            ):
                summary = self.summary(env, dry_run=True, dotenv=None)
        finally:
            writer.close()
        counts = summary["counts"]
        self.assertGreaterEqual(len(copied), 2)
        self.assertEqual(copied[:2], [str(wal_path), str(db_path)])
        self.assertIs(counts["ledger_present"], True)
        self.assertIsNone(counts["error"])
        self.assertEqual(counts["audit_rows"], 2)

    def test_rollback_journal_uncommitted_pages_are_rolled_back_in_snapshot(self):
        state_dir = Path(self.td) / "state"
        env = _env(self.td, XBOT_STATE_DIR=str(state_dir))
        with patch.dict(os.environ, env, clear=True):
            ledger = xbot_reactions.ReactionLedger(profile_home=self.td)
            ledger.audit("seed", tweet_id="1", status="x", now=123)
        profile_id = ledger.store.profile_id
        db_path = state_dir / "xbot.sqlite3"
        journal_path = state_dir / "xbot.sqlite3-journal"
        writer = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
        try:
            writer.execute("PRAGMA journal_mode=DELETE")
            writer.execute("PRAGMA cache_size=1")
            writer.execute("PRAGMA cache_spill=ON")
            writer.execute("BEGIN IMMEDIATE")
            for index in range(10):
                writer.execute(
                    "INSERT INTO reaction_audit(profile_id, id, ts, tweet_id, action,"
                    " status, actor, detail) VALUES(?,?,?,?,?,?,?,?)",
                    (profile_id, 1000001 + index, 125 + index, str(2 + index), "live", "x", "", "x" * 2000),
                )
            self.assertTrue(journal_path.exists())
            summary = self.summary(env, dry_run=True, dotenv=None)
        finally:
            with contextlib.suppress(Exception):
                writer.execute("ROLLBACK")
            writer.close()
        counts = summary["counts"]
        self.assertIs(counts["ledger_present"], True)
        self.assertIsNone(counts["error"])
        self.assertEqual(counts["audit_rows"], 1)

    def test_snapshot_retry_exhaustion_reports_ledger_unreadable(self):
        state_dir = Path(self.td) / "state"
        env = _env(self.td, XBOT_STATE_DIR=str(state_dir))
        with patch.dict(os.environ, env, clear=True):
            ledger = xbot_reactions.ReactionLedger(profile_home=self.td)
            ledger.audit("seed", tweet_id="1", status="x", now=123)
        calls = []

        def unstable_signature(path):
            calls.append(path)
            return {"": (len(calls),), "-wal": None, "-journal": None}

        with patch.object(
            xbot_reactions,
            "_reaction_ledger_snapshot_signature",
            unstable_signature,
        ):
            summary = self.summary(env, dry_run=True, dotenv=None)
        counts = summary["counts"]
        self.assertIs(counts["ledger_present"], True)
        self.assertEqual(counts["error"], "ledger_unreadable")
        self.assertEqual(len(calls), 10)

    def test_commit_and_checkpoint_during_snapshot_is_retried_consistently(self):
        state_dir = Path(self.td) / "state"
        env = _env(self.td, XBOT_STATE_DIR=str(state_dir))
        with patch.dict(os.environ, env, clear=True):
            ledger = xbot_reactions.ReactionLedger(profile_home=self.td)
            ledger.audit("seed", tweet_id="1", status="x", now=123)
        profile_id = ledger.store.profile_id
        db_path = state_dir / "xbot.sqlite3"
        wal_path = state_dir / "xbot.sqlite3-wal"
        writer = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
        try:
            writer.execute("PRAGMA journal_mode=WAL")
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute("BEGIN")
            writer.execute(
                "INSERT INTO reaction_audit(profile_id, id, ts, tweet_id, action,"
                " status, actor, detail) VALUES(?,?,?,?,?,?,?,?)",
                (profile_id, 1000001, 124, "2", "live", "x", "", ""),
            )
            writer.execute("COMMIT")
            self.assertTrue(wal_path.exists())
            real_copyfile = shutil.copyfile
            copied = []
            injected = {"done": False}

            def copy_and_commit(src, dst):
                real_copyfile(src, dst)
                copied.append(os.fspath(src))
                if not injected["done"] and os.fspath(src) == str(wal_path):
                    injected["done"] = True
                    writer.execute("BEGIN")
                    writer.execute(
                        "INSERT INTO reaction_optouts(profile_id, kind, value,"
                        " created_at, seq) VALUES(?,?,?,?,?)",
                        (profile_id, "author", "opted", 125, 1000001),
                    )
                    writer.execute(
                        "INSERT INTO reaction_audit(profile_id, id, ts, tweet_id,"
                        " action, status, actor, detail) VALUES(?,?,?,?,?,?,?,?)",
                        (profile_id, 1000002, 125, "3", "optout", "x", "", ""),
                    )
                    writer.execute("COMMIT")
                    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")

            with patch.object(
                xbot_reactions.shutil,
                "copyfile",
                side_effect=copy_and_commit,
            ):
                summary = self.summary(env, dry_run=True, dotenv=None)
        finally:
            writer.close()
        counts = summary["counts"]
        self.assertTrue(injected["done"])
        self.assertGreaterEqual(copied.count(str(wal_path)), 2)
        self.assertIs(counts["ledger_present"], True)
        self.assertIsNone(counts["error"])
        self.assertEqual(counts["audit_rows"], 3)
        self.assertEqual(counts["optout_authors"], 1)

    def test_lone_wal_without_database_reports_absent_ledger(self):
        state_dir = Path(self.td) / "state"
        env = _env(self.td, XBOT_STATE_DIR=str(state_dir))
        with patch.dict(os.environ, env, clear=True):
            ledger = xbot_reactions.ReactionLedger(profile_home=self.td)
            ledger.audit("seed", tweet_id="1", status="x", now=123)
        profile_id = ledger.store.profile_id
        db_path = state_dir / "xbot.sqlite3"
        wal_path = state_dir / "xbot.sqlite3-wal"
        shm_path = state_dir / "xbot.sqlite3-shm"
        writer = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
        try:
            writer.execute("PRAGMA journal_mode=WAL")
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute("BEGIN")
            writer.execute(
                "INSERT INTO reaction_audit(profile_id, id, ts, tweet_id, action,"
                " status, actor, detail) VALUES(?,?,?,?,?,?,?,?)",
                (profile_id, 1000001, 125, "3", "live", "x", "", ""),
            )
            writer.execute("COMMIT")
            wal_bytes = wal_path.read_bytes()
        finally:
            writer.close()
        with contextlib.suppress(FileNotFoundError):
            shm_path.unlink()
        db_path.unlink()
        wal_path.write_bytes(wal_bytes)
        before = (wal_path.read_bytes(), wal_path.stat().st_mtime_ns)
        os.chmod(wal_path, 0o444)
        os.chmod(state_dir, 0o555)
        try:
            summary = self.summary(env, dry_run=True, dotenv=None)
            after = (wal_path.read_bytes(), wal_path.stat().st_mtime_ns)
            after_listing = sorted(os.listdir(state_dir))
        finally:
            os.chmod(state_dir, 0o700)
            os.chmod(wal_path, 0o600)
        counts = summary["counts"]
        self.assertIs(counts["ledger_present"], False)
        self.assertIsNone(counts["error"])
        self.assertEqual(counts["claims_total"], 0)
        self.assertEqual(counts["audit_rows"], 0)
        self.assertEqual(after_listing, [".xbot_store.open.lock", "xbot.sqlite3-wal"])
        self.assertEqual(after, before)

    def test_lone_wal_sidecar_reads_live_counts_without_creating_shm(self):
        state_dir = Path(self.td) / "state"
        env = _env(self.td, XBOT_STATE_DIR=str(state_dir))
        with patch.dict(os.environ, env, clear=True):
            ledger = xbot_reactions.ReactionLedger(profile_home=self.td)
            ledger.audit("seed", tweet_id="1", status="x", now=123)
        profile_id = ledger.store.profile_id
        db_path = state_dir / "xbot.sqlite3"
        wal_path = state_dir / "xbot.sqlite3-wal"
        shm_path = state_dir / "xbot.sqlite3-shm"
        writer = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
        try:
            writer.execute("PRAGMA journal_mode=WAL")
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute("BEGIN")
            writer.execute(
                "INSERT INTO reaction_audit(profile_id, id, ts, tweet_id, action,"
                " status, actor, detail) VALUES(?,?,?,?,?,?,?,?)",
                (profile_id, 1000001, 125, "3", "live", "x", "", ""),
            )
            writer.execute("COMMIT")
            db_bytes = db_path.read_bytes()
            wal_bytes = wal_path.read_bytes()
        finally:
            writer.close()
        with contextlib.suppress(FileNotFoundError):
            shm_path.unlink()
        with contextlib.suppress(FileNotFoundError):
            wal_path.unlink()
        db_path.write_bytes(db_bytes)
        wal_path.write_bytes(wal_bytes)
        self.assertEqual(
            sorted(os.listdir(state_dir)),
            [".xbot_store.open.lock", "xbot.sqlite3", "xbot.sqlite3-wal"],
        )
        before = {
            path: (path.read_bytes(), path.stat().st_mtime_ns)
            for path in (db_path, wal_path)
        }
        os.chmod(db_path, 0o444)
        os.chmod(wal_path, 0o444)
        os.chmod(state_dir, 0o555)
        try:
            summary = self.summary(env, dry_run=True, dotenv=None)
            after = {
                path: (path.read_bytes(), path.stat().st_mtime_ns)
                for path in (db_path, wal_path)
            }
            after_listing = sorted(os.listdir(state_dir))
        finally:
            os.chmod(state_dir, 0o700)
            os.chmod(db_path, 0o600)
            os.chmod(wal_path, 0o600)
        counts = summary["counts"]
        self.assertIs(counts["ledger_present"], True)
        self.assertIsNone(counts["error"])
        self.assertEqual(counts["audit_rows"], 2)
        self.assertFalse(shm_path.exists())
        self.assertEqual(
            after_listing,
            [".xbot_store.open.lock", "xbot.sqlite3", "xbot.sqlite3-wal"],
        )
        self.assertEqual(after, before)

    def test_lone_shm_sidecar_is_ignored_without_touching_state(self):
        state_dir = Path(self.td) / "state"
        env = _env(self.td, XBOT_STATE_DIR=str(state_dir))
        with patch.dict(os.environ, env, clear=True):
            ledger = xbot_reactions.ReactionLedger(profile_home=self.td)
            ledger.audit("seed", tweet_id="1", status="x", now=123)
        db_path = state_dir / "xbot.sqlite3"
        shm_path = state_dir / "xbot.sqlite3-shm"
        wal_path = state_dir / "xbot.sqlite3-wal"
        shm_path.write_bytes(b"\0" * 32768)
        before = {
            path: (path.read_bytes(), path.stat().st_mtime_ns)
            for path in (db_path, shm_path)
        }
        summary = self.summary(env, dry_run=True, dotenv=None)
        after = {
            path: (path.read_bytes(), path.stat().st_mtime_ns)
            for path in (db_path, shm_path)
        }
        counts = summary["counts"]
        self.assertIs(counts["ledger_present"], True)
        self.assertIsNone(counts["error"])
        self.assertEqual(counts["audit_rows"], 1)
        self.assertFalse(wal_path.exists())
        self.assertEqual(after, before)
        self.assertEqual(
            sorted(os.listdir(state_dir)),
            [".xbot_store.open.lock", "xbot.sqlite3", "xbot.sqlite3-shm"],
        )

    def test_permission_denied_ledger_stat_reports_unreadable(self):
        state_dir = Path(self.td) / "state"
        state_dir.mkdir()
        db_path = state_dir / "reactions.sqlite3"
        db_path.write_bytes(b"opaque")
        env = _env(self.td, XBOT_STATE_DIR=str(state_dir))
        real_stat = os.stat

        def deny_db_stat(path, *args, **kwargs):
            try:
                target = os.fspath(path)
            except TypeError:
                return real_stat(path, *args, **kwargs)
            if target == str(db_path):
                raise PermissionError(13, "Permission denied", path)
            return real_stat(path, *args, **kwargs)

        with patch.object(
            xbot_reactions.os, "stat", side_effect=deny_db_stat
        ):
            summary = self.summary(env, dry_run=True, dotenv=None)
        counts = summary["counts"]
        self.assertIs(counts["ledger_present"], True)
        self.assertEqual(counts["error"], "ledger_unreadable")
        for key in (
            "claims_total",
            "claims_today",
            "posted_total",
            "undone_total",
            "failed_total",
            "optout_tweets",
            "optout_authors",
            "audit_rows",
        ):
            self.assertIsNone(counts[key])
        self.assertEqual(sorted(os.listdir(state_dir)), ["reactions.sqlite3"])

    def test_healthy_empty_initialized_ledger_reports_zeros(self):
        state_dir = Path(self.td) / "state"
        env = _env(self.td, XBOT_STATE_DIR=str(state_dir))
        with patch.dict(os.environ, env, clear=True):
            ledger = xbot_reactions.ReactionLedger(profile_home=self.td)
            ledger._ensure_schema()
        summary = self.summary(env, dry_run=True, dotenv=None)
        counts = summary["counts"]
        self.assertIs(counts["ledger_present"], True)
        self.assertIsNone(counts["error"])
        for key in (
            "claims_total",
            "claims_today",
            "posted_total",
            "undone_total",
            "failed_total",
            "optout_tweets",
            "optout_authors",
            "audit_rows",
        ):
            self.assertEqual(counts[key], 0)

    def test_zero_byte_ledger_is_unreadable(self):
        state_dir = Path(self.td) / "state"
        state_dir.mkdir()
        (state_dir / "reactions.sqlite3").write_bytes(b"")
        env = _env(self.td, XBOT_STATE_DIR=str(state_dir))
        summary = self.summary(env, dry_run=True, dotenv=None)
        counts = summary["counts"]
        self.assertIs(counts["ledger_present"], True)
        self.assertEqual(counts["error"], "ledger_unreadable")
        for key in (
            "claims_total",
            "claims_today",
            "posted_total",
            "undone_total",
            "failed_total",
            "optout_tweets",
            "optout_authors",
            "audit_rows",
        ):
            self.assertIsNone(counts[key])

    def test_foreign_or_incomplete_schema_is_unreadable(self):
        cases = {
            "empty_sqlite": [],
            "unrelated_table": ["CREATE TABLE other (x TEXT)"],
            "partial_tables": [
                "CREATE TABLE like_claims (tweet_id TEXT PRIMARY KEY)"
            ],
            "expected_tables_missing_columns": [
                "CREATE TABLE like_claims (tweet_id TEXT PRIMARY KEY, status TEXT, day TEXT)",
                "CREATE TABLE like_optout (kind TEXT, value TEXT)",
                "CREATE TABLE like_audit (id INTEGER PRIMARY KEY, ts INTEGER, action TEXT)",
            ],
        }
        for name, statements in cases.items():
            with self.subTest(name=name):
                state_dir = Path(self.td) / name
                state_dir.mkdir()
                db_path = state_dir / "reactions.sqlite3"
                conn = sqlite3.connect(str(db_path))
                try:
                    for statement in statements:
                        conn.execute(statement)
                    conn.commit()
                finally:
                    conn.close()
                env = _env(self.td, XBOT_STATE_DIR=str(state_dir))
                summary = self.summary(env, dry_run=True, dotenv=None)
                counts = summary["counts"]
                self.assertIs(counts["ledger_present"], True)
                self.assertEqual(counts["error"], "ledger_unreadable")
                for key in (
                    "claims_total",
                    "claims_today",
                    "posted_total",
                    "undone_total",
                    "failed_total",
                    "optout_tweets",
                    "optout_authors",
                    "audit_rows",
                ):
                    self.assertIsNone(counts[key])

    def test_corrupt_ledger_reports_fixed_unreadable_error(self):
        state_dir = Path(self.td) / "state"
        state_dir.mkdir()
        (state_dir / "reactions.sqlite3").write_bytes(b"not a sqlite database")
        env = _env(self.td, XBOT_STATE_DIR=str(state_dir))
        summary = self.summary(env, dry_run=True, dotenv=None)
        counts = summary["counts"]
        self.assertIs(counts["ledger_present"], True)
        self.assertEqual(counts["error"], "ledger_unreadable")
        for key in (
            "claims_total",
            "claims_today",
            "posted_total",
            "undone_total",
            "failed_total",
            "optout_tweets",
            "optout_authors",
            "audit_rows",
        ):
            self.assertIsNone(counts[key])
        rendered = json.dumps(summary)
        self.assertNotIn("not a sqlite database", rendered)
        self.assertNotIn("file is not a database", rendered)
        self.assertNotIn(str(state_dir), rendered)


class DoctorReactionsTest(PolicySummaryTestBase):
    def test_doctor_armed_auto_exposes_summary_and_top_level_warning(self):
        env = _env(
            self.td,
            XBOT_LIKE_MODE="auto",
            XBOT_ALLOW_LIKES="1",
            XBOT_DRY_RUN="0",
        )
        raw = self.doctor(
            env, dotenv="XBOT_ALLOW_LIKES=1\nXBOT_DRY_RUN=0\n"
        )
        info = json.loads(raw)
        reactions = info["reactions"]
        self.assertEqual(reactions["mode"], "auto")
        self.assertTrue(reactions["allow_likes"])
        self.assertIs(reactions["dry_run"], False)
        self.assertTrue(reactions["live_autonomous_likes_armed"])
        self.assertEqual(
            reactions["warning"], xbot_reactions.LIVE_AUTONOMOUS_LIKES_WARNING
        )
        self.assertEqual(
            reactions["policy_review_warning"],
            xbot_reactions.LIKE_POLICY_REVIEW_WARNING,
        )
        self.assertEqual(
            info["warnings"], [xbot_reactions.LIVE_AUTONOMOUS_LIKES_WARNING]
        )
        for key in ("credentials_present", "dry_run", "allowlist", "note", "state_dir"):
            self.assertIn(key, info)

    def test_doctor_unarmed_off_and_propose_have_no_warning(self):
        dotenv = "XBOT_ALLOW_LIKES=1\nXBOT_DRY_RUN=0\n"
        for mode in ("off", "propose"):
            with self.subTest(mode=mode):
                env = _env(
                    self.td,
                    XBOT_LIKE_MODE=mode,
                    XBOT_ALLOW_LIKES="1",
                    XBOT_DRY_RUN="0",
                )
                info = json.loads(self.doctor(env, dotenv=dotenv))
                self.assertFalse(
                    info["reactions"]["live_autonomous_likes_armed"]
                )
                self.assertIsNone(info["reactions"]["warning"])
                self.assertEqual(
                    info["reactions"]["policy_review_warning"],
                    xbot_reactions.LIKE_POLICY_REVIEW_WARNING,
                )
                self.assertEqual(info["warnings"], [])

    def test_doctor_offline_no_write_and_no_secret_leakage(self):
        state_dir = os.path.join(self.td, "fresh-state")
        env = _env(
            self.td,
            XBOT_STATE_DIR=state_dir,
            XBOT_CLIENT_SECRET="SUPERSECRET_CLIENT",
            XBOT_LLM_API_KEY="SUPERSECRET_LLM",
            XBOT_APP_BEARER_TOKEN="SUPERSECRET_BEARER",
            XBOT_WEBHOOK_SECRET="SUPERSECRET_WEBHOOK",
        )
        with patch("socket.create_connection", side_effect=AssertionError("network")), patch.object(
            xbot_worker, "urlopen", side_effect=AssertionError("network")
        ), patch.object(
            xbot_reactions, "urlopen", side_effect=AssertionError("network")
        ):
            raw = self.doctor(env, dotenv=None)
        info = json.loads(raw)
        self.assertEqual(info["warnings"], [])
        self.assertFalse(os.path.exists(state_dir))
        self.assertFalse(
            os.path.exists(os.path.join(state_dir, "reactions.sqlite3"))
        )
        for secret in (
            "SUPERSECRET_CLIENT",
            "SUPERSECRET_LLM",
            "SUPERSECRET_BEARER",
            "SUPERSECRET_WEBHOOK",
        ):
            self.assertNotIn(secret, raw)

    def test_doctor_is_exception_safe(self):
        env = _env(self.td)
        with patch.object(
            xbot_reactions,
            "reaction_policy_summary",
            side_effect=RuntimeError("SUPERSECRET_BOOM"),
        ):
            raw = self.doctor(env, dotenv=None)
        info = json.loads(raw)
        reactions = info["reactions"]
        self.assertEqual(reactions["mode"], "off")
        self.assertFalse(reactions["live_autonomous_likes_armed"])
        self.assertIsNone(reactions["warning"])
        self.assertEqual(
            reactions["policy_review_warning"],
            xbot_reactions.LIKE_POLICY_REVIEW_WARNING,
        )
        self.assertEqual(reactions["error"], "summary_unavailable")
        self.assertIsNone(reactions["counts"]["ledger_present"])
        for key in (
            "claims_total",
            "claims_today",
            "posted_total",
            "undone_total",
            "failed_total",
            "optout_tweets",
            "optout_authors",
            "audit_rows",
        ):
            self.assertIsNone(reactions["counts"][key])
        self.assertEqual(reactions["counts"]["error"], "summary_unavailable")
        self.assertEqual(info["warnings"], [])
        self.assertNotIn("SUPERSECRET_BOOM", raw)

    def test_doctor_armed_auto_exception_fallback_surfaces_error_and_armed(self):
        env = _env(
            self.td,
            XBOT_LIKE_MODE="auto",
            XBOT_ALLOW_LIKES="1",
            XBOT_DRY_RUN="0",
        )
        with patch.object(
            xbot_reactions,
            "reaction_policy_summary",
            side_effect=RuntimeError("SUPERSECRET_BOOM"),
        ):
            raw = self.doctor(
                env, dotenv="XBOT_ALLOW_LIKES=1\nXBOT_DRY_RUN=0\n"
            )
        info = json.loads(raw)
        reactions = info["reactions"]
        self.assertEqual(reactions["mode"], "auto")
        self.assertTrue(reactions["allow_likes"])
        self.assertTrue(reactions["live_autonomous_likes_armed"])
        self.assertEqual(
            reactions["warning"], xbot_reactions.LIVE_AUTONOMOUS_LIKES_WARNING
        )
        self.assertEqual(
            info["warnings"], [xbot_reactions.LIVE_AUTONOMOUS_LIKES_WARNING]
        )
        self.assertEqual(reactions["error"], "summary_unavailable")
        self.assertIsNone(reactions["counts"]["ledger_present"])
        for key in (
            "claims_total",
            "claims_today",
            "posted_total",
            "undone_total",
            "failed_total",
            "optout_tweets",
            "optout_authors",
            "audit_rows",
        ):
            self.assertIsNone(reactions["counts"][key])
        self.assertEqual(reactions["counts"]["error"], "summary_unavailable")
        self.assertNotIn("SUPERSECRET_BOOM", raw)

    def test_doctor_auto_requires_env_and_dotenv_allow_disagreement_unarmed(self):
        dotenv = "XBOT_ALLOW_LIKES=1\nXBOT_DRY_RUN=0\n"
        env = _env(
            self.td,
            XBOT_LIKE_MODE="auto",
            XBOT_ALLOW_LIKES="1",
            XBOT_DRY_RUN="0",
        )
        info = json.loads(
            self.doctor(env, dotenv="XBOT_ALLOW_LIKES=0\nXBOT_DRY_RUN=0\n")
        )
        self.assertFalse(info["reactions"]["allow_likes"])
        self.assertFalse(info["reactions"]["live_autonomous_likes_armed"])
        self.assertIsNone(info["reactions"]["warning"])
        self.assertEqual(info["warnings"], [])
        env_file = Path(self.td) / ".env"
        with contextlib.suppress(FileNotFoundError):
            env_file.unlink()
        info_missing = json.loads(self.doctor(env, dotenv=None))
        self.assertIsNone(info_missing["reactions"]["allow_likes_dotenv"])
        self.assertFalse(info_missing["reactions"]["allow_likes"])
        self.assertFalse(
            info_missing["reactions"]["live_autonomous_likes_armed"]
        )
        self.assertIsNone(info_missing["reactions"]["warning"])
        self.assertEqual(info_missing["warnings"], [])
        info_armed = json.loads(self.doctor(env, dotenv=dotenv))
        self.assertTrue(info_armed["reactions"]["allow_likes"])
        self.assertTrue(info_armed["reactions"]["live_autonomous_likes_armed"])
