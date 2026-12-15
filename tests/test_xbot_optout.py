"""Deterministic offline tests for opt-out keywords, ledger, and gates."""
import contextlib
import io
import json
import os
import sqlite3
import stat
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_approval  # noqa: E402
import xbot_events  # noqa: E402
import xbot_operator_reply  # noqa: E402
import xbot_optout  # noqa: E402
import xbot_settings  # noqa: E402
import xbot_state  # noqa: E402
import xbot_tools  # noqa: E402
import xbot_worker  # noqa: E402


class OptOutBase(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self._env = patch.dict(os.environ, {}, clear=False)
        self._env.start()
        os.environ.pop("XBOT_OPTOUT_KEYWORDS", None)
        os.environ.pop("XBOT_STATE_DIR", None)
        os.environ["HERMES_HOME"] = self.td

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def ledger(self, **kwargs):
        return xbot_optout.OptOutLedger(profile_home=self.td, **kwargs)

    def db_path(self):
        return os.path.join(self.td, "xbot", "optout.sqlite3")


class OptOutConfigTest(OptOutBase):
    def test_reads_process_env_only_not_dotenv_or_settings(self):
        Path(self.td, ".env").write_text(
            "XBOT_OPTOUT_KEYWORDS=stop\n", encoding="utf-8"
        )
        settings = {"optout_keywords": "stop", "stop_keywords": "stop"}
        parsed = xbot_optout.parse_keywords({})
        self.assertFalse(parsed["enabled"])
        self.assertEqual(parsed["phrases"], [])
        result = xbot_optout.evaluate_suppression(
            text="please stop",
            author_username="alice",
            author_id="1",
            tweet_id="10",
            conversation_id="10",
            profile_home=self.td,
            environ={},
        )
        self.assertFalse(result["blocked"])
        self.assertFalse(os.path.exists(self.db_path()))
        # Settings/config object is not consulted either.
        config = xbot_settings.PluginConfig(settings=settings, profile_home=self.td)
        self.assertTrue(config.state_dir.endswith("xbot"))
        self.assertNotIn("optout_keywords", xbot_settings.CONFIG_KEYS)
        self.assertNotIn("stop_keywords", xbot_settings.CONFIG_KEYS)

    def test_disabled_values_do_not_create_ledger(self):
        for raw in (None, "", "   ", ",,", " , ,, ", "\t\n"):
            with self.subTest(raw=raw):
                environ = {} if raw is None else {"XBOT_OPTOUT_KEYWORDS": raw}
                result = xbot_optout.evaluate_suppression(
                    text="stop",
                    author_username="alice",
                    author_id="1",
                    tweet_id="10",
                    conversation_id="10",
                    profile_home=self.td,
                    environ=environ,
                )
                self.assertFalse(result["blocked"])
                self.assertEqual(result["code"], "")
                self.assertFalse(os.path.exists(self.db_path()))

    def test_parsing_trim_dedupe_multiword_hashtag_normalization(self):
        parsed = xbot_optout.parse_keywords(
            {"XBOT_OPTOUT_KEYWORDS": " Stop , #STOP ,  Do  Not   Reply ,,"}
        )
        self.assertEqual(parsed["error"], "")
        self.assertEqual(parsed["phrases"], ["stop", "do not reply"])
        for text in (
            "STOP!",
            "please stop.",
            "#stop",
            "@bot stop",
            "do\u00a0not\u00a0reply",
            "please do not reply now",
            "ＳＴＯＰ",
        ):
            with self.subTest(text=text):
                ledger = xbot_optout.OptOutLedger(
                    state_dir=os.path.join(self.td, f"case-{abs(hash(text))}")
                )
                result = xbot_optout.evaluate_suppression(
                    text=text,
                    author_username="alice",
                    author_id="1",
                    tweet_id="10",
                    conversation_id="10",
                    ledger=ledger,
                    environ={"XBOT_OPTOUT_KEYWORDS": "stop, do not reply"},
                )
                self.assertTrue(result["blocked"], text)
                self.assertEqual(result["code"], "keyword")

    def test_boundaries_reject_word_substrings(self):
        for text in ("unstoppable", "stops", "stop_now", "xstop", "stopbot"):
            with self.subTest(text=text):
                ledger = xbot_optout.OptOutLedger(
                    state_dir=os.path.join(self.td, f"neg-{text}")
                )
                result = xbot_optout.evaluate_suppression(
                    text=text,
                    author_username="alice",
                    author_id="1",
                    tweet_id="10",
                    conversation_id="10",
                    ledger=ledger,
                    environ={"XBOT_OPTOUT_KEYWORDS": "stop"},
                )
                self.assertFalse(result["blocked"], text)

    def test_regex_metacharacters_are_literal(self):
        phrase = "c++ [ok] (x)"
        ledger = xbot_optout.OptOutLedger(state_dir=os.path.join(self.td, "re"))
        match = xbot_optout.evaluate_suppression(
            text=f"please {phrase} now",
            author_username="alice",
            author_id="1",
            tweet_id="10",
            conversation_id="10",
            ledger=ledger,
            environ={"XBOT_OPTOUT_KEYWORDS": phrase},
        )
        self.assertTrue(match["blocked"])
        self.assertEqual(match["code"], "keyword")
        ledger2 = xbot_optout.OptOutLedger(state_dir=os.path.join(self.td, "re2"))
        nomatch = xbot_optout.evaluate_suppression(
            text="cxx ok x",
            author_username="alice",
            author_id="1",
            tweet_id="10",
            conversation_id="10",
            ledger=ledger2,
            environ={"XBOT_OPTOUT_KEYWORDS": phrase},
        )
        self.assertFalse(nomatch["blocked"])

    def test_bounds_malformed_fail_closed_redacted_without_ledger(self):
        too_many = ",".join(f"word{i}" for i in range(101))
        too_long = "x" * 129
        huge = "a" * 32769
        cases = [
            too_many,
            too_long,
            huge,
            "#",
            "##",
            "# #",
            "## #",
            "#\t#",
            "#\u00a0#",
            "stop,###",
            "stop\u0000now",
        ]
        for raw in cases:
            with self.subTest(raw=raw[:20]):
                result = xbot_optout.evaluate_suppression(
                    text="anything",
                    author_username="alice",
                    author_id="1",
                    tweet_id="10",
                    conversation_id="10",
                    profile_home=self.td,
                    environ={"XBOT_OPTOUT_KEYWORDS": raw},
                )
                self.assertTrue(result["blocked"])
                self.assertEqual(result["code"], "config_error")
                self.assertFalse(result["suppressed"])
                self.assertIn("opt-out configuration error", result["reason"])
                self.assertNotIn(raw[:20], json.dumps(result))
                self.assertFalse(os.path.exists(self.db_path()))

    def test_likes_configuration_remains_separate(self):
        config = xbot_settings.PluginConfig(
            settings={},
            profile_home=self.td,
        )
        with patch.dict(
            os.environ,
            {
                "XBOT_OPTOUT_KEYWORDS": "stop",
                "XBOT_LIKE_OPTOUT_AUTHORS": "@blocked",
            },
            clear=False,
        ):
            reactions = config.reactions_cfg()
        self.assertEqual(reactions["optout_authors"], ["blocked"])
        self.assertNotIn("optout_keywords", xbot_settings.CONFIG_KEYS)


class OptOutLedgerTest(OptOutBase):
    def test_persistence_permissions_profile_isolation_and_permanent_author(self):
        ledger = self.ledger()
        recorded = ledger.record_suppression(
            author_key="alice",
            author_id="42",
            author_username="alice",
            tweet_id="10",
            conversation_id="10",
            source_keyword="stop",
            now=100,
        )
        self.assertTrue(recorded["author_added"])
        self.assertTrue(recorded["event_added"])
        self.assertTrue(os.path.exists(self.db_path()))
        self.assertEqual(stat.S_IMODE(os.stat(self.db_path()).st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(os.stat(os.path.dirname(self.db_path())).st_mode), 0o700)
        self.assertEqual(ledger.stats(), {"authors": 1, "events": 1, "audit": 1})

        # Subsequent benign mention from the same author is permanently suppressed.
        result = xbot_optout.evaluate_suppression(
            text="hello friend",
            author_username="ALICE",
            author_id="42",
            tweet_id="11",
            conversation_id="11",
            profile_home=self.td,
            environ={"XBOT_OPTOUT_KEYWORDS": "stop"},
        )
        self.assertTrue(result["blocked"])
        self.assertEqual(result["code"], "author")
        # Match by author_id even when username is missing or changed.
        by_id = xbot_optout.evaluate_suppression(
            text="hello",
            author_username="",
            author_id="42",
            tweet_id="12",
            conversation_id="12",
            profile_home=self.td,
            environ={},
        )
        self.assertTrue(by_id["blocked"])
        self.assertEqual(by_id["code"], "author")

        # A different profile/state directory has its own isolated ledger.
        other = tempfile.TemporaryDirectory()
        try:
            other_result = xbot_optout.evaluate_suppression(
                text="hello friend",
                author_username="alice",
                author_id="42",
                tweet_id="11",
                conversation_id="11",
                profile_home=other.name,
                environ={},
            )
            self.assertFalse(other_result["blocked"])
        finally:
            other.cleanup()

    def test_event_audit_and_duplicate_tweet(self):
        ledger = self.ledger()
        ledger.record_suppression(
            author_key="alice",
            author_id="42",
            author_username="alice",
            tweet_id="10",
            conversation_id="10",
            source_keyword="stop",
            now=100,
        )
        ledger.record_suppression(
            author_key="alice",
            author_id="42",
            author_username="alice",
            tweet_id="10",
            conversation_id="10",
            source_keyword="stop",
            now=101,
        )
        stats = ledger.stats()
        self.assertEqual(stats["authors"], 1)
        self.assertEqual(stats["events"], 1)
        self.assertEqual(stats["audit"], 2)
        listed = ledger.list_suppressions(limit=10)
        self.assertEqual(listed["authors"][0]["author_key"], "alice")
        self.assertIn("optout_keyword", [r["action"] for r in listed["audit"]])

    def test_bounds_pruning_and_author_cap(self):
        ledger = self.ledger()
        with patch.object(xbot_optout, "MAX_EVENT_RECORDS", 3), patch.object(
            xbot_optout, "MAX_AUDIT_ROWS", 2
        ):
            for i in range(5):
                ledger.record_suppression(
                    author_key=f"user{i}",
                    author_id=str(i),
                    author_username=f"user{i}",
                    tweet_id=str(100 + i),
                    conversation_id=str(100 + i),
                    source_keyword="stop",
                    now=200 + i,
                )
        stats = ledger.stats()
        self.assertEqual(stats["authors"], 5)
        self.assertEqual(stats["events"], 3)
        self.assertEqual(stats["audit"], 2)
        events = ledger.list_suppressions(limit=10)["events"]
        self.assertEqual(
            sorted(e["tweet_id"] for e in events),
            ["102", "103", "104"],
        )
        with patch.object(xbot_optout, "MAX_AUTHOR_RECORDS", 1):
            # Existing author may still record events; a new author fails closed.
            with self.assertRaises(xbot_optout.OptOutLedgerError) as ctx:
                ledger.record_suppression(
                    author_key="newuser",
                    author_id="999",
                    author_username="newuser",
                    tweet_id="999",
                    conversation_id="999",
                    source_keyword="stop",
                )
            self.assertEqual(ctx.exception.code, "author_cap_reached")
        with patch.object(xbot_optout, "MAX_AUTHOR_RECORDS", 5):
            result = xbot_optout.evaluate_suppression(
                text="stop",
                author_username="newuser",
                author_id="999",
                tweet_id="999",
                conversation_id="999",
                profile_home=self.td,
                ledger=ledger,
                environ={"XBOT_OPTOUT_KEYWORDS": "stop"},
            )
        self.assertTrue(result["blocked"])
        self.assertEqual(result["code"], "ledger_error")
        self.assertEqual(result["error"], "author_cap_reached")

    def test_cli_list_json_and_remove_selectors(self):
        ledger = self.ledger()
        ledger.record_suppression(
            author_key="alice",
            author_id="42",
            author_username="alice",
            tweet_id="10",
            conversation_id="20",
            source_keyword="stop",
        )
        ledger.record_suppression(
            author_key="bob",
            author_id="43",
            author_username="bob",
            tweet_id="11",
            conversation_id="21",
            source_keyword="stop",
        )
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = xbot_optout.main(["--state-dir", os.path.dirname(self.db_path()), "--json", "list", "--limit", "5"])
        self.assertEqual(rc, 0)
        data = json.loads(out.getvalue())
        self.assertTrue(data["ok"])
        self.assertEqual(len(data["suppressions"]["authors"]), 2)
        # Author remove by handle.
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = xbot_optout.main(["--state-dir", os.path.dirname(self.db_path()), "--json", "remove", "@alice"])
        self.assertEqual(rc, 0)
        self.assertFalse(ledger.is_author_suppressed("alice", "42"))
        # Tweet remove.
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = xbot_optout.main(["--state-dir", os.path.dirname(self.db_path()), "--json", "remove", "--tweet", "11"])
        self.assertEqual(rc, 0)
        self.assertFalse(ledger.is_tweet_suppressed("11"))
        # Conversation remove.
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = xbot_optout.main(["--state-dir", os.path.dirname(self.db_path()), "--json", "remove", "--conversation", "20"])
        self.assertEqual(rc, 0)
        self.assertFalse(ledger.is_conversation_suppressed("20"))
        # Not found exits 1.
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = xbot_optout.main(["--state-dir", os.path.dirname(self.db_path()), "--json", "remove", "--tweet", "404"])
        self.assertEqual(rc, 1)

    def test_schema_version_and_corrupt_ledger_fail_closed_redacted(self):
        os.makedirs(os.path.dirname(self.db_path()), exist_ok=True)
        Path(self.db_path()).write_bytes(b"not a sqlite database")
        result = xbot_optout.evaluate_suppression(
            text="hello",
            author_username="alice",
            author_id="1",
            tweet_id="10",
            conversation_id="10",
            profile_home=self.td,
            environ={},
        )
        self.assertTrue(result["blocked"])
        self.assertEqual(result["code"], "ledger_error")
        self.assertEqual(result["reason"], "opt-out ledger unavailable")
        self.assertNotIn(self.db_path(), result["reason"] + result["error"])
        with self.assertRaises(xbot_optout.OptOutLedgerError):
            self.ledger().stats()
        # Schema version > 1 also fails closed.
        os.unlink(self.db_path())
        conn = sqlite3.connect(self.db_path())
        conn.execute("PRAGMA user_version=2")
        conn.close()
        with self.assertRaises(xbot_optout.OptOutLedgerError) as ctx:
            self.ledger().stats()
        self.assertEqual(ctx.exception.code, "schema_unsupported")

    def test_state_dir_path_not_directory_fails_closed(self):
        profile = os.path.join(self.td, "notdir-profile")
        os.makedirs(profile)
        Path(profile, "xbot").write_text("not a directory", encoding="utf-8")
        result = xbot_optout.evaluate_suppression(
            text="hello",
            author_username="alice",
            author_id="1",
            tweet_id="10",
            conversation_id="10",
            profile_home=profile,
            environ={},
        )
        self.assertTrue(result["blocked"])
        self.assertEqual(result["code"], "ledger_error")
        self.assertEqual(result["reason"], "opt-out ledger unavailable")

    def test_unreadable_state_dir_with_disabled_keywords_fails_closed(self):
        ledger = self.ledger()
        ledger.record_suppression(
            author_key="alice",
            author_id="42",
            author_username="alice",
            tweet_id="10",
            conversation_id="10",
            source_keyword="stop",
        )
        state_dir = os.path.dirname(self.db_path())
        os.chmod(state_dir, 0o000)
        try:
            result = xbot_optout.evaluate_suppression(
                text="hello",
                author_username="alice",
                author_id="42",
                tweet_id="11",
                conversation_id="11",
                profile_home=self.td,
                environ={},
            )
            with self.assertRaises(xbot_optout.OptOutLedgerError):
                self.ledger().stats()
            with self.assertRaises(xbot_optout.OptOutLedgerError):
                self.ledger().list_suppressions()
            doctor = xbot_optout.doctor_summary(profile_home=self.td, environ={})
            self.assertEqual(doctor["ledger"].get("error"), "ledger_unavailable")
        finally:
            os.chmod(state_dir, 0o700)
        self.assertTrue(result["blocked"])
        self.assertEqual(result["code"], "ledger_error")
        self.assertEqual(result["reason"], "opt-out ledger unavailable")

    def test_existing_readonly_ledger_fails_closed_for_nonmatching_text(self):
        ledger = self.ledger()
        ledger.record_suppression(
            author_key="alice",
            author_id="42",
            author_username="alice",
            tweet_id="10",
            conversation_id="10",
            source_keyword="stop",
        )
        os.chmod(self.db_path(), 0o400)
        try:
            for environ in ({}, {"XBOT_OPTOUT_KEYWORDS": "stop"}):
                with self.subTest(environ=environ):
                    result = xbot_optout.evaluate_suppression(
                        text="hello",
                        author_username="bob",
                        author_id="99",
                        tweet_id="12",
                        conversation_id="12",
                        profile_home=self.td,
                        environ=environ,
                    )
                    self.assertTrue(result["blocked"])
                    self.assertEqual(result["code"], "ledger_error")
        finally:
            os.chmod(self.db_path(), 0o600)

    def test_author_key_storage_is_bounded_and_redacted(self):
        secret_like = "Bearer sk-abcdefghijklmnopqrstuvwxyz0123456789 " + "A" * 500 + "\x00"
        result = xbot_optout.evaluate_suppression(
            text="please stop",
            author_username="@" + secret_like,
            author_id="9" * 400,
            tweet_id="10",
            conversation_id="10",
            profile_home=self.td,
            environ={"XBOT_OPTOUT_KEYWORDS": "stop"},
        )
        self.assertTrue(result["blocked"])
        conn = sqlite3.connect(self.db_path())
        try:
            rows = [
                conn.execute(
                    "SELECT author_key, author_id, author_username FROM " + table
                ).fetchone()
                for table in ("optout_authors", "optout_events", "optout_audit")
            ]
        finally:
            conn.close()
        for row in rows:
            for value in row:
                self.assertLessEqual(len(value), 128)
                self.assertNotIn("\x00", value)
                self.assertNotIn("sk-abcdefghijklmnopqrstuvwxyz0123456789", value)


class OptOutWorkerEventsTest(OptOutBase):
    def _state(self):
        return {
            "since_id": None,
            "replied_ids": [],
            "direct_replies": {},
            "seen_event_uuids": [],
            "claims": {},
            "per_user_day": {},
            "counts": {},
            "originals": {},
        }

    def _mention_data(self, text, user="alice", tid="10", extra_tweets=None):
        return {
            "data": [
                {
                    "id": tid,
                    "author_id": "1",
                    "conversation_id": tid,
                    "text": text,
                }
            ],
            "includes": {
                "users": [{"id": "1", "username": user}],
                "tweets": extra_tweets or [],
            },
        }

    def test_worker_collect_actionable_suppresses_before_owner_and_caps(self):
        state = self._state()
        with patch.dict(os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop"}, clear=False):
            skips = []
            with patch.object(
                xbot_worker, "owner_thread_check", side_effect=AssertionError("owner should not run")
            ):
                actionable, _ = xbot_worker.collect_actionable(
                    {
                        "allowlist": ["alice"],
                        "max_run": 3,
                        "max_day": 20,
                        "max_user_day": 1,
                    },
                    state,
                    self._mention_data("please STOP now"),
                    skips=skips,
                    profile_home=self.td,
                )
            self.assertEqual(actionable, [])
            self.assertIn("opt-out", skips[0]["reason"])
            self.assertTrue(self.ledger().is_author_suppressed("alice", "1"))
            # Subsequent benign mention is suppressed permanently before allowlist/owner.
            skips2 = []
            actionable2, _ = xbot_worker.collect_actionable(
                {
                    "allowlist": ["alice"],
                    "max_run": 3,
                    "max_day": 20,
                    "max_user_day": 1,
                },
                state,
                self._mention_data("hello", tid="11"),
                skips=skips2,
                profile_home=self.td,
            )
            self.assertEqual(actionable2, [])
            self.assertIn("opted out", skips2[0]["reason"])

    def test_worker_direct_text_only_ignores_parent_keyword(self):
        state = self._state()
        data = self._mention_data(
            "hello",
            extra_tweets=[{"id": "9", "author_id": "1", "text": "stop"}],
        )
        data["data"][0]["referenced_tweets"] = [{"type": "replied_to", "id": "9"}]
        with patch.dict(os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop"}, clear=False):
            with patch.object(xbot_worker, "owner_thread_check", return_value=(True, "")):
                actionable, _ = xbot_worker.collect_actionable(
                    {
                        "allowlist": ["alice"],
                        "max_run": 3,
                        "max_day": 20,
                        "max_user_day": 1,
                    },
                    state,
                    data,
                    profile_home=self.td,
                )
        self.assertEqual(len(actionable), 1)
        self.assertEqual(self.ledger().stats()["events"], 0)

    def test_worker_run_once_config_error_no_fetch_draft_or_post(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_OPTOUT_KEYWORDS": "###",
                "XBOT_ALLOWLIST": "alice",
                "XBOT_DRY_RUN": "0",
            },
            clear=False,
        ), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", side_effect=AssertionError("no credentials check")
        ), patch.object(
            xbot_worker.xbot_xapi, "get_mentions", side_effect=AssertionError("no fetch")
        ), patch.object(
            xbot_worker, "generate_reply", side_effect=AssertionError("no draft")
        ), patch.object(
            xbot_worker.xbot_state, "exclusive", return_value=contextlib.nullcontext()
        ), patch.object(
            xbot_worker.xbot_state, "load", return_value=self._state()
        ), patch.object(xbot_worker.xbot_state, "save") as save, patch.object(
            xbot_worker.xbot_xapi, "post_tweet", side_effect=AssertionError("no post")
        ):
            report = xbot_worker.run_once(profile_home=self.td)
        self.assertTrue(report.get("optout_blocked"))
        self.assertIn("opt-out configuration error", report["errors"])
        save.assert_not_called()
        self.assertFalse(os.path.exists(self.db_path()))

    def test_worker_run_once_suppressed_non_allowlisted_no_approval(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_OPTOUT_KEYWORDS": "stop",
                "XBOT_ALLOWLIST": "alice",
                "XBOT_DRY_RUN": "0",
                "XBOT_USER_ID": "42",
            },
            clear=False,
        ), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            xbot_worker.xbot_xapi, "get_mentions", return_value=self._mention_data("stop", user="stranger")
        ), patch.object(
            xbot_worker.xbot_xapi, "post_tweet"
        ) as post, patch.object(
            xbot_worker, "generate_reply"
        ) as generate, patch.object(
            xbot_worker.xbot_approval, "submit_reply_request"
        ) as submit, patch.object(
            xbot_worker.xbot_state, "exclusive", return_value=contextlib.nullcontext()
        ), patch.object(
            xbot_worker.xbot_state, "load", return_value=self._state()
        ), patch.object(xbot_worker.xbot_state, "save"):
            report = xbot_worker.run_once(profile_home=self.td)
        self.assertEqual(report["skipped"], 1)
        generate.assert_not_called()
        submit.assert_not_called()
        post.assert_not_called()
        self.assertTrue(self.ledger().is_author_suppressed("stranger", "1"))

    def test_worker_run_once_rechecks_before_post(self):
        def record_during_draft(*args, **kwargs):
            self.ledger().record_suppression(
                author_key="alice",
                author_id="1",
                author_username="alice",
                tweet_id="10",
                conversation_id="10",
                source_keyword="manual",
            )
            return "hello reply"

        with patch.dict(
            os.environ,
            {
                "XBOT_OPTOUT_KEYWORDS": "stop",
                "XBOT_ALLOWLIST": "alice",
                "XBOT_DRY_RUN": "0",
                "XBOT_USER_ID": "42",
            },
            clear=False,
        ), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            xbot_worker.xbot_xapi, "get_mentions", return_value=self._mention_data("hello")
        ), patch.object(
            xbot_worker.xbot_xapi, "post_tweet"
        ) as post, patch.object(
            xbot_worker, "generate_reply", side_effect=record_during_draft
        ), patch.object(
            xbot_worker.xbot_state, "exclusive", return_value=contextlib.nullcontext()
        ), patch.object(
            xbot_worker.xbot_state, "load", return_value=self._state()
        ), patch.object(xbot_worker.xbot_state, "save"):
            report = xbot_worker.run_once(profile_home=self.td)
        post.assert_not_called()
        self.assertEqual(report["posted"], 0)
        self.assertEqual(report["previews"], [])
        self.assertGreaterEqual(report["skipped"], 1)

    def test_worker_corrupt_ledger_fails_closed(self):
        os.makedirs(os.path.dirname(self.db_path()), exist_ok=True)
        Path(self.db_path()).write_bytes(b"garbage")
        with patch.dict(
            os.environ,
            {
                "XBOT_OPTOUT_KEYWORDS": "stop",
                "XBOT_ALLOWLIST": "alice",
                "XBOT_DRY_RUN": "0",
                "XBOT_USER_ID": "42",
            },
            clear=False,
        ), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            xbot_worker.xbot_xapi, "get_mentions", return_value=self._mention_data("hello")
        ), patch.object(
            xbot_worker, "generate_reply"
        ) as generate, patch.object(
            xbot_worker.xbot_state, "exclusive", return_value=contextlib.nullcontext()
        ), patch.object(
            xbot_worker.xbot_state, "load", return_value=self._state()
        ), patch.object(xbot_worker.xbot_state, "save"):
            report = xbot_worker.run_once(profile_home=self.td)
        generate.assert_not_called()
        self.assertIn("opt-out ledger unavailable", report["errors"])

    def _event(self, text, user="alice", tid="111", parent_text=None):
        raw = {
            "data": {
                "event_type": "post.mention.create",
                "event_uuid": "evt-1",
                "payload": {
                    "id": tid,
                    "author_id": "42",
                    "conversation_id": tid,
                    "text": text,
                },
                "includes": {"users": [{"id": "42", "username": user}]},
            }
        }
        if parent_text:
            raw["data"]["payload"]["referenced_tweets"] = [
                {"type": "replied_to", "id": "999"}
            ]
            raw["data"]["includes"]["tweets"] = [
                {"id": "999", "author_id": "77", "text": parent_text}
            ]
            raw["data"]["includes"]["users"].append({"id": "77", "username": "parent"})
        return xbot_events.normalize_event(raw)

    def test_events_handle_event_config_error_and_keyword_before_approval(self):
        cfg = {
            "allowlist": ["alice"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": False,
            "allow_urls": False,
        }
        with patch.dict(os.environ, {"XBOT_OPTOUT_KEYWORDS": "###"}, clear=False):
            with patch.object(
                xbot_events.xbot_worker, "owner_thread_check", side_effect=AssertionError("owner")
            ), patch.object(
                xbot_events.xbot_worker, "generate_reply", side_effect=AssertionError("draft")
            ):
                result = xbot_events.handle_event(
                    self._event("hello"), cfg, state=self._state(), profile_home=self.td
                )
        self.assertFalse(result["handled"])
        self.assertTrue(result.get("gate_rejected"))
        self.assertIn("opt-out configuration error", result["reason"])

        cfg_nonan = dict(cfg)
        cfg_nonan["allowlist"] = ["alice"]
        with patch.dict(os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop"}, clear=False):
            with patch.object(
                xbot_events.xbot_approval, "submit_reply_request"
            ) as submit, patch.object(
                xbot_events.xbot_worker, "owner_thread_check", side_effect=AssertionError("owner")
            ), patch.object(
                xbot_events.xbot_worker, "generate_reply", side_effect=AssertionError("draft")
            ):
                result = xbot_events.handle_event(
                    self._event("stop", user="stranger"),
                    cfg,
                    state=self._state(),
                    profile_home=self.td,
                )
        self.assertFalse(result["handled"])
        self.assertTrue(result.get("gate_rejected"))
        self.assertIn("opt-out keyword matched", result["reason"])
        submit.assert_not_called()
        self.assertTrue(self.ledger().is_author_suppressed("stranger", "42"))

    def test_events_handle_event_rechecks_before_post(self):
        cfg = {
            "allowlist": ["alice"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": False,
            "allow_urls": False,
        }

        def record_during_draft(*args, **kwargs):
            self.ledger().record_suppression(
                author_key="alice",
                author_id="42",
                author_username="alice",
                tweet_id="111",
                conversation_id="111",
                source_keyword="manual",
            )
            return "draft"

        with patch.dict(os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop"}, clear=False), patch.object(
            xbot_events.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(
            xbot_events.xbot_worker, "generate_reply", side_effect=record_during_draft
        ), patch.object(
            xbot_events.xbot_xapi, "post_tweet"
        ) as post:
            result = xbot_events.handle_event(
                self._event("hello"), cfg, state=self._state(), profile_home=self.td
            )
        post.assert_not_called()
        self.assertFalse(result["handled"])
        self.assertTrue(result.get("gate_rejected"))
        self.assertIn("opted out", result["reason"])

    def test_events_direct_text_only_and_approval_candidates_suppressed(self):
        cfg = {
            "allowlist": ["alice"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": True,
            "allow_urls": False,
        }
        with patch.dict(os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop"}, clear=False), patch.object(
            xbot_events.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(
            xbot_events.xbot_worker, "generate_reply", return_value="ok"
        ) as generate:
            result = xbot_events.handle_event(
                self._event("hello", parent_text="stop"),
                cfg,
                state=self._state(),
                profile_home=self.td,
            )
        self.assertTrue(result["handled"])
        generate.assert_called_once()
        self.assertEqual(self.ledger().stats()["events"], 0)

        data = {
            "data": [
                {
                    "id": "111",
                    "author_id": "42",
                    "conversation_id": "111",
                    "text": "please stop",
                }
            ],
            "includes": {"users": [{"id": "42", "username": "stranger"}]},
        }
        with patch.dict(os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop"}, clear=False), patch.object(
            xbot_events.xbot_worker, "owner_thread_check", side_effect=AssertionError("owner")
        ):
            candidates = xbot_events.approval_candidates(
                {"allowlist": ["alice"]},
                self._state(),
                data,
                bot_username="testbot",
                profile_home=self.td,
            )
        self.assertEqual(candidates, [])
        self.assertTrue(self.ledger().is_author_suppressed("stranger", "42"))

    def test_events_corrupt_ledger_fails_closed(self):
        os.makedirs(os.path.dirname(self.db_path()), exist_ok=True)
        Path(self.db_path()).write_bytes(b"garbage")
        cfg = {
            "allowlist": ["alice"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": False,
            "allow_urls": False,
        }
        with patch.dict(os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop"}, clear=False):
            result = xbot_events.handle_event(
                self._event("hello"), cfg, state=self._state(), profile_home=self.td
            )
            candidates = xbot_events.approval_candidates(
                {"allowlist": ["alice"]},
                self._state(),
                {"data": [], "includes": {}},
                profile_home=self.td,
            )
        self.assertFalse(result["handled"])
        self.assertTrue(result.get("gate_rejected"))
        self.assertIn("opt-out ledger unavailable", result["reason"])
        self.assertEqual(candidates, [])


class OptOutApprovalOperatorToolsTest(OptOutBase):
    def _approval_env(self):
        return patch.dict(
            os.environ,
            {
                "XBOT_ALLOWLIST": "alice",
                "XBOT_DRY_RUN": "0",
                "XBOT_APPROVAL_MODE": "on",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
                "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
                "XBOT_APPROVAL_CLI_UID": "",
                "XBOT_OPTOUT_KEYWORDS": "stop",
            },
            clear=False,
        )

    def test_approval_submit_central_guard(self):
        state = {
            "counts": {},
            "per_user_day": {},
            "replied_ids": [],
            "claims": {},
            "direct_replies": {},
            "seen_event_uuids": [],
        }
        with self._approval_env():
            res = xbot_approval.submit_reply_request(
                tweet_id="111",
                author_id="42",
                author_username="stranger",
                text="please STOP",
                conversation_id="111",
                trigger="poll",
                cfg={"allowlist": ["alice"], "max_day": 20, "max_user_day": 1},
                profile_home=self.td,
                state=state,
            )
            self.assertFalse(res["created"])
            self.assertIn("opt-out keyword matched", res["reason"])
            self.assertTrue(self.ledger().is_author_suppressed("stranger", "42"))
            store = xbot_approval.ApprovalBroker(profile_home=self.td)
            self.assertEqual(store.list_requests(limit=10), [])
            res2 = xbot_approval.submit_reply_request(
                tweet_id="112",
                author_id="42",
                author_username="stranger",
                text="hello",
                conversation_id="112",
                trigger="poll",
                cfg={"allowlist": ["alice"], "max_day": 20, "max_user_day": 1},
                profile_home=self.td,
                state=state,
            )
            self.assertFalse(res2["created"])
            self.assertIn("opted out", res2["reason"])
        with self._approval_env(), patch.dict(
            os.environ, {"XBOT_OPTOUT_KEYWORDS": "###"}, clear=False
        ):
            res3 = xbot_approval.submit_reply_request(
                tweet_id="113",
                author_id="43",
                author_username="other",
                text="hello",
                conversation_id="113",
                trigger="poll",
                cfg={"allowlist": ["alice"], "max_day": 20, "max_user_day": 1},
                profile_home=self.td,
                state=state,
            )
        self.assertFalse(res3["created"])
        self.assertIn("opt-out configuration error", res3["reason"])
        self.assertEqual(store.list_requests(limit=10), [])

    def test_approval_submit_corrupt_ledger_and_disabled_behavior(self):
        state = {
            "counts": {},
            "per_user_day": {},
            "replied_ids": [],
            "claims": {},
            "direct_replies": {},
            "seen_event_uuids": [],
        }
        with patch.dict(
            os.environ,
            {
                "XBOT_ALLOWLIST": "alice",
                "XBOT_DRY_RUN": "0",
                "XBOT_APPROVAL_MODE": "on",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
                "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
            },
            clear=False,
        ):
            os.environ.pop("XBOT_OPTOUT_KEYWORDS", None)
            res = xbot_approval.submit_reply_request(
                tweet_id="201",
                author_id="51",
                author_username="alice",
                text="hello",
                conversation_id="201",
                trigger="poll",
                cfg={"allowlist": ["alice"], "max_day": 20, "max_user_day": 1},
                profile_home=self.td,
                state=state,
            )
            self.assertTrue(res["created"], res)
            self.assertFalse(os.path.exists(self.db_path()))
        os.makedirs(os.path.dirname(self.db_path()), exist_ok=True)
        Path(self.db_path()).write_bytes(b"garbage")
        with self._approval_env():
            res2 = xbot_approval.submit_reply_request(
                tweet_id="202",
                author_id="52",
                author_username="other",
                text="hello",
                conversation_id="202",
                trigger="poll",
                cfg={"allowlist": ["alice"], "max_day": 20, "max_user_day": 1},
                profile_home=self.td,
                state=state,
            )
        self.assertFalse(res2["created"])
        self.assertIn("opt-out ledger unavailable", res2["reason"])


    def test_tools_doctor_and_process_event(self):
        with patch.dict(os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop, secret phrase"}, clear=False):
            info = json.loads(xbot_tools._tool_doctor(_profile_home=self.td))
        self.assertTrue(info["optout"]["enabled"])
        self.assertEqual(info["optout"]["phrase_count"], 2)
        self.assertEqual(info["optout"]["config_error"], "")
        self.assertEqual(info["optout"]["ledger"], {"authors": 0, "events": 0})
        self.assertNotIn("secret phrase", json.dumps(info))
        self.assertNotIn("stop", json.dumps(info["optout"]))

        raw = {
            "data": {
                "event_type": "post.mention.create",
                "event_uuid": "evt-1",
                "payload": {
                    "id": "111",
                    "author_id": "42",
                    "conversation_id": "111",
                    "text": "please stop now",
                },
                "includes": {"users": [{"id": "42", "username": "alice"}]},
            }
        }
        with patch.dict(
            os.environ,
            {
                "XBOT_OPTOUT_KEYWORDS": "stop",
                "XBOT_ALLOWLIST": "alice",
            },
            clear=False,
        ), patch.object(
            xbot_tools.xbot_worker, "generate_reply", side_effect=AssertionError("no draft")
        ):
            out = json.loads(
                xbot_tools._tool_process_event(
                    tool_input={"event": json.dumps(raw)}, _profile_home=self.td
                )
            )
        self.assertTrue(out["suppressed"])
        self.assertFalse(out["actionable"])
        self.assertIn("opt-out keyword matched", out["reason"])
        self.assertNotIn("draft", out)

        with patch.dict(
            os.environ,
            {"XBOT_OPTOUT_KEYWORDS": "###", "XBOT_ALLOWLIST": "alice"},
            clear=False,
        ), patch.object(
            xbot_tools.xbot_worker, "generate_reply", side_effect=AssertionError("no draft")
        ):
            out2 = json.loads(
                xbot_tools._tool_process_event(
                    tool_input={"event": json.dumps(raw)}, _profile_home=self.td
                )
            )
            doctor2 = json.loads(xbot_tools._tool_doctor(_profile_home=self.td))
        self.assertTrue(out2["suppressed"])
        self.assertIn("configuration error", out2["reason"])
        self.assertEqual(doctor2["optout"]["config_error"], "malformed_keyword")
        self.assertNotIn("###", json.dumps(doctor2))

        # Corrupt ledger doctor fallback is safe and exception-free.
        oc = os.path.join(self.td, "corrupt")
        os.makedirs(os.path.join(oc, "xbot"), exist_ok=True)
        Path(oc, "xbot", "optout.sqlite3").write_bytes(b"bad")
        with patch.dict(os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop"}, clear=False):
            doctor3 = json.loads(xbot_tools._tool_doctor(_profile_home=oc))
        self.assertEqual(doctor3["optout"]["ledger"].get("error"), "ledger_unavailable")
        self.assertNotIn("bad", json.dumps(doctor3))

    def test_process_event_preview_is_side_effect_free_for_ledger(self):
        raw = {
            "data": {
                "event_type": "post.mention.create",
                "event_uuid": "evt-preview",
                "payload": {
                    "id": "111",
                    "author_id": "42",
                    "conversation_id": "111",
                    "text": "please stop now",
                },
                "includes": {"users": [{"id": "42", "username": "alice"}]},
            }
        }
        with patch.dict(
            os.environ,
            {"XBOT_OPTOUT_KEYWORDS": "stop", "XBOT_ALLOWLIST": "alice"},
            clear=False,
        ), patch.object(
            xbot_tools.xbot_worker, "generate_reply", side_effect=AssertionError("no draft")
        ):
            out = json.loads(
                xbot_tools._tool_process_event(
                    tool_input={"event": json.dumps(raw)}, _profile_home=self.td
                )
            )
        self.assertTrue(out["suppressed"])
        self.assertFalse(os.path.exists(self.db_path()))

        ledger = self.ledger()
        ledger.record_suppression(
            author_key="bob",
            author_id="7",
            author_username="bob",
            tweet_id="20",
            conversation_id="20",
            source_keyword="stop",
        )
        before = ledger.stats()
        with patch.dict(
            os.environ,
            {"XBOT_OPTOUT_KEYWORDS": "stop", "XBOT_ALLOWLIST": "alice"},
            clear=False,
        ), patch.object(
            xbot_tools.xbot_worker, "generate_reply", side_effect=AssertionError("no draft")
        ):
            out2 = json.loads(
                xbot_tools._tool_process_event(
                    tool_input={"event": json.dumps(raw)}, _profile_home=self.td
                )
            )
        self.assertTrue(out2["suppressed"])
        self.assertEqual(ledger.stats(), before)


if __name__ == "__main__":
    unittest.main()
