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
import xbot_store  # noqa: E402
import xbot_tools  # noqa: E402
import xbot_worker  # noqa: E402


def _summon_tweet(tweet_id="111", author_id="42"):
    return {
        "id": str(tweet_id),
        "author_id": str(author_id),
        "conversation_id": str(tweet_id),
        "text": "hello @testbot",
        "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
    }


class OptOutBase(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        environ = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith("XBOT_")
        }
        environ["HERMES_HOME"] = self.td
        self._env = patch.dict(os.environ, environ, clear=True)
        self._env.start()

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def ledger(self, **kwargs):
        return xbot_optout.OptOutLedger(profile_home=self.td, **kwargs)

    def db_path(self):
        return os.path.join(self.td, "xbot", "optout.sqlite3")

    def dir_file_state(self, directory):
        entries = {}
        for entry in sorted(Path(directory).iterdir(), key=lambda p: p.name):
            st = entry.lstat()
            data = entry.read_bytes() if stat.S_ISREG(st.st_mode) else None
            entries[entry.name] = (data, st.st_mtime_ns, stat.S_IFMT(st.st_mode))
        return entries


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

    def test_exact_bounds_and_dedupe_before_cap(self):
        exact_phrases = ",".join(f"word{i}" for i in range(100))
        parsed = xbot_optout.parse_keywords({"XBOT_OPTOUT_KEYWORDS": exact_phrases})
        self.assertEqual(parsed["error"], "")
        self.assertTrue(parsed["enabled"])
        self.assertEqual(len(parsed["phrases"]), 100)
        duplicates = exact_phrases + ",word0,word1"
        parsed_dup = xbot_optout.parse_keywords({"XBOT_OPTOUT_KEYWORDS": duplicates})
        self.assertEqual(parsed_dup["error"], "")
        self.assertEqual(len(parsed_dup["phrases"]), 100)
        over = ",".join(f"word{i}" for i in range(101))
        self.assertEqual(
            xbot_optout.parse_keywords({"XBOT_OPTOUT_KEYWORDS": over})["error"],
            "too_many_phrases",
        )
        self.assertEqual(
            xbot_optout.parse_keywords({"XBOT_OPTOUT_KEYWORDS": "x" * 128})["error"],
            "",
        )
        self.assertEqual(
            xbot_optout.parse_keywords({"XBOT_OPTOUT_KEYWORDS": "x" * 129})["error"],
            "malformed_keyword",
        )
        # NFKC/casefold expansion overflows the normalized length bound.
        self.assertEqual(
            xbot_optout.parse_keywords({"XBOT_OPTOUT_KEYWORDS": "ß" * 64})["phrases"],
            ["ss" * 64],
        )
        self.assertEqual(
            xbot_optout.parse_keywords({"XBOT_OPTOUT_KEYWORDS": "ß" * 65})["error"],
            "malformed_keyword",
        )
        # Exact raw env-character boundary with 100 valid unique phrases.
        base = ",".join(f"p{i:02d}" for i in range(100))
        exact_env = base + " " * (xbot_optout.MAX_ENV_CHARS - len(base))
        parsed_env = xbot_optout.parse_keywords({"XBOT_OPTOUT_KEYWORDS": exact_env})
        self.assertEqual(parsed_env["error"], "")
        self.assertEqual(len(parsed_env["phrases"]), 100)
        self.assertEqual(
            xbot_optout.parse_keywords(
                {"XBOT_OPTOUT_KEYWORDS": exact_env + " "}
            )["error"],
            "env_too_large",
        )

    def test_control_characters_rejected_before_strip(self):
        for raw in (
            "\u2028stop",
            "stop\u2028",
            "stop\u2029",
            "\u2029stop",
            "stop\x0b",
            "\x0bstop",
            "stop\x0c",
            "\x0cstop",
            "stop\u2028now",
        ):
            with self.subTest(raw=raw):
                parsed = xbot_optout.parse_keywords({"XBOT_OPTOUT_KEYWORDS": raw})
                self.assertEqual(parsed["error"], "malformed_keyword")
                self.assertFalse(parsed["enabled"])
                result = xbot_optout.evaluate_suppression(
                    text="hello",
                    author_username="alice",
                    author_id="1",
                    tweet_id="10",
                    conversation_id="10",
                    profile_home=self.td,
                    environ={"XBOT_OPTOUT_KEYWORDS": raw},
                )
                self.assertTrue(result["blocked"])
                self.assertEqual(result["code"], "config_error")
                self.assertFalse(os.path.exists(self.db_path()))
        # Tabs/newlines remain allowed whitespace and disabled empty values.
        self.assertEqual(
            xbot_optout.parse_keywords({"XBOT_OPTOUT_KEYWORDS": "\t\n"})["error"],
            "",
        )

    def test_normalization_boundaries_hash_and_accents(self):
        self.assertEqual(
            xbot_optout.parse_keywords({"XBOT_OPTOUT_KEYWORDS": "# stop"})["phrases"],
            ["stop"],
        )
        self.assertEqual(
            xbot_optout.parse_keywords({"XBOT_OPTOUT_KEYWORDS": " # STop "})["phrases"],
            ["stop"],
        )
        self.assertEqual(xbot_optout.match_keyword("cafe", ["café"]), "")
        self.assertEqual(xbot_optout.match_keyword("café", ["cafe"]), "")
        self.assertEqual(xbot_optout.match_keyword("stopé", ["stop"]), "")
        self.assertEqual(xbot_optout.match_keyword("stop\u0308", ["stop"]), "")
        self.assertEqual(xbot_optout.match_keyword("stop\u0301now", ["stop"]), "")
        self.assertEqual(xbot_optout.match_keyword("stop\u00a0now", ["stop"]), "stop")
        self.assertEqual(xbot_optout.match_keyword("#stop", ["stop"]), "stop")
        self.assertEqual(xbot_optout.match_keyword("@bot STOP!", ["stop"]), "stop")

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
            existing = ledger.record_suppression(
                author_key="user0",
                author_id="0",
                author_username="user0",
                tweet_id="200",
                conversation_id="200",
                source_keyword="stop",
            )
            self.assertFalse(existing["author_added"])
            self.assertTrue(existing["event_added"])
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

    def test_author_cap_exact_boundary_and_saturation_policy(self):
        # ADR-0004: cap saturation blocks matching interactions as ledger_error
        # and never records a new author; later non-matching mentions from that
        # unrecorded author are not permanently suppressed (bounded deny-only
        # policy; operators must remove suppressions).
        ledger = self.ledger()
        with patch.object(xbot_optout, "MAX_AUTHOR_RECORDS", 2):
            for i in range(2):
                ledger.record_suppression(
                    author_key=f"user{i}",
                    author_id=str(i),
                    author_username=f"user{i}",
                    tweet_id=str(10 + i),
                    conversation_id=str(10 + i),
                    source_keyword="stop",
                )
            existing = ledger.record_suppression(
                author_key="user0",
                author_id="0",
                author_username="user0",
                tweet_id="12",
                conversation_id="12",
                source_keyword="stop",
            )
            self.assertFalse(existing["author_added"])
            self.assertTrue(existing["event_added"])
            before = ledger.stats()
            with self.assertRaises(xbot_optout.OptOutLedgerError) as ctx:
                ledger.record_suppression(
                    author_key="newuser",
                    author_id="9",
                    author_username="newuser",
                    tweet_id="99",
                    conversation_id="99",
                    source_keyword="stop",
                )
            self.assertEqual(ctx.exception.code, "author_cap_reached")
            self.assertEqual(ledger.stats(), before)
            matched = xbot_optout.evaluate_suppression(
                text="please stop",
                author_username="newuser",
                author_id="9",
                tweet_id="99",
                conversation_id="99",
                ledger=ledger,
                environ={"XBOT_OPTOUT_KEYWORDS": "stop"},
            )
            self.assertTrue(matched["blocked"])
            self.assertEqual(matched["code"], "ledger_error")
            self.assertEqual(matched["error"], "author_cap_reached")
            benign = xbot_optout.evaluate_suppression(
                text="hello",
                author_username="newuser",
                author_id="9",
                tweet_id="100",
                conversation_id="100",
                ledger=ledger,
                environ={"XBOT_OPTOUT_KEYWORDS": "stop"},
            )
            self.assertFalse(benign["blocked"])
            self.assertEqual(ledger.stats(), before)

    def test_conversation_suppression_is_global_across_authors_and_removable(self):
        ledger = self.ledger()
        ledger.record_suppression(
            author_key="bob",
            author_id="7",
            author_username="bob",
            tweet_id="300",
            conversation_id="500",
            source_keyword="stop",
        )
        blocked = xbot_optout.evaluate_suppression(
            text="hello",
            author_username="alice",
            author_id="9",
            tweet_id="301",
            conversation_id="500",
            ledger=ledger,
            environ={},
        )
        self.assertTrue(blocked["blocked"])
        self.assertEqual(blocked["code"], "conversation")
        removed = ledger.remove("500", kind="conversation")
        self.assertEqual(removed["removed"], 1)
        allowed = xbot_optout.evaluate_suppression(
            text="hello",
            author_username="alice",
            author_id="9",
            tweet_id="301",
            conversation_id="500",
            ledger=ledger,
            environ={},
        )
        self.assertFalse(allowed["blocked"])

    def test_preview_record_false_matches_writability_and_does_not_create(self):
        state_dir = os.path.dirname(self.db_path())
        os.makedirs(state_dir, mode=0o700, exist_ok=True)
        os.chmod(state_dir, 0o555)
        try:
            common = {
                "text": "hello",
                "author_username": "alice",
                "author_id": "1",
                "tweet_id": "10",
                "conversation_id": "10",
                "profile_home": self.td,
                "environ": {"XBOT_OPTOUT_KEYWORDS": "stop"},
            }
            preview = xbot_optout.evaluate_suppression(record=False, **common)
            actual = xbot_optout.evaluate_suppression(record=True, **common)
        finally:
            os.chmod(state_dir, 0o700)
        for result in (preview, actual):
            self.assertTrue(result["blocked"])
            self.assertEqual(result["code"], "ledger_error")
            self.assertEqual(result["error"], "ledger_inaccessible")
        self.assertFalse(os.path.exists(self.db_path()))

        # Existing read-only ledger disagrees with both preview and actual gates.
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
            for record in (False, True):
                result = xbot_optout.evaluate_suppression(
                    text="hello",
                    author_username="bob",
                    author_id="99",
                    tweet_id="12",
                    conversation_id="12",
                    profile_home=self.td,
                    environ={"XBOT_OPTOUT_KEYWORDS": "stop"},
                    record=record,
                )
                self.assertTrue(result["blocked"])
                self.assertEqual(result["code"], "ledger_error")
                self.assertEqual(result["error"], "ledger_inaccessible")
        finally:
            os.chmod(self.db_path(), 0o600)

        # Unwritable state dir with an existing ledger blocks previews too.
        os.chmod(state_dir, 0o500)
        try:
            preview_existing = xbot_optout.evaluate_suppression(
                text="hello",
                author_username="bob",
                author_id="99",
                tweet_id="12",
                conversation_id="12",
                profile_home=self.td,
                environ={},
                record=False,
            )
        finally:
            os.chmod(state_dir, 0o700)
        self.assertTrue(preview_existing["blocked"])
        self.assertEqual(preview_existing["code"], "ledger_error")
        self.assertEqual(preview_existing["error"], "ledger_inaccessible")

    def test_readonly_paths_preserve_live_wal_ledger_sidecars(self):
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
        state_dir = os.path.dirname(self.db_path())
        writer = sqlite3.connect(self.db_path(), isolation_level=None)
        try:
            writer.execute("PRAGMA journal_mode=WAL")
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute(
                "INSERT INTO optout_authors(author_key, author_id, author_username,"
                " first_tweet_id, first_conversation_id, source_keyword,"
                " source_tweet_id, created_at) VALUES(?,?,?,?,?,?,?,?)",
                ("bob", "43", "bob", "11", "11", "stop", "11", 101),
            )
            self.assertTrue(os.path.exists(self.db_path() + "-wal"))
            self.assertTrue(os.path.exists(self.db_path() + "-shm"))
            before = self.dir_file_state(state_dir)

            self.assertTrue(ledger.preview_ready(require_creatable=True))
            self.assertTrue(ledger.preview_ready(require_creatable=False))
            self.assertEqual(
                ledger.stats(), {"authors": 2, "events": 1, "audit": 1}
            )
            self.assertTrue(ledger.is_author_suppressed("bob", "43"))
            self.assertFalse(ledger.is_author_suppressed("carol", "44"))
            listed = ledger.list_suppressions(limit=10)
            self.assertEqual(
                {row["author_key"] for row in listed["authors"]},
                {"alice", "bob"},
            )
            existing = xbot_optout.evaluate_suppression(
                text="hello",
                author_username="bob",
                author_id="43",
                tweet_id="12",
                conversation_id="12",
                profile_home=self.td,
                environ={},
                record=False,
            )
            self.assertTrue(existing["blocked"])
            self.assertEqual(existing["code"], "author")
            preview = xbot_optout.evaluate_suppression(
                text="please stop",
                author_username="carol",
                author_id="44",
                tweet_id="13",
                conversation_id="13",
                profile_home=self.td,
                environ={"XBOT_OPTOUT_KEYWORDS": "stop"},
                record=False,
            )
            self.assertTrue(preview["blocked"])
            self.assertEqual(preview["code"], "keyword")
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = xbot_optout.main(["--state-dir", state_dir, "--json", "list"])
            self.assertEqual(rc, 0)
            data = json.loads(out.getvalue())
            self.assertEqual(
                {row["author_key"] for row in data["authors"]},
                {"alice", "bob"},
            )
            doctor = xbot_optout.doctor_summary(profile_home=self.td, environ={})
            self.assertEqual(doctor["ledger"], {"authors": 2, "events": 1})
            self.assertEqual(self.dir_file_state(state_dir), before)
        finally:
            writer.close()

    def test_checkpoint_between_snapshot_copies_preserves_committed_rows(self):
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
        writer = sqlite3.connect(self.db_path(), isolation_level=None)
        try:
            writer.execute("PRAGMA journal_mode=WAL")
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute("BEGIN")
            writer.execute(
                "INSERT INTO optout_authors(author_key, author_id, author_username,"
                " first_tweet_id, first_conversation_id, source_keyword,"
                " source_tweet_id, created_at) VALUES(?,?,?,?,?,?,?,?)",
                ("bob", "43", "bob", "11", "11", "stop", "11", 101),
            )
            writer.execute("COMMIT")
            self.assertTrue(os.path.exists(self.db_path() + "-wal"))
            real_copy = xbot_optout.OptOutLedger._copy_snapshot_file
            copied = []

            def copy_and_checkpoint(owner, src, dst, *, required):
                result = real_copy(owner, src, dst, required=required)
                copied.append(os.fspath(src))
                if len(copied) == 1:
                    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                return result

            with patch.object(
                xbot_optout.OptOutLedger,
                "_copy_snapshot_file",
                copy_and_checkpoint,
            ):
                stats = ledger.stats()
                listed = ledger.list_suppressions(limit=10)
        finally:
            writer.close()
        self.assertEqual(copied[:2], [self.db_path() + "-wal", self.db_path()])
        self.assertEqual(stats, {"authors": 2, "events": 1, "audit": 1})
        self.assertEqual(
            {row["author_key"] for row in listed["authors"]},
            {"alice", "bob"},
        )

    def test_commit_and_checkpoint_during_snapshot_is_retried_without_torn_view(self):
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
        writer = sqlite3.connect(self.db_path(), isolation_level=None)
        try:
            writer.execute("PRAGMA journal_mode=WAL")
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute("BEGIN")
            writer.execute(
                "INSERT INTO optout_authors(author_key, author_id, author_username,"
                " first_tweet_id, first_conversation_id, source_keyword,"
                " source_tweet_id, created_at) VALUES(?,?,?,?,?,?,?,?)",
                ("bob", "43", "bob", "11", "11", "stop", "11", 101),
            )
            writer.execute("COMMIT")
            real_copy = xbot_optout.OptOutLedger._copy_snapshot_file
            copied = []
            injected = {"done": False}

            def copy_and_commit_after_wal(owner, src, dst, *, required):
                result = real_copy(owner, src, dst, required=required)
                copied.append(os.fspath(src))
                if not injected["done"] and os.fspath(src) == self.db_path() + "-wal":
                    injected["done"] = True
                    writer.execute("BEGIN")
                    writer.execute(
                        "INSERT INTO optout_authors(author_key, author_id, author_username,"
                        " first_tweet_id, first_conversation_id, source_keyword,"
                        " source_tweet_id, created_at) VALUES(?,?,?,?,?,?,?,?)",
                        ("carol", "44", "carol", "12", "12", "stop", "12", 102),
                    )
                    writer.execute("COMMIT")
                    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                return result

            with patch.object(
                xbot_optout.OptOutLedger,
                "_copy_snapshot_file",
                copy_and_commit_after_wal,
            ):
                result = xbot_optout.evaluate_suppression(
                    text="hello",
                    author_username="carol",
                    author_id="44",
                    profile_home=self.td,
                    ledger=ledger,
                    record=False,
                )
                stats = ledger.stats()
        finally:
            writer.close()
        self.assertTrue(injected["done"])
        self.assertTrue(result["blocked"])
        self.assertEqual(result["code"], "author")
        self.assertEqual(stats, {"authors": 3, "events": 1, "audit": 1})
        self.assertGreaterEqual(copied.count(self.db_path() + "-wal"), 2)

    def test_snapshot_retry_exhaustion_fails_closed(self):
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
        calls = []

        def unstable_signature(owner):
            calls.append(1)
            return {"": (len(calls),), "-wal": None, "-journal": None}

        with patch.object(
            xbot_optout.OptOutLedger,
            "_snapshot_signature",
            unstable_signature,
        ):
            with self.assertRaises(xbot_optout.OptOutLedgerError) as ctx:
                ledger.stats()
        self.assertEqual(getattr(ctx.exception, "code", ""), "ledger_inaccessible")
        self.assertEqual(len(calls), 10)

    def test_readonly_paths_preserve_crash_pair_and_lone_sidecars(self):
        source_profile = os.path.join(self.td, "crash-source")
        source_ledger = xbot_optout.OptOutLedger(profile_home=source_profile)
        source_ledger.record_suppression(
            author_key="alice",
            author_id="42",
            author_username="alice",
            tweet_id="10",
            conversation_id="10",
            source_keyword="stop",
            now=100,
        )
        source_db = source_ledger.db_path
        writer = sqlite3.connect(source_db, isolation_level=None)
        try:
            writer.execute("PRAGMA journal_mode=WAL")
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute(
                "INSERT INTO optout_authors(author_key, author_id, author_username,"
                " first_tweet_id, first_conversation_id, source_keyword,"
                " source_tweet_id, created_at) VALUES(?,?,?,?,?,?,?,?)",
                ("bob", "43", "bob", "11", "11", "stop", "11", 101),
            )
            self.assertTrue(os.path.exists(source_db + "-wal"))
            self.assertTrue(os.path.exists(source_db + "-shm"))
            frozen = {
                suffix: Path(source_db + suffix).read_bytes()
                for suffix in ("", "-wal", "-shm")
            }
        finally:
            writer.close()

        def make_profile(name, *, include_db=True, sidecars=("-wal", "-shm")):
            profile = os.path.join(self.td, name)
            state_dir = os.path.join(profile, "xbot")
            os.makedirs(state_dir)
            if include_db:
                Path(state_dir, "optout.sqlite3").write_bytes(frozen[""])
            for suffix in sidecars:
                Path(state_dir, "optout.sqlite3" + suffix).write_bytes(
                    frozen[suffix]
                )
            return profile, state_dir

        # Complete frozen crash pair (db + wal + shm): reads WAL data and keeps all files intact.
        profile, state_dir = make_profile("crash-full")
        before = self.dir_file_state(state_dir)
        ledger = xbot_optout.OptOutLedger(profile_home=profile)
        self.assertTrue(ledger.preview_ready(require_creatable=True))
        self.assertEqual(ledger.stats(), {"authors": 2, "events": 1, "audit": 1})
        self.assertTrue(ledger.is_author_suppressed("bob", "43"))
        listed = ledger.list_suppressions(limit=10)
        self.assertEqual(
            {row["author_key"] for row in listed["authors"]},
            {"alice", "bob"},
        )
        existing = xbot_optout.evaluate_suppression(
            text="hello",
            author_username="bob",
            author_id="43",
            tweet_id="12",
            conversation_id="12",
            profile_home=profile,
            environ={},
            record=False,
        )
        self.assertTrue(existing["blocked"])
        self.assertEqual(existing["code"], "author")
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = xbot_optout.main(["--state-dir", state_dir, "--json", "list"])
        self.assertEqual(rc, 0)
        self.assertEqual(
            {row["author_key"] for row in json.loads(out.getvalue())["authors"]},
            {"alice", "bob"},
        )
        doctor = xbot_optout.doctor_summary(profile_home=profile, environ={})
        self.assertEqual(doctor["ledger"], {"authors": 2, "events": 1})
        self.assertEqual(self.dir_file_state(state_dir), before)

        # Lone WAL without shm is replayed in the snapshot, never creating source shm.
        profile, state_dir = make_profile("crash-wal", sidecars=("-wal",))
        before = self.dir_file_state(state_dir)
        ledger = xbot_optout.OptOutLedger(profile_home=profile)
        self.assertEqual(ledger.stats()["authors"], 2)
        self.assertTrue(ledger.is_author_suppressed("bob", "43"))
        self.assertEqual(
            xbot_optout.doctor_summary(profile_home=profile, environ={})["ledger"],
            {"authors": 2, "events": 1},
        )
        self.assertEqual(self.dir_file_state(state_dir), before)

        # Lone stale shm without WAL is left untouched and ignored.
        profile, state_dir = make_profile("crash-shm", sidecars=("-shm",))
        before = self.dir_file_state(state_dir)
        ledger = xbot_optout.OptOutLedger(profile_home=profile)
        self.assertEqual(ledger.stats()["authors"], 1)
        self.assertFalse(ledger.is_author_suppressed("bob", "43"))
        self.assertEqual(
            xbot_optout.doctor_summary(profile_home=profile, environ={})["ledger"],
            {"authors": 1, "events": 1},
        )
        self.assertEqual(self.dir_file_state(state_dir), before)

        # Orphan sidecars without a main db are untouched and never create the ledger.
        profile, state_dir = make_profile(
            "crash-orphan", include_db=False, sidecars=("-wal", "-shm")
        )
        before = self.dir_file_state(state_dir)
        ledger = xbot_optout.OptOutLedger(profile_home=profile)
        self.assertEqual(
            ledger.list_suppressions(), {"authors": [], "events": [], "audit": []}
        )
        self.assertEqual(ledger.stats(), {"authors": 0, "events": 0, "audit": 0})
        self.assertFalse(ledger.preview_ready(require_creatable=False))
        self.assertFalse(ledger.preview_ready(require_creatable=True))
        self.assertFalse(os.path.exists(os.path.join(state_dir, "optout.sqlite3")))
        self.assertEqual(
            xbot_optout.doctor_summary(profile_home=profile, environ={})["ledger"],
            {"authors": 0, "events": 0},
        )
        self.assertEqual(self.dir_file_state(state_dir), before)

        # Corrupt crash pair keeps error classification and leaves files untouched.
        profile, state_dir = make_profile("crash-corrupt")
        Path(state_dir, "optout.sqlite3").write_bytes(b"not a sqlite database")
        before = self.dir_file_state(state_dir)
        ledger = xbot_optout.OptOutLedger(profile_home=profile)
        with self.assertRaises(xbot_optout.OptOutLedgerError) as ctx:
            ledger.stats()
        self.assertEqual(ctx.exception.code, "corrupt_ledger")
        preview = xbot_optout.evaluate_suppression(
            text="hello",
            author_username="bob",
            author_id="43",
            tweet_id="12",
            conversation_id="12",
            profile_home=profile,
            environ={},
            record=False,
        )
        self.assertTrue(preview["blocked"])
        self.assertEqual(preview["code"], "ledger_error")
        self.assertEqual(preview["error"], "corrupt_ledger")
        self.assertEqual(
            xbot_optout.doctor_summary(profile_home=profile, environ={})["ledger"].get(
                "error"
            ),
            "ledger_unavailable",
        )
        self.assertEqual(self.dir_file_state(state_dir), before)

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
        # Schema version > 1 also fails closed through evaluate (preview and record).
        os.unlink(self.db_path())
        conn = sqlite3.connect(self.db_path())
        conn.execute("PRAGMA user_version=2")
        conn.close()
        with self.assertRaises(xbot_optout.OptOutLedgerError) as ctx:
            self.ledger().stats()
        self.assertEqual(ctx.exception.code, "schema_unsupported")
        for record in (False, True):
            with self.subTest(record=record):
                version_result = xbot_optout.evaluate_suppression(
                    text="hello",
                    author_username="alice",
                    author_id="1",
                    tweet_id="10",
                    conversation_id="10",
                    profile_home=self.td,
                    environ={},
                    record=record,
                )
                self.assertTrue(version_result["blocked"])
                self.assertEqual(version_result["code"], "ledger_error")
                self.assertEqual(version_result["error"], "schema_unsupported")

        # Populated DB with user_version=0 is unsupported, never treated as empty.
        os.unlink(self.db_path())
        conn = sqlite3.connect(self.db_path())
        conn.execute("CREATE TABLE unrelated (id INTEGER PRIMARY KEY)")
        conn.execute("INSERT INTO unrelated(id) VALUES (1)")
        conn.commit()
        conn.close()
        with self.assertRaises(xbot_optout.OptOutLedgerError) as ctx:
            self.ledger().stats()
        self.assertEqual(ctx.exception.code, "schema_unsupported")
        for record in (False, True):
            with self.subTest(populated_zero_version_record=record):
                zero_result = xbot_optout.evaluate_suppression(
                    text="hello",
                    author_username="alice",
                    author_id="1",
                    tweet_id="10",
                    conversation_id="10",
                    profile_home=self.td,
                    environ={},
                    record=record,
                )
                self.assertTrue(zero_result["blocked"])
                self.assertEqual(zero_result["code"], "ledger_error")
                self.assertEqual(zero_result["error"], "schema_unsupported")

        # Zero-byte ledger file fails closed as corrupt.
        os.unlink(self.db_path())
        Path(self.db_path()).write_bytes(b"")
        for record in (False, True):
            with self.subTest(zero_byte_record=record):
                empty_result = xbot_optout.evaluate_suppression(
                    text="hello",
                    author_username="alice",
                    author_id="1",
                    tweet_id="10",
                    conversation_id="10",
                    profile_home=self.td,
                    environ={},
                    record=record,
                )
                self.assertTrue(empty_result["blocked"])
                self.assertEqual(empty_result["code"], "ledger_error")
                self.assertEqual(empty_result["error"], "corrupt_ledger")
        with self.assertRaises(xbot_optout.OptOutLedgerError) as ctx:
            self.ledger().stats()
        self.assertEqual(ctx.exception.code, "corrupt_ledger")

        # Unreadable ledger mode 000 fails closed as inaccessible.
        os.unlink(self.db_path())
        self.ledger().record_suppression(
            author_key="alice",
            author_id="42",
            author_username="alice",
            tweet_id="10",
            conversation_id="10",
            source_keyword="stop",
        )
        os.chmod(self.db_path(), 0o000)
        try:
            for record in (False, True):
                with self.subTest(unreadable_record=record):
                    denied = xbot_optout.evaluate_suppression(
                        text="hello",
                        author_username="bob",
                        author_id="99",
                        tweet_id="12",
                        conversation_id="12",
                        profile_home=self.td,
                        environ={},
                        record=record,
                    )
                    self.assertTrue(denied["blocked"])
                    self.assertEqual(denied["code"], "ledger_error")
                    self.assertEqual(denied["error"], "ledger_inaccessible")
        finally:
            os.chmod(self.db_path(), 0o600)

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

    def test_redaction_covers_all_stored_fields_and_cli_list(self):
        secret = "sk-abcdefghijklmnopqrstuvwxyz0123456789"
        bearer = f"Bearer {secret}"
        long = "A" * 500
        ledger = self.ledger()
        ledger.record_suppression(
            author_key="@" + bearer + long,
            author_id=bearer + long,
            author_username=long + "\x00" + bearer,
            tweet_id=" tweet-" + bearer + long,
            conversation_id="conv-" + bearer + long,
            source_keyword=bearer + long,
            source_tweet_id=bearer + long,
            now=1,
        )
        conn = sqlite3.connect(ledger.db_path)
        try:
            rows = [
                conn.execute(
                    "SELECT author_key, author_id, author_username, first_tweet_id,"
                    " first_conversation_id, source_keyword, source_tweet_id"
                    " FROM optout_authors"
                ).fetchone(),
                conn.execute(
                    "SELECT tweet_id, conversation_id, author_key, author_id,"
                    " author_username, source_keyword, source_tweet_id"
                    " FROM optout_events"
                ).fetchone(),
                conn.execute(
                    "SELECT author_key, author_id, author_username, tweet_id,"
                    " conversation_id, source_keyword, detail FROM optout_audit"
                ).fetchone(),
            ]
        finally:
            conn.close()
        for row in rows:
            for value in row:
                self.assertLessEqual(len(value), 300)
                self.assertNotIn(secret, value)
                self.assertNotIn("\x00", value)
                self.assertNotIn(bearer, value)
        # Audit detail is bounded to 300, other stored identifier fields to 128.
        self.assertLessEqual(len(rows[0][0]), 128)
        self.assertLessEqual(len(rows[2][-1]), 300)

        # Operator list/CLI _sanitize_row redacts and clips even legacy/hand-edited rows.
        secret_row = sqlite3.connect(ledger.db_path)
        try:
            secret_row.execute(
                "INSERT INTO optout_authors(author_key, author_id, author_username,"
                " first_tweet_id, first_conversation_id, source_keyword,"
                " source_tweet_id, created_at) VALUES(?,?,?,?,?,?,?,?)",
                (
                    "raw-" + bearer + long,
                    "id-" + bearer + long,
                    "user\x00" + long,
                    "tweet-" + bearer,
                    "conv-" + bearer,
                    "kw-" + bearer + long,
                    "src-" + bearer + long,
                    2,
                ),
            )
            secret_row.execute(
                "INSERT INTO optout_audit(ts, action, author_key, author_id,"
                " author_username, tweet_id, conversation_id, source_keyword, detail)"
                " VALUES(?,?,?,?,?,?,?,?,?)",
                (
                    2,
                    "optout_keyword",
                    "raw-" + bearer + long,
                    "id-" + long,
                    "user\x00" + bearer,
                    "tweet-" + bearer,
                    "conv-" + bearer,
                    "kw-" + bearer,
                    "detail " + bearer + long + "\x00",
                ),
            )
            secret_row.commit()
        finally:
            secret_row.close()
        listed = ledger.list_suppressions(limit=10)
        for section in ("authors", "events", "audit"):
            for row in listed[section]:
                for key, value in row.items():
                    if not isinstance(value, str):
                        continue
                    limit = 300 if key == "detail" else 128
                    self.assertLessEqual(len(value), limit, key)
                    self.assertNotIn(secret, value, key)
                    self.assertNotIn("\x00", value, key)
                    self.assertNotIn(bearer, value, key)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = xbot_optout.main(
                [
                    "--state-dir",
                    os.path.dirname(self.db_path()),
                    "--json",
                    "list",
                    "--limit",
                    "10",
                ]
            )
        self.assertEqual(rc, 0)
        cli_text = out.getvalue()
        parsed = json.loads(cli_text)
        self.assertTrue(parsed["ok"])
        self.assertNotIn(secret, cli_text)
        self.assertNotIn("\x00", cli_text)
        out2 = io.StringIO()
        with contextlib.redirect_stdout(out2):
            rc2 = xbot_optout.main(
                [
                    "--state-dir",
                    os.path.dirname(self.db_path()),
                    "list",
                    "--limit",
                    "10",
                ]
            )
        self.assertEqual(rc2, 0)
        self.assertNotIn(secret, out2.getvalue())
        self.assertNotIn("\x00", out2.getvalue())

        # Keyword gate results redact secret-like matched phrases too.
        matched = xbot_optout.evaluate_suppression(
            text="please " + bearer,
            author_username="bob",
            author_id="7",
            tweet_id="77",
            conversation_id="77",
            profile_home=self.td,
            environ={"XBOT_OPTOUT_KEYWORDS": bearer},
        )
        self.assertTrue(matched["blocked"])
        self.assertEqual(matched["code"], "keyword")
        self.assertNotIn(secret, matched["keyword"])
        self.assertNotIn(bearer, matched["keyword"])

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
    def setUp(self):
        super().setUp()
        self._bot_env = patch.dict(
            os.environ,
            {"XBOT_USER_ID": "999", "XBOT_BOT_USERNAME": "testbot"},
            clear=False,
        )
        self._bot_env.start()

    def tearDown(self):
        self._bot_env.stop()
        super().tearDown()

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

    def _store(self):
        return xbot_store.open_store(profile_home=self.td)

    def _mention_data(self, text, user="alice", tid="10", extra_tweets=None):
        return {
            "data": [
                {
                    "id": tid,
                    "author_id": "1",
                    "conversation_id": tid,
                    "text": text,
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                }
            ],
            "includes": {
                "users": [{"id": "1", "username": user}],
                "tweets": extra_tweets or [],
            },
            "meta": {"result_count": 1},
        }

    def test_worker_collect_actionable_suppresses_before_owner_and_caps(self):
        state = self._store()
        with patch.dict(os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop"}, clear=False):
            skips = []
            with patch.object(
                xbot_worker, "owner_thread_check", side_effect=AssertionError("owner should not run")
            ):
                actionable, _ = xbot_worker.collect_actionable(
                    {
                        "allowlist": ["1"],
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
                    "allowlist": ["1"],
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

    def test_worker_collect_actionable_dry_run_and_run_once_do_not_create_ledger(self):
        store = self._store()
        cfg = {
            "allowlist": ["alice"],
            "max_run": 3,
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": True,
        }
        with patch.dict(os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop"}, clear=False):
            actionable, _ = xbot_worker.collect_actionable(
                cfg,
                store,
                self._mention_data("please stop"),
                profile_home=self.td,
            )
        self.assertEqual(actionable, [])
        self.assertFalse(os.path.exists(self.db_path()))

        with patch.dict(
            os.environ,
            {
                "XBOT_OPTOUT_KEYWORDS": "stop",
                "XBOT_ALLOWLIST": "alice",
                "XBOT_DRY_RUN": "1",
                "XBOT_USER_ID": "42",
            },
            clear=False,
        ), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            xbot_worker.xbot_xapi,
            "get_mentions",
            return_value=self._mention_data("please stop"),
        ), patch.object(
            xbot_worker, "generate_reply", side_effect=AssertionError("no draft")
        ):
            report = xbot_worker.run_once(profile_home=self.td)
        self.assertEqual(report["posted"], 0)
        self.assertGreaterEqual(report["skipped"], 1)
        self.assertFalse(os.path.exists(self.db_path()))

    def test_events_handle_event_dry_run_keyword_does_not_create_ledger(self):
        cfg = {
            "allowlist": ["alice"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": True,
            "allow_urls": False,
        }
        with patch.dict(
            os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop"}, clear=False
        ), patch.object(
            xbot_events.xbot_worker,
            "owner_thread_check",
            side_effect=AssertionError("owner should not run"),
        ), patch.object(
            xbot_events.xbot_worker,
            "generate_reply",
            side_effect=AssertionError("draft should not run"),
        ):
            result = xbot_events.handle_event(
                self._event("please stop"),
                cfg,
                store=self._store(),
                profile_home=self.td,
            )
        self.assertFalse(result["handled"])
        self.assertIs(result.get("gate_rejected"), True)
        self.assertIn("opt-out keyword matched", result["reason"])
        self.assertFalse(os.path.exists(self.db_path()))

    def test_worker_direct_text_only_ignores_parent_keyword(self):
        state = self._store()
        data = self._mention_data(
            "hello",
            extra_tweets=[{"id": "9", "author_id": "1", "text": "stop", "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}],
        )
        data["data"][0]["referenced_tweets"] = [{"type": "replied_to", "id": "9"}]
        with patch.dict(os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop"}, clear=False):
            with patch.object(xbot_worker, "owner_thread_check", return_value=(True, "")):
                actionable, _ = xbot_worker.collect_actionable(
                    {
                        "allowlist": ["1"],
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
                "XBOT_ALLOWLIST": "42",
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
            xbot_worker.xbot_xapi, "post_tweet", side_effect=AssertionError("no post")
        ):
            report = xbot_worker.run_once(profile_home=self.td)
        self.assertIs(report.get("optout_blocked"), True)
        self.assertIn("opt-out configuration error", report["errors"])
        self.assertFalse(os.path.exists(self.db_path()))

    def test_worker_run_once_suppressed_non_allowlisted_no_approval(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_OPTOUT_KEYWORDS": "stop",
                "XBOT_ALLOWLIST": "1",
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
        ) as submit:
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
                "XBOT_ALLOWLIST": "1",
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
        ):
            report = xbot_worker.run_once(profile_home=self.td)
        post.assert_not_called()
        self.assertEqual(report["posted"], 0)
        self.assertGreaterEqual(report["skipped"], 1)

    def test_worker_run_once_dry_run_rechecks_before_preview(self):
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
                "XBOT_ALLOWLIST": "1",
                "XBOT_DRY_RUN": "1",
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
        ):
            report = xbot_worker.run_once(profile_home=self.td)
        post.assert_not_called()
        self.assertEqual(report["previews"], [])
        self.assertEqual(report["posted"], 0)
        self.assertGreaterEqual(report["skipped"], 1)

    def test_worker_corrupt_ledger_fails_closed(self):
        os.makedirs(os.path.dirname(self.db_path()), exist_ok=True)
        Path(self.db_path()).write_bytes(b"garbage")
        with patch.dict(
            os.environ,
            {
                "XBOT_OPTOUT_KEYWORDS": "stop",
                "XBOT_ALLOWLIST": "1",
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
        ) as generate:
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
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                },
                "includes": {"users": [{"id": "42", "username": user}]},
            }
        }
        if parent_text:
            raw["data"]["payload"]["referenced_tweets"] = [
                {"type": "replied_to", "id": "999"}
            ]
            raw["data"]["includes"]["tweets"] = [
                {"id": "999", "author_id": "77", "text": parent_text, "entities": {"mentions": [{"id": "999", "username": "testbot"}]}}
            ]
            raw["data"]["includes"]["users"].append({"id": "77", "username": "parent"})
        return xbot_events.normalize_event(raw)

    def test_events_handle_event_config_error_and_keyword_before_approval(self):
        cfg = {
            "allowlist": ["42"],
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
                    self._event("hello"), cfg, store=self._store(), profile_home=self.td
                )
        self.assertFalse(result["handled"])
        self.assertIs(result.get("gate_rejected"), True)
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
                    store=self._store(),
                    profile_home=self.td,
                )
        self.assertFalse(result["handled"])
        self.assertIs(result.get("gate_rejected"), True)
        self.assertIn("opt-out keyword matched", result["reason"])
        submit.assert_not_called()
        self.assertTrue(self.ledger().is_author_suppressed("stranger", "42"))

    def test_events_handle_event_rechecks_before_post(self):
        cfg = {
            "allowlist": ["42"],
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
                self._event("hello"), cfg, store=self._store(), profile_home=self.td
            )
        post.assert_not_called()
        self.assertFalse(result["handled"])
        self.assertIs(result.get("gate_rejected"), True)
        self.assertIn("opted out", result["reason"])

    def test_events_handle_event_dry_run_rechecks_optout_before_preview(self):
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": True,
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
                self._event("hello"), cfg, store=self._store(), profile_home=self.td
            )
        post.assert_not_called()
        self.assertFalse(result["handled"])
        self.assertIs(result.get("gate_rejected"), True)
        self.assertIn("opted out", result["reason"])
        self.assertNotIn("text", result)

    def test_events_direct_text_only_and_approval_candidates_suppressed(self):
        cfg = {
            "allowlist": ["42"],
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
                store=self._store(),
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
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                }
            ],
            "includes": {"users": [{"id": "42", "username": "stranger"}]},
        }
        with patch.dict(os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop"}, clear=False), patch.object(
            xbot_events.xbot_worker, "owner_thread_check", side_effect=AssertionError("owner")
        ):
            candidates = xbot_events.approval_candidates(
                {"allowlist": ["42"]},
                self._store(),
                data,
                bot_username="testbot",
                profile_home=self.td,
            )
        self.assertEqual(candidates, [])
        self.assertTrue(self.ledger().is_author_suppressed("stranger", "42"))

    def test_non_actionable_event_with_keyword_does_not_suppress(self):
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": False,
            "allow_urls": False,
        }
        norm = self._event("please stop", user="stranger")
        norm["event_type"] = "post.create"
        raw_event = {
            "data": {
                "event_type": "post.create",
                "event_uuid": "evt-post-create",
                "payload": {
                    "id": "112",
                    "author_id": "42",
                    "conversation_id": "112",
                    "text": "please stop",
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                },
                "includes": {"users": [{"id": "42", "username": "stranger"}]},
            }
        }
        with patch.dict(os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop"}, clear=False):
            result = xbot_events.handle_event(
                norm, cfg, store=self._store(), profile_home=self.td
            )
            preview = json.loads(
                xbot_tools._tool_process_event(
                    tool_input={"event": raw_event}, _profile_home=self.td
                )
            )
        self.assertFalse(result["handled"])
        self.assertEqual(result["reason"], "event type not actionable")
        self.assertFalse(preview["actionable"])
        self.assertEqual(preview["reason"], "event type not actionable")
        self.assertNotIn("suppressed", preview)
        self.assertEqual(self.ledger().stats(), {"authors": 0, "events": 0, "audit": 0})

        for missing in ("tweet_id", "author_id"):
            norm_missing = self._event("please stop", user="stranger")
            raw = {
                "data": {
                    "event_type": "post.mention.create",
                    "event_uuid": "evt-missing-" + missing,
                    "payload": {
                        "id": "" if missing == "tweet_id" else "113",
                        "author_id": "" if missing == "author_id" else "42",
                        "conversation_id": "113",
                        "text": "please stop",
                        "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                    },
                    "includes": {
                        "users": [
                            {
                                "id": "42",
                                "username": "stranger",
                            }
                        ]
                    },
                }
            }
            norm_missing[missing] = ""
            expected = (
                "event has no post id"
                if missing == "tweet_id"
                else "event has no author id"
            )
            with patch.dict(
                os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop"}, clear=False
            ):
                result = xbot_events.handle_event(
                    norm_missing, cfg, store=self._store(), profile_home=self.td
                )
                preview = json.loads(
                    xbot_tools._tool_process_event(
                        tool_input={"event": raw}, _profile_home=self.td
                    )
                )
            self.assertEqual(result["reason"], expected)
            self.assertEqual(preview["reason"], expected)
            self.assertNotIn("suppressed", preview)
        self.assertEqual(self.ledger().stats(), {"authors": 0, "events": 0, "audit": 0})

    def test_events_corrupt_ledger_fails_closed(self):
        os.makedirs(os.path.dirname(self.db_path()), exist_ok=True)
        Path(self.db_path()).write_bytes(b"garbage")
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": False,
            "allow_urls": False,
        }
        data = {
            "data": [
                {
                    "id": "111",
                    "author_id": "42",
                    "conversation_id": "111",
                    "text": "please stop",
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                }
            ],
            "includes": {"users": [{"id": "42", "username": "stranger"}]},
        }
        with patch.dict(os.environ, {"XBOT_OPTOUT_KEYWORDS": "stop"}, clear=False), patch.object(
            xbot_events.xbot_worker, "owner_thread_check", side_effect=AssertionError("owner")
        ):
            result = xbot_events.handle_event(
                self._event("hello"), cfg, store=self._store(), profile_home=self.td
            )
            candidates = xbot_events.approval_candidates(
                {"allowlist": ["42"]},
                self._store(),
                data,
                profile_home=self.td,
            )
        self.assertFalse(result["handled"])
        self.assertIs(result.get("gate_rejected"), True)
        self.assertIn("opt-out ledger unavailable", result["reason"])
        self.assertEqual(candidates, [])


class OptOutApprovalOperatorToolsTest(OptOutBase):
    def _approval_env(self):
        return patch.dict(
            os.environ,
            {
                "XBOT_ALLOWLIST": "42",
                "XBOT_DRY_RUN": "0",
                "XBOT_APPROVAL_MODE": "on",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
                "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
                "XBOT_APPROVAL_CLI_UID": "",
                "XBOT_OPTOUT_KEYWORDS": "stop",
                "XBOT_USER_ID": "999",
                "XBOT_BOT_USERNAME": "testbot",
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
                tweet=_summon_tweet("111"),
                tweet_id="111",
                author_id="42",
                author_username="stranger",
                text="please STOP",
                conversation_id="111",
                trigger="poll",
                cfg={"allowlist": ["42"], "max_day": 20, "max_user_day": 1},
                profile_home=self.td,
                state=state,
            )
            self.assertFalse(res["created"])
            self.assertIn("opt-out keyword matched", res["reason"])
            self.assertTrue(self.ledger().is_author_suppressed("stranger", "42"))
            store = xbot_approval.ApprovalBroker(profile_home=self.td)
            self.assertEqual(store.list_requests(limit=10), [])
            res2 = xbot_approval.submit_reply_request(
                tweet=_summon_tweet("112"),
                tweet_id="112",
                author_id="42",
                author_username="stranger",
                text="hello",
                conversation_id="112",
                trigger="poll",
                cfg={"allowlist": ["42"], "max_day": 20, "max_user_day": 1},
                profile_home=self.td,
                state=state,
            )
            self.assertFalse(res2["created"])
            self.assertIn("opted out", res2["reason"])
        with self._approval_env(), patch.dict(
            os.environ, {"XBOT_OPTOUT_KEYWORDS": "###"}, clear=False
        ):
            res3 = xbot_approval.submit_reply_request(
                tweet=_summon_tweet("113"),
                tweet_id="113",
                author_id="43",
                author_username="other",
                text="hello",
                conversation_id="113",
                trigger="poll",
                cfg={"allowlist": ["42"], "max_day": 20, "max_user_day": 1},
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
                "XBOT_ALLOWLIST": "42",
                "XBOT_DRY_RUN": "0",
                "XBOT_APPROVAL_MODE": "on",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
                "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
                "XBOT_USER_ID": "999",
                "XBOT_BOT_USERNAME": "testbot",
            },
            clear=False,
        ):
            os.environ.pop("XBOT_OPTOUT_KEYWORDS", None)
            res = xbot_approval.submit_reply_request(
                tweet=_summon_tweet("201"),
                tweet_id="201",
                author_id="51",
                author_username="alice",
                text="hello",
                conversation_id="201",
                trigger="poll",
                cfg={"allowlist": ["42"], "max_day": 20, "max_user_day": 1},
                profile_home=self.td,
                state=state,
            )
            self.assertTrue(res["created"], res)
            self.assertFalse(os.path.exists(self.db_path()))
        os.makedirs(os.path.dirname(self.db_path()), exist_ok=True)
        Path(self.db_path()).write_bytes(b"garbage")
        with self._approval_env():
            res2 = xbot_approval.submit_reply_request(
                tweet=_summon_tweet("202"),
                tweet_id="202",
                author_id="52",
                author_username="other",
                text="hello",
                conversation_id="202",
                trigger="poll",
                cfg={"allowlist": ["42"], "max_day": 20, "max_user_day": 1},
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
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                },
                "includes": {"users": [{"id": "42", "username": "alice"}]},
            }
        }
        with patch.dict(
            os.environ,
            {
                "XBOT_OPTOUT_KEYWORDS": "stop",
                "XBOT_ALLOWLIST": "42",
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
        self.assertEqual(out["reason"], "opt-out keyword matched")
        self.assertEqual(out["optout"]["code"], "keyword")
        self.assertNotIn("stop", json.dumps(out["optout"]))
        self.assertNotIn("draft", out)

        with patch.dict(
            os.environ,
            {"XBOT_OPTOUT_KEYWORDS": "###", "XBOT_ALLOWLIST": "42"},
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
        self.assertNotIn("###", json.dumps(out2))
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
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                },
                "includes": {"users": [{"id": "42", "username": "alice"}]},
            }
        }
        with patch.dict(
            os.environ,
            {"XBOT_OPTOUT_KEYWORDS": "stop", "XBOT_ALLOWLIST": "42"},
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
        self.assertFalse(os.path.exists(os.path.dirname(self.db_path())))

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
            {"XBOT_OPTOUT_KEYWORDS": "stop", "XBOT_ALLOWLIST": "42"},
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

    def test_cli_doctor_preview_make_no_network_calls_or_credentials(self):
        import socket
        from unittest.mock import patch

        import xbot_oauth2

        ledger = self.ledger()
        ledger.record_suppression(
            author_key="alice",
            author_id="42",
            author_username="alice",
            tweet_id="10",
            conversation_id="10",
            source_keyword="stop",
        )
        raw = {
            "data": {
                "event_type": "post.mention.create",
                "event_uuid": "evt-preview-net",
                "payload": {
                    "id": "111",
                    "author_id": "55",
                    "conversation_id": "111",
                    "text": "please stop now",
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                },
                "includes": {"users": [{"id": "55", "username": "bob"}]},
            }
        }
        env = {
            "HERMES_HOME": self.td,
            "HOME": self.td,
            "XBOT_OPTOUT_KEYWORDS": "stop",
        }
        with patch.dict(os.environ, env, clear=True), patch.object(
            xbot_worker, "urlopen", side_effect=AssertionError("network call")
        ) as worker_urlopen, patch.object(
            xbot_worker.xbot_xapi, "urlopen", side_effect=AssertionError("network call")
        ) as xapi_urlopen, patch.object(
            xbot_oauth2, "urlopen", side_effect=AssertionError("network call")
        ) as oauth_urlopen, patch.object(
            socket, "create_connection", side_effect=AssertionError("network call")
        ) as create_connection, patch.object(
            xbot_worker, "generate_reply", side_effect=AssertionError("draft")
        ) as generate:
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = xbot_optout.main(
                    [
                        "--state-dir",
                        os.path.dirname(self.db_path()),
                        "--json",
                        "list",
                        "--limit",
                        "5",
                    ]
                )
            self.assertEqual(rc, 0)
            listed = json.loads(out.getvalue())
            self.assertEqual(len(listed["authors"]), 1)
            out_remove = io.StringIO()
            with contextlib.redirect_stdout(out_remove):
                rc_remove = xbot_optout.main(
                    [
                        "--state-dir",
                        os.path.dirname(self.db_path()),
                        "--json",
                        "remove",
                        "--tweet",
                        "10",
                    ]
                )
            self.assertEqual(rc_remove, 0)
            doctor = xbot_optout.doctor_summary(profile_home=self.td)
            self.assertEqual(doctor["ledger"]["authors"], 1)
            tool_doctor = json.loads(
                xbot_tools._tool_doctor(_profile_home=self.td)
            )
            self.assertFalse(tool_doctor["credentials_present"])
            preview = json.loads(
                xbot_tools._tool_process_event(
                    tool_input={"event": json.dumps(raw)},
                    _profile_home=self.td,
                )
            )
        self.assertTrue(preview["suppressed"])
        self.assertEqual(preview["reason"], "opt-out keyword matched")
        self.assertNotIn("stop", json.dumps(preview["optout"]))
        self.assertEqual(ledger.stats()["authors"], 1)
        worker_urlopen.assert_not_called()
        xapi_urlopen.assert_not_called()
        oauth_urlopen.assert_not_called()
        create_connection.assert_not_called()
        generate.assert_not_called()


if __name__ == "__main__":
    unittest.main()
