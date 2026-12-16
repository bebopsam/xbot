"""Fail-first contract tests for the profile-scoped xbot_store SQLite ledger.

These tests exercise the public store API described in issue #30's Phase 1
solution comment: one ``<state_dir>/xbot.sqlite3`` database with ordered
migrations, profile binding, legacy import/export/backup, bounded retention,
and generic lease/fencing primitives. They are offline, deterministic, and use
temporary profile directories and explicit injected clocks only.
"""
from __future__ import annotations

import calendar
import contextlib
import fcntl
import hashlib
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_approval  # noqa: E402
import xbot_operator_reply  # noqa: E402
import xbot_original  # noqa: E402
import xbot_reactions  # noqa: E402
import xbot_settings  # noqa: E402
import xbot_worker  # noqa: E402
import xbot_xapi  # noqa: E402

try:
    import xbot_store  # noqa: E402
except Exception as exc:  # pragma: no cover - fail-first before xbot_store lands
    xbot_store = None
    _STORE_IMPORT_ERROR = exc
else:
    _STORE_IMPORT_ERROR = None


T0 = calendar.timegm((2026, 12, 15, 12, 0, 0))
TODAY = "2026-12-15"
YESTERDAY = "2026-12-14"

REQUIRED_TABLES = {
    "state_kv",
    "reply_claims",
    "event_dedupe",
    "dry_run_events",
    "usage_counters",
    "cooldown_state",
    "run_usage",
    "original_state",
    "original_recent",
    "original_provenance",
    "approval_requests",
    "approval_deliveries",
    "approval_dedupe",
    "approval_audit",
    "reaction_claims",
    "reaction_optouts",
    "reaction_audit",
    "store_audit",
    "migration_imports",
    "sequences",
    "leases",
    "meta",
    "schema_migrations",
}


def _sha256(path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _base_env(profile_home: str) -> dict:
    return {
        "HERMES_HOME": profile_home,
        "XBOT_ALLOWLIST": "alice",
        "XBOT_DRY_RUN": "0",
        "XBOT_USER_ID": "999",
        "XBOT_BOT_USERNAME": "testbot",
        "XBOT_APPROVAL_MODE": "on",
        "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
        "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
        "XBOT_APPROVAL_TTL_SECONDS": "3600",
        "XBOT_APPROVAL_DISPATCH_TTL_SECONDS": "300",
        "XBOT_APPROVAL_MAX_PENDING": "20",
        "XBOT_APPROVAL_AUDIT_MAX": "50",
        "XBOT_ALLOW_OPERATOR_REPLIES": "1",
        "XBOT_OPERATOR_REPLY_COOLDOWN_SECONDS": "0",
        "XBOT_LIKE_MODE": "auto",
        "XBOT_ALLOW_LIKES": "1",
        "XBOT_LIKE_ALLOWED_AUTHORS": "alice,bob",
        "XBOT_LIKE_ALLOWED_TOPICS": "*",
        "XBOT_LIKE_MAX_PER_RUN": "10",
        "XBOT_LIKE_MAX_DAILY": "10",
        "XBOT_LIKE_MAX_PER_USER_DAY": "5",
        "XBOT_LIKE_COOLDOWN_SECONDS": "0",
        "XBOT_LIKE_UNDO_WINDOW_SECONDS": "86400",
        "XBOT_LIKE_AUDIT_MAX": "50",
        "XBOT_MAX_DAILY_REPLIES": "20",
        "XBOT_MAX_REPLIES_PER_USER_DAY": "1",
        "XBOT_MAX_REPLIES_PER_RUN": "3",
        "XBOT_MAX_ORIGINALS_DAILY": "20",
        "XBOT_MIN_ORIGINAL_INTERVAL": "3600",
    }


def _connect(db_path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    return conn


def _tables(db_path) -> set[str]:
    conn = _connect(db_path)
    try:
        return {
            str(row[0])
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
    finally:
        conn.close()


def _table_rows(db_path, table) -> list[dict]:
    conn = _connect(db_path)
    try:
        return [dict(row) for row in conn.execute(f"SELECT * FROM {table}").fetchall()]
    finally:
        conn.close()


def _table_contains(db_path, table, needle) -> bool:
    needle = str(needle)
    for row in _table_rows(db_path, table):
        for value in row.values():
            if str(value) == needle or needle in str(value):
                return True
    return False


def _db_contains_text(db_path, needle: str) -> bool:
    conn = _connect(db_path)
    try:
        names = [
            str(row[0])
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        ]
        for name in names:
            for row in conn.execute(f"SELECT * FROM {name}").fetchall():
                for value in tuple(row):
                    if str(value) == needle or needle in str(value):
                        return True
        return False
    finally:
        conn.close()


def _recursive_scalars(value):
    if isinstance(value, dict):
        for item in value.values():
            yield from _recursive_scalars(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from _recursive_scalars(item)
    else:
        yield value


def _write_legacy_state(state_dir: str, data: dict) -> str:
    os.makedirs(state_dir, mode=0o700, exist_ok=True)
    path = os.path.join(state_dir, "state.json")
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=2, sort_keys=True)
    return path


def _legacy_state_payload(now: int) -> dict:
    return {
        "since_id": "1000",
        "replied_ids": ["t1", "t2"],
        "seen_event_uuids": ["e1", "e2"],
        "claims": {
            "t3": {
                "author": "alice",
                "event_uuid": "e3",
                "send_started": True,
                "kind": "operator_reply",
                "status": "reserved",
                "counted": True,
                "day": TODAY,
                "request_id": "req-1",
                "at": now - 30,
            },
            "t4": {
                "author": "bob",
                "event_uuid": "",
                "send_started": False,
            },
        },
        "per_user_day": {"alice": 1, "bob": 1},
        "day": TODAY,
        "counts": {"replies": 2},
        "direct_replies": {"t2": {"reply_id": "r2", "at": now - 100}},
        "originals": {
            "last_post_at": now - 500,
            "day": TODAY,
            "day_count": 1,
            "recent": [{"id": "o1", "text": "legacy original", "at": now - 500}],
        },
        "unknown_secret": "SHOULD-NEVER-LEAK-0123456789",
        "unknown_private_path": "/home/private/should-not-migrate",
    }


LEGACY_APPROVAL_SCHEMA = """
CREATE TABLE requests (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL,
    status TEXT NOT NULL,
    tweet_id TEXT NOT NULL,
    event_uuid TEXT NOT NULL DEFAULT '',
    author_id TEXT NOT NULL DEFAULT '',
    author_username TEXT NOT NULL DEFAULT '',
    conversation_id TEXT NOT NULL DEFAULT '',
    trigger TEXT NOT NULL DEFAULT '',
    summary_json TEXT NOT NULL DEFAULT '{}',
    meta_json TEXT NOT NULL DEFAULT '{}',
    rubric_version TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    decided_at INTEGER,
    decided_action TEXT,
    decided_by_platform TEXT,
    decided_by_user_id TEXT,
    decided_by_chat_id TEXT,
    delivery_owner TEXT NOT NULL DEFAULT '',
    dispatch_claimed_at INTEGER,
    dispatch_owner TEXT NOT NULL DEFAULT '',
    dispatch_result TEXT NOT NULL DEFAULT '',
    error TEXT NOT NULL DEFAULT '',
    tool_gate_resolved INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE deliveries (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id TEXT NOT NULL,
    platform TEXT NOT NULL,
    chat_id TEXT NOT NULL,
    message_id TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL,
    error TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL
);
CREATE TABLE dedupe (
    kind TEXT NOT NULL,
    value TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY(kind, value)
);
CREATE TABLE audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts INTEGER NOT NULL,
    request_id TEXT NOT NULL DEFAULT '',
    action TEXT NOT NULL,
    actor_platform TEXT NOT NULL DEFAULT '',
    actor_user_id TEXT NOT NULL DEFAULT '',
    actor_chat_id TEXT NOT NULL DEFAULT '',
    detail TEXT NOT NULL DEFAULT ''
);
"""


def _write_legacy_approvals(state_dir: str, now: int) -> str:
    os.makedirs(state_dir, mode=0o700, exist_ok=True)
    path = os.path.join(state_dir, "approvals.sqlite3")
    matrix = ("matrix", "@op:s", "!room:s")
    requests_rows = [
        (
            "r_pending",
            "reply",
            "pending",
            "800",
            "legacy-evt",
            "42",
            "stranger",
            "800",
            "poll",
            json.dumps(
                {
                    "tweet_id": "800",
                    "author_username": "stranger",
                    "tweet_text": "legacy pending",
                }
            ),
            json.dumps({"approval_reason": "non_allowlisted_mention"}),
            "",
            now - 100,
            now + 3600,
            None,
            None,
            None,
            None,
            None,
            "",
            None,
            "",
            "",
            "",
            0,
        ),
        (
            "r_approved",
            "reply",
            "approved",
            "801",
            "evt801",
            "43",
            "alice",
            "801",
            "xbot_reply",
            json.dumps({"tweet_id": "801", "author_username": "alice"}),
            json.dumps({"direct_reply": True}),
            "",
            now - 200,
            now + 3600,
            now - 50,
            "approve",
            matrix[0],
            matrix[1],
            matrix[2],
            "",
            None,
            "",
            "",
            "",
            0,
        ),
        (
            "r_delivering",
            "reply",
            "delivering",
            "802",
            "evt802",
            "44",
            "bob",
            "802",
            "poll",
            "{}",
            "{}",
            "",
            now - 200,
            now + 3600,
            None,
            None,
            None,
            None,
            None,
            "old-deliverer",
            None,
            "",
            "",
            "",
            0,
        ),
        (
            "r_denied_like",
            "like",
            "denied",
            "900",
            "",
            "45",
            "alice",
            "900",
            "xbot_like",
            "{}",
            "{}",
            "v1",
            now - 300,
            now + 3600,
            now - 100,
            "deny",
            matrix[0],
            matrix[1],
            matrix[2],
            "",
            None,
            "",
            "",
            "",
            0,
        ),
        (
            "r_tool",
            "tool",
            "pending",
            "803",
            "scope-1",
            "46",
            "bob",
            "803",
            "tool_gate",
            json.dumps({"tool_name": "x_search"}),
            json.dumps({"scope_key": "scope-1"}),
            "",
            now - 90,
            now + 3600,
            None,
            None,
            None,
            None,
            None,
            "",
            None,
            "",
            "",
            "",
            0,
        ),
        (
            "r_dispatching",
            "reply",
            "dispatching",
            "804",
            "evt804",
            "47",
            "alice",
            "804",
            "poll",
            "{}",
            "{}",
            "",
            now - 300,
            now + 3600,
            now - 200,
            "approve",
            matrix[0],
            matrix[1],
            matrix[2],
            "",
            now - 100,
            "old-gw",
            "",
            "",
            0,
        ),
    ]
    conn = sqlite3.connect(path)
    try:
        conn.executescript(LEGACY_APPROVAL_SCHEMA)
        conn.executemany(
            "INSERT INTO requests(request_id,kind,status,tweet_id,event_uuid,"
            "author_id,author_username,conversation_id,trigger,summary_json,"
            "meta_json,rubric_version,created_at,expires_at,decided_at,"
            "decided_action,decided_by_platform,decided_by_user_id,"
            "decided_by_chat_id,delivery_owner,dispatch_claimed_at,"
            "dispatch_owner,dispatch_result,error,tool_gate_resolved)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            requests_rows,
        )
        conn.executemany(
            "INSERT INTO deliveries(request_id,platform,chat_id,message_id,status,error,created_at)"
            " VALUES(?,?,?,?,?,?,?)",
            [
                ("r_pending", "matrix", "!room:s", "$evt1", "sent", "", now - 90),
                ("r_approved", "matrix", "!room:s", "$evt2", "sent", "", now - 190),
                ("r_tool", "matrix", "!room:s", "$evt3", "sent", "", now - 80),
            ],
        )
        conn.executemany(
            "INSERT INTO dedupe(kind,value,created_at) VALUES(?,?,?)",
            [
                ("reply:tweet", "800", now - 100),
                ("reply:tweet", "801", now - 200),
                ("tool:scope", "803:scope-1", now - 90),
            ],
        )
        conn.executemany(
            "INSERT INTO audit(ts,request_id,action,actor_platform,actor_user_id,actor_chat_id,detail)"
            " VALUES(?,?,?,?,?,?,?)",
            [
                (now - 100, "r_pending", "created", "", "", "", "kind=reply"),
                (now - 50, "r_approved", "decided_approve", "matrix", "@op:s", "!room:s", ""),
            ],
        )
        conn.commit()
    finally:
        conn.close()
    return path


LEGACY_REACTION_SCHEMA = """
CREATE TABLE like_claims (
    tweet_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    author_id TEXT NOT NULL DEFAULT '',
    author_username TEXT NOT NULL DEFAULT '',
    day TEXT NOT NULL,
    claimed_at INTEGER NOT NULL,
    posted_at INTEGER,
    undo_deadline INTEGER,
    decision TEXT NOT NULL DEFAULT '',
    confidence REAL,
    reason_code TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL DEFAULT '',
    rubric_version TEXT NOT NULL DEFAULT '',
    rubric_sha256 TEXT NOT NULL DEFAULT '',
    error TEXT NOT NULL DEFAULT ''
);
CREATE TABLE like_optout (
    kind TEXT NOT NULL,
    value TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY(kind, value)
);
CREATE TABLE like_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts INTEGER NOT NULL,
    tweet_id TEXT NOT NULL DEFAULT '',
    action TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT '',
    actor TEXT NOT NULL DEFAULT '',
    detail TEXT NOT NULL DEFAULT ''
);
"""


def _write_legacy_reactions(state_dir: str, now: int) -> str:
    os.makedirs(state_dir, mode=0o700, exist_ok=True)
    path = os.path.join(state_dir, "reactions.sqlite3")
    sha = "a" * 64
    conn = sqlite3.connect(path)
    try:
        conn.executescript(LEGACY_REACTION_SCHEMA)
        conn.executemany(
            "INSERT INTO like_claims(tweet_id,status,author_id,author_username,day,"
            "claimed_at,posted_at,undo_deadline,decision,confidence,reason_code,"
            "reason,rubric_version,rubric_sha256,error)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [
                (
                    "501", "posted", "42", "alice", TODAY, now - 200,
                    now - 190, now + 84000, "like", 0.9, "insight",
                    "solid", "v1", sha, "",
                ),
                (
                    "502", "failed", "43", "bob", TODAY, now - 150,
                    None, None, "like", 0.8, "insight",
                    "failed one", "v1", sha, "x api boom",
                ),
                (
                    "503", "claimed", "42", "alice", TODAY, now - 100,
                    None, None, "like", 0.9, "insight",
                    "claimed one", "v1", sha, "",
                ),
            ],
        )
        conn.executemany(
            "INSERT INTO like_optout(kind,value,created_at) VALUES(?,?,?)",
            [
                ("tweet", "502", now - 120),
                ("author", "bob", now - 110),
            ],
        )
        conn.executemany(
            "INSERT INTO like_audit(ts,tweet_id,action,status,actor,detail)"
            " VALUES(?,?,?,?,?,?)",
            [
                (now - 200, "501", "posted", "posted", "", ""),
                (now - 150, "502", "failed", "failed", "", "x api boom"),
            ],
        )
        conn.commit()
    finally:
        conn.close()
    return path


def _create_legacy_fixture(state_dir: str, now: int) -> dict:
    return {
        "state.json": _write_legacy_state(state_dir, _legacy_state_payload(now)),
        "approvals.sqlite3": _write_legacy_approvals(state_dir, now),
        "reactions.sqlite3": _write_legacy_reactions(state_dir, now),
    }


def _find_manifest_json(backup_dir: Path):
    for path in sorted(backup_dir.rglob("*.json")):
        if path.name == "state.json":
            continue
        return path
    return None


class StoreTestBase(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self._saved_env = {
            key: os.environ[key]
            for key in list(os.environ)
            if key.startswith("XBOT_") or key == "HERMES_HOME"
        }
        for key in list(self._saved_env):
            os.environ.pop(key, None)
        self._env = patch.dict(os.environ, _base_env(self.td), clear=False)
        self._env.start()
        self.state_dir = os.path.join(self.td, "xbot")
        # Base fixture does not create legacy files; tests opt in explicitly.
        self.T0 = T0

    def tearDown(self):
        self._env.stop()
        for key in list(os.environ):
            if key.startswith("XBOT_") or key == "HERMES_HOME":
                os.environ.pop(key, None)
        os.environ.update(self._saved_env)
        self._td.cleanup()

    def _require_store(self):
        if xbot_store is None:
            self.fail(
                f"xbot_store.py is not implemented yet (fail-first): {_STORE_IMPORT_ERROR!r}"
            )

    def _open(self, *, now=None, **kwargs):
        self._require_store()
        stamp = T0 if now is None else int(now)
        kwargs.setdefault("profile_home", self.td)
        return xbot_store.open_store(now=lambda: stamp, **kwargs)

    def _open_state_dir(self, state_dir, *, now=None, **kwargs):
        self._require_store()
        stamp = T0 if now is None else int(now)
        kwargs["state_dir"] = str(state_dir)
        return xbot_store.open_store(now=lambda: stamp, **kwargs)

    def _db_path(self, profile_home=None, state_dir=None) -> str:
        if state_dir is not None:
            return os.path.join(str(state_dir), "xbot.sqlite3")
        base = profile_home or self.td
        return os.path.join(str(base), "xbot", "xbot.sqlite3")

    def _state_dir_for(self, profile_home) -> str:
        return os.path.join(str(profile_home), "xbot")

    def _other_profile(self):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        return td.name

    def _candidate(self, tweet_id="500"):
        return {
            "tweet_id": str(tweet_id),
            "decision": "like",
            "confidence": 0.9,
            "reason_code": "insight",
            "reason": "solid",
        }

    def _simple_rubric(self):
        import types

        return types.SimpleNamespace(version="v1", sha256="b" * 64)


class SchemaAndOpenTest(StoreTestBase):
    def test_open_creates_single_profile_db_with_schema_permissions_and_meta(self):
        state_dir = os.path.join(self.td, "subdir")
        os.makedirs(state_dir, mode=0o755)
        store = self._open_state_dir(state_dir)
        db_path = self._db_path(state_dir=state_dir)
        self.assertTrue(os.path.exists(db_path))
        self.assertEqual(os.stat(db_path).st_mode & 0o777, 0o600)
        self.assertEqual(os.stat(state_dir).st_mode & 0o777, 0o700)
        tables = _tables(db_path)
        self.assertTrue(
            REQUIRED_TABLES.issubset(tables),
            f"missing tables: {sorted(REQUIRED_TABLES - tables)}",
        )
        conn = _connect(db_path)
        try:
            journal = str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
            self.assertEqual(journal, "wal")
            migrations = [
                dict(row)
                for row in conn.execute("SELECT * FROM schema_migrations").fetchall()
            ]
            self.assertTrue(migrations)
            for row in migrations:
                self.assertIn("version", row)
                self.assertIn("name", row)
                self.assertIn("ddl_sha256", row)
                self.assertIsInstance(row["version"], int)
                self.assertTrue(str(row["name"]))
                digest = str(row["ddl_sha256"])
                self.assertEqual(len(digest), 64)
                int(digest, 16)
            request_cols = {
                str(row[1])
                for row in conn.execute("PRAGMA table_info(approval_requests)").fetchall()
            }
            self.assertTrue(
                {"dispatch_fencing_token", "version", "terminal_at"}.issubset(
                    request_cols
                )
            )
            lease_cols = {
                str(row[1])
                for row in conn.execute("PRAGMA table_info(leases)").fetchall()
            }
            self.assertTrue(
                {"profile_id", "lease_name", "owner", "fencing_token", "expires_at", "updated_at"}.issubset(
                    lease_cols
                )
            )
            meta_values = [
                value
                for row in conn.execute("SELECT * FROM meta").fetchall()
                for value in tuple(row)
            ]
            expected_key = hashlib.sha256(
                os.path.realpath(state_dir).encode("utf-8")
            ).hexdigest()
            self.assertIn(expected_key, [str(value) for value in meta_values])
        finally:
            conn.close()
        self.assertFalse(os.path.exists(os.path.join(state_dir, "approvals.sqlite3")))
        self.assertFalse(os.path.exists(os.path.join(state_dir, "reactions.sqlite3")))
        self.assertFalse(os.path.exists(os.path.join(state_dir, "state.json")))
        # Public helpers over the profile store share one database and create no legacy DBs.
        self._require_store()
        self._open()
        broker = xbot_approval.ApprovalBroker(profile_home=self.td, now=lambda: T0)
        ledger = xbot_reactions.ReactionLedger(profile_home=self.td, now=lambda: T0)
        broker.record_audit("schema_probe", now=T0)
        ledger.audit("schema_probe", now=T0)
        self.assertTrue(os.path.exists(self._db_path()))
        self.assertFalse(os.path.exists(os.path.join(self.state_dir, "approvals.sqlite3")))
        self.assertFalse(os.path.exists(os.path.join(self.state_dir, "reactions.sqlite3")))

    def test_tampered_migration_checksum_newer_schema_and_corrupt_db_fail_closed(self):
        self._require_store()
        # Tampered migration checksum.
        d1 = os.path.join(self.td, "tamper_checksum")
        self._open_state_dir(d1)
        conn = _connect(self._db_path(state_dir=d1))
        try:
            conn.execute(
                "UPDATE schema_migrations SET ddl_sha256=? WHERE version=(SELECT MIN(version) FROM schema_migrations)",
                ("0" * 64,),
            )
            conn.commit()
        finally:
            conn.close()
        with self.assertRaises(xbot_store.StoreError):
            self._open_state_dir(d1)

        # Unknown newer schema version.
        d2 = os.path.join(self.td, "newer_schema")
        self._open_state_dir(d2)
        conn = _connect(self._db_path(state_dir=d2))
        try:
            max_version = int(
                conn.execute("SELECT MAX(version) FROM schema_migrations").fetchone()[0]
            )
            conn.execute(
                "INSERT INTO schema_migrations(version,name,ddl_sha256) VALUES(?,?,?)",
                (max_version + 99, "future_migration", "f" * 64),
            )
            conn.commit()
        finally:
            conn.close()
        with self.assertRaises(xbot_store.StoreError):
            self._open_state_dir(d2)

        # Corrupt database file fails closed and is not replaced with a fresh DB.
        d3 = os.path.join(self.td, "corrupt_db")
        self._open_state_dir(d3)
        db3 = self._db_path(state_dir=d3)
        conn = _connect(db3)
        try:
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        finally:
            conn.close()
        for suffix in ("-wal", "-shm"):
            with contextlib.suppress(FileNotFoundError):
                os.remove(db3 + suffix)
        corrupt = b"this is not a sqlite database file"
        with open(db3, "wb") as fh:
            fh.write(corrupt)
        with self.assertRaises(xbot_store.StoreError):
            self._open_state_dir(d3)
        with open(db3, "rb") as fh:
            self.assertEqual(fh.read(), corrupt)

    def test_profile_key_binding_rejects_copied_db_and_accepts_symlink_alias(self):
        self._require_store()
        d1 = os.path.join(self.td, "profile_a")
        store = self._open_state_dir(d1)
        store.claim_mention(
            "100", author="alice", event_uuid="ev1",
            max_day=5, max_user_day=5, now=T0,
        )
        db1 = self._db_path(state_dir=d1)
        # A symlink alias to the same real directory keeps the same profile key.
        alias = os.path.join(self.td, "profile_a_alias")
        os.symlink(d1, alias)
        self._open_state_dir(alias)

        # Copying the database to a different real directory must refuse to open.
        d2 = os.path.join(self.td, "profile_b")
        os.makedirs(d2, mode=0o700)
        conn = sqlite3.connect(db1)
        dest = sqlite3.connect(self._db_path(state_dir=d2))
        try:
            conn.execute("PRAGMA wal_checkpoint(FULL)")
            conn.backup(dest)
            dest.commit()
        finally:
            dest.close()
            conn.close()
        with self.assertRaises(xbot_store.StoreError):
            self._open_state_dir(d2)

    def test_status_verify_are_redacted_and_bounded(self):
        payload = _legacy_state_payload(T0)
        marker = "SHOULD-NEVER-LEAK-STATUS-987654321"
        payload["unknown_secret"] = marker
        _write_legacy_state(self.state_dir, payload)
        store = self._open()
        store.claim_mention(
            "100", author="alice", event_uuid="ev1",
            max_day=5, max_user_day=5, now=T0,
        )
        status = store.status()
        verify = store.verify()
        self.assertIsInstance(status, dict)
        self.assertIsInstance(verify, dict)
        self.assertIs(verify.get("ok"), True)
        self.assertEqual(verify.get("errors"), [])
        blob = json.dumps(status, default=str) + json.dumps(verify, default=str)
        self.assertNotIn(marker, blob)
        self.assertNotIn("SHOULD-NEVER-LEAK", blob)


class LeaseCoreTest(StoreTestBase):
    def test_lease_lifecycle_fencing_renewal_release_and_stale_owner_failures(self):
        store = self._open()
        self.assertFalse(store.lease_valid("absent", "owner-a", 1, now=T0))
        self.assertIsNone(store.renew_lease("absent", "owner-a", 1, 30, now=T0))
        self.assertFalse(store.release_lease("absent", "owner-a", 1, now=T0))
        # Acquire absent lease.
        lease1 = store.acquire_lease("stream", "owner-a", 30, now=T0)
        self.assertIsNotNone(lease1)
        self.assertIsInstance(lease1, xbot_store.Lease)
        self.assertEqual(lease1.lease_name, "stream")
        self.assertEqual(lease1.owner, "owner-a")
        self.assertEqual(lease1.expires_at, T0 + 30)
        self.assertGreaterEqual(lease1.fencing_token, 1)
        self.assertTrue(
            store.lease_valid("stream", "owner-a", lease1.fencing_token, now=T0)
        )
        self.assertFalse(
            store.lease_valid("stream", "owner-a", lease1.fencing_token, now=T0 + 30)
        )
        # Active lease cannot be acquired by another or same owner.
        self.assertIsNone(store.acquire_lease("stream", "owner-b", 30, now=T0 + 1))
        self.assertIsNone(store.acquire_lease("stream", "owner-a", 30, now=T0 + 1))
        # Renew CAS requires owner + fencing token.
        renewed = store.renew_lease(
            "stream", "owner-a", lease1.fencing_token, 30, now=T0 + 10
        )
        self.assertIsNotNone(renewed)
        self.assertEqual(renewed.expires_at, T0 + 40)
        self.assertEqual(renewed.fencing_token, lease1.fencing_token)
        self.assertIsNone(
            store.renew_lease("stream", "owner-a", lease1.fencing_token + 77, 30, now=T0 + 10)
        )
        self.assertIsNone(
            store.renew_lease("stream", "owner-b", lease1.fencing_token, 30, now=T0 + 10)
        )
        self.assertTrue(
            store.lease_valid("stream", "owner-a", lease1.fencing_token, now=T0 + 39)
        )
        # Expired lease can be taken over with a strictly greater fencing token.
        self.assertFalse(
            store.lease_valid("stream", "owner-a", lease1.fencing_token, now=T0 + 40)
        )
        lease2 = store.acquire_lease("stream", "owner-b", 30, now=T0 + 40)
        self.assertIsNotNone(lease2)
        self.assertGreater(lease2.fencing_token, lease1.fencing_token)
        self.assertEqual(lease2.owner, "owner-b")
        # Stale owner/token mutations fail closed.
        self.assertFalse(
            store.lease_valid("stream", "owner-a", lease1.fencing_token, now=T0 + 41)
        )
        self.assertIsNone(
            store.renew_lease("stream", "owner-a", lease1.fencing_token, 30, now=T0 + 41)
        )
        self.assertFalse(
            store.release_lease("stream", "owner-a", lease1.fencing_token, now=T0 + 41)
        )
        self.assertFalse(
            store.release_lease("stream", "owner-a", lease2.fencing_token, now=T0 + 41)
        )
        self.assertTrue(
            store.release_lease("stream", "owner-b", lease2.fencing_token, now=T0 + 42)
        )
        self.assertFalse(
            store.release_lease("stream", "owner-b", lease2.fencing_token, now=T0 + 42)
        )
        lease3 = store.acquire_lease("stream", "owner-c", 30, now=T0 + 43)
        self.assertIsNotNone(lease3)
        self.assertGreater(lease3.fencing_token, lease2.fencing_token)

    def test_non_positive_lease_ttl_is_rejected(self):
        store = self._open()
        for ttl in (0, -1, -30):
            self.assertIsNone(
                store.acquire_lease("ttl", "owner-a", ttl, now=T0)
            )
        lease = store.acquire_lease("ttl", "owner-a", 30, now=T0)
        self.assertIsNotNone(lease)
        self.assertIsNone(
            store.renew_lease("ttl", "owner-a", lease.fencing_token, 0, now=T0)
        )
        self.assertIsNone(
            store.renew_lease("ttl", "owner-a", lease.fencing_token, -5, now=T0)
        )
        self.assertTrue(
            store.lease_valid("ttl", "owner-a", lease.fencing_token, now=T0)
        )


class CoreReplyApiTest(StoreTestBase):
    def test_claim_mention_ensure_send_record_release_and_reason_precedence(self):
        store = self._open()
        first = store.claim_mention(
            "100", author="alice", event_uuid="ev1",
            max_day=2, max_user_day=1, now=T0,
        )
        self.assertIsInstance(first, xbot_store.ClaimResult)
        self.assertTrue(first.ok)
        self.assertFalse(
            store.claim_mention(
                "100", author="alice", event_uuid="ev2",
                max_day=2, max_user_day=1, now=T0,
            ).ok
        )
        self.assertFalse(
            store.claim_mention(
                "101", author="bob", event_uuid="ev1",
                max_day=2, max_user_day=1, now=T0,
            ).ok
        )
        self.assertTrue(
            store.claim_mention(
                "102", author="bob", event_uuid="ev2",
                max_day=2, max_user_day=1, now=T0,
            ).ok
        )
        at_cap = store.claim_mention(
            "103", author="carol", event_uuid="ev3",
            max_day=2, max_user_day=1, now=T0,
        )
        self.assertFalse(at_cap.ok)
        # Releasing removes the claim and frees the count and event UUID.
        store.release_claim("100", event_uuid="ev1", now=T0)
        self.assertTrue(
            store.claim_mention(
                "103", author="carol", event_uuid="ev3",
                max_day=2, max_user_day=1, now=T0,
            ).ok
        )
        # ensure_send_claim adopts mention claims once and fails closed after attempt/reply.
        ok, reason = store.ensure_send_claim(
            "200", author="alice", max_day=10, max_user_day=10, now=T0
        )
        self.assertEqual((ok, reason), (True, ""))
        ok, reason = store.ensure_send_claim(
            "200", author="alice", max_day=10, max_user_day=10, now=T0
        )
        self.assertEqual((ok, reason), (False, "reply already in progress or attempted"))
        store.record_reply("200", author="alice", reply_id="reply-200", now=T0)
        ok, reason = store.ensure_send_claim(
            "200", author="alice", max_day=10, max_user_day=10, now=T0
        )
        self.assertEqual((ok, reason), (False, "already replied to this mention"))
        # A direct/operator reply claim is foreign to mention send-claim adoption.
        op_reason = store.claim_operator_reply(
            "201", author="alice", request_id="req-201",
            max_day=10, max_user_day=10, cooldown_seconds=0, now=T0,
        )
        self.assertEqual(op_reason, "")
        ok, reason = store.ensure_send_claim(
            "201", author="alice", max_day=10, max_user_day=10, now=T0
        )
        self.assertEqual((ok, reason), (False, "reply claimed by another path"))
        # Explicit daily and per-user caps on fresh profiles.
        daily_profile = self._other_profile()
        daily_store = self._open(profile_home=daily_profile)
        ok, reason = daily_store.ensure_send_claim(
            "300", author="alice", max_day=1, max_user_day=10, now=T0
        )
        self.assertEqual((ok, reason), (True, ""))
        ok, reason = daily_store.ensure_send_claim(
            "301", author="bob", max_day=1, max_user_day=10, now=T0
        )
        self.assertEqual((ok, reason), (False, "daily reply cap reached"))
        user_profile = self._other_profile()
        user_store = self._open(profile_home=user_profile)
        ok, reason = user_store.ensure_send_claim(
            "302", author="dave", max_day=10, max_user_day=1, now=T0
        )
        self.assertEqual((ok, reason), (True, ""))
        ok, reason = user_store.ensure_send_claim(
            "303", author="dave", max_day=10, max_user_day=1, now=T0
        )
        self.assertEqual((ok, reason), (False, "per-user daily cap reached"))

    def test_release_claim_refuses_terminal_and_post_attempt_claims(self):
        store = self._open()
        db_path = self._db_path()
        self.assertTrue(
            store.claim_mention(
                "rel-1",
                author="alice",
                event_uuid="ev-rel",
                max_day=50,
                max_user_day=50,
                now=T0,
            ).ok
        )
        self.assertTrue(
            store.record_reply("rel-1", author="alice", reply_id="id-rel", now=T0)["ok"]
        )
        self.assertEqual(
            store.claim_operator_reply(
                "dir-1",
                author="alice",
                request_id="req-dir",
                max_day=50,
                max_user_day=50,
                cooldown_seconds=0,
                now=T0,
            ),
            "",
        )
        self.assertTrue(
            store.complete_operator_reply(
                "dir-1", author="alice", reply_id="id-dir", now=T0
            )["ok"]
        )
        self.assertTrue(
            store.claim_mention(
                "fail-1",
                author="bob",
                event_uuid="ev-fail",
                max_day=50,
                max_user_day=50,
                now=T0,
            ).ok
        )
        self.assertTrue(store.fail_operator_reply("fail-1", now=T0))
        self.assertTrue(
            store.claim_mention(
                "send-1",
                author="carol",
                event_uuid="ev-send",
                max_day=50,
                max_user_day=50,
                now=T0,
            ).ok
        )
        ok, reason = store.ensure_send_claim(
            "send-1", author="carol", max_day=50, max_user_day=50, now=T0
        )
        self.assertEqual((ok, reason), (True, ""))

        def snapshot():
            usage = sorted(
                (
                    str(row["scope"]),
                    str(row["day"]),
                    str(row["subject"]),
                    int(row["count"]),
                )
                for row in _table_rows(db_path, "usage_counters")
            )
            events = sorted(
                str(row["event_uuid"])
                for row in _table_rows(db_path, "event_dedupe")
            )
            claims = {
                str(row["tweet_id"]): (
                    str(row["status"]),
                    int(row["counted"]),
                    int(row["send_started"]),
                )
                for row in _table_rows(db_path, "reply_claims")
            }
            return usage, events, claims

        before = snapshot()
        usage, events, claims = before
        usage_map = {(scope, subject): count for scope, _day, subject, count in usage}
        self.assertEqual(usage_map.get(("reply", "")), 3)
        self.assertEqual(usage_map.get(("reply", "alice")), 2)
        self.assertEqual(usage_map.get(("reply", "bob")), 0)
        self.assertEqual(usage_map.get(("reply", "carol")), 1)
        self.assertEqual(events, ["ev-fail", "ev-rel", "ev-send"])
        for tid, event_uuid in (
            ("rel-1", "ev-rel"),
            ("dir-1", ""),
            ("fail-1", "ev-fail"),
            ("send-1", "ev-send"),
        ):
            self.assertFalse(
                store.release_claim(tid, event_uuid=event_uuid, now=T0),
                f"{tid} release must fail closed",
            )
        self.assertEqual(snapshot(), before)
        self.assertEqual(claims["rel-1"][0], "replied")
        self.assertEqual(claims["dir-1"][0], "replied")
        self.assertEqual(claims["fail-1"][0], "failed")
        self.assertEqual(claims["send-1"][2], 1)

    def test_record_reply_is_idempotent(self):
        store = self._open()
        store.record_reply("r1", author="alice", reply_id="id1", now=T0)
        store.record_reply("r1", author="alice", reply_id="id1", now=T0)
        ok, reason = store.ensure_send_claim(
            "r1", author="alice", max_day=10, max_user_day=10, now=T0
        )
        self.assertEqual((ok, reason), (False, "already replied to this mention"))
        # Counted once: a second tweet fits under max_day=2 but a third does not.
        self.assertTrue(
            store.claim_mention(
                "r2", author="bob", event_uuid="e-r2",
                max_day=2, max_user_day=10, now=T0,
            ).ok
        )
        self.assertFalse(
            store.claim_mention(
                "r3", author="bob", event_uuid="e-r3",
                max_day=2, max_user_day=10, now=T0,
            ).ok
        )

    def test_claim_operator_reply_same_tweet_and_daily_cap(self):
        store = self._open()
        self.assertEqual(
            store.claim_operator_reply(
                "400", author="alice", request_id="req-a",
                max_day=1, max_user_day=5, cooldown_seconds=0, now=T0,
            ),
            "",
        )
        self.assertEqual(
            store.claim_operator_reply(
                "400", author="alice", request_id="req-b",
                max_day=1, max_user_day=5, cooldown_seconds=0, now=T0,
            ),
            "already_claimed",
        )
        self.assertEqual(
            store.claim_operator_reply(
                "401", author="alice", request_id="req-c",
                max_day=1, max_user_day=5, cooldown_seconds=0, now=T0,
            ),
            "daily_reply_cap",
        )

    def test_dry_run_never_claims_counts_or_creates_requests(self):
        self._open()
        tweet = (
            {
                "id": "100",
                "author_id": "alice-id",
                "conversation_id": "100",
                "text": "my operator tweet",
            },
            "alice",
            {},
        )
        with patch.dict(os.environ, {"XBOT_DRY_RUN": "1"}), patch(
            "xbot_worker._fetch_tweet", return_value=tweet
        ), patch.object(xbot_xapi, "post_tweet") as post:
            result = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "100", "text": "exact reply"},
                profile_home=self.td,
                now=T0,
            )
            original = xbot_original.post_original(
                "A quiet morning in the garden.",
                cfg={
                    "dry_run": True,
                    "allow_originals": True,
                    "originals_daily": 20,
                    "original_min_interval": 0,
                },
                profile_home=self.td,
                now=T0,
            )
        self.assertEqual(result["status"], "dry_run", result)
        self.assertTrue(original["dry_run"], original)
        post.assert_not_called()
        db_path = self._db_path()
        self.assertEqual(_table_rows(db_path, "reply_claims"), [])
        self.assertEqual(_table_rows(db_path, "approval_requests"), [])
        self.assertEqual(_table_rows(db_path, "original_state"), [])
        self.assertEqual(_table_rows(db_path, "original_recent"), [])
        self.assertEqual(_table_rows(db_path, "usage_counters"), [])


class CoreReplyEdgeTest(StoreTestBase):
    def test_release_claim_uses_stored_claim_day_across_utc_midnight(self):
        late = calendar.timegm((2026, 12, 15, 23, 59, 50))
        next_day = late + 20
        store = self._open(now=late)
        claimed = store.claim_mention(
            "mid-1",
            author="alice",
            event_uuid="ev-mid-1",
            max_day=1,
            max_user_day=1,
            now=late,
        )
        self.assertTrue(claimed.ok, claimed)
        self.assertTrue(store.release_claim("mid-1", now=next_day))
        # Releasing the prior day's claim must not alter the new day's counters.
        usage = _table_rows(self._db_path(), "usage_counters")
        by_day = {
            (row["scope"], row["day"], row["subject"]): int(row["count"])
            for row in usage
        }
        self.assertEqual(by_day.get(("reply", TODAY, "")), 0)
        self.assertEqual(by_day.get(("reply", TODAY, "alice")), 0)
        self.assertNotIn(("reply", "2026-12-16", ""), by_day)
        self.assertNotIn(("reply", "2026-12-16", "alice"), by_day)
        next_claim = store.claim_mention(
            "mid-2",
            author="alice",
            event_uuid="ev-mid-2",
            max_day=1,
            max_user_day=1,
            now=next_day,
        )
        self.assertTrue(next_claim.ok, next_claim)


class LegacyMigrationTest(StoreTestBase):
    def test_first_open_backs_up_and_imports_state_approvals_reactions_parity(self):
        legacy = _create_legacy_fixture(self.state_dir, T0)
        before = {name: _sha256(path) for name, path in legacy.items()}
        store = self._open()
        db_path = self._db_path()
        self.assertTrue(os.path.exists(db_path))
        self.assertFalse(os.path.exists(os.path.join(self.state_dir, "approvals.sqlite3.new")))
        # Legacy files stay untouched and runtime uses the single shared DB.
        self.assertEqual(
            {name: _sha256(path) for name, path in legacy.items()}, before
        )
        self._require_store()
        broker = xbot_approval.ApprovalBroker(profile_home=self.td, now=lambda: T0)
        ledger = xbot_reactions.ReactionLedger(profile_home=self.td, now=lambda: T0)

        # Backup directory with manifest hashes/counts and copied sources.
        backup_dirs = [
            Path(self.state_dir, name)
            for name in os.listdir(self.state_dir)
            if name.startswith("migration-backup-")
        ]
        self.assertEqual(len(backup_dirs), 1)
        backup_dir = backup_dirs[0]
        manifest_path = _find_manifest_json(backup_dir)
        self.assertIsNotNone(manifest_path, list(backup_dir.iterdir()))
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest_text = json.dumps(manifest, sort_keys=True)
        scalars = list(_recursive_scalars(manifest))
        for digest in before.values():
            self.assertIn(digest, manifest_text)
        backup_hashes = {
            _sha256(path) for path in backup_dir.rglob("*") if path.is_file()
        }
        for digest in before.values():
            self.assertIn(digest, backup_hashes)
        counts_present = any(
            (isinstance(item, int) and not isinstance(item, bool))
            or (isinstance(item, str) and item.isdigit())
            for item in scalars
        )
        self.assertTrue(counts_present, "manifest must include row/source counts")
        self.assertNotIn("SHOULD-NEVER-LEAK-0123456789", manifest_text)

        # State import parity: since_id, event dedupe, claims, direct replies, counters.
        self.assertTrue(_table_contains(db_path, "state_kv", "1000"))
        self.assertTrue(_table_contains(db_path, "event_dedupe", "e1"))
        self.assertTrue(_table_contains(db_path, "event_dedupe", "e2"))
        self.assertTrue(_table_contains(db_path, "reply_claims", "t3"))
        self.assertTrue(_table_contains(db_path, "reply_claims", "t4"))
        claim_row = next(
            row for row in _table_rows(db_path, "reply_claims")
            if "t3" in row.values()
        )
        self.assertIn("operator_reply", claim_row.values())
        self.assertIn("alice", claim_row.values())
        self.assertIn("req-1", claim_row.values())
        t2_rows = [
            row for row in _table_rows(db_path, "reply_claims")
            if "t2" in row.values()
        ]
        self.assertTrue(t2_rows)
        self.assertTrue(
            any("r2" in str(value) for row in t2_rows for value in row.values())
        )
        self.assertFalse(_db_contains_text(db_path, "SHOULD-NEVER-LEAK-0123456789"))
        self.assertFalse(_db_contains_text(db_path, "/home/private/should-not-migrate"))
        # Behavior parity for imported claim/counter/event state.
        self.assertFalse(
            store.claim_mention(
                "t3", author="alice", event_uuid="new-evt",
                max_day=10, max_user_day=10, now=T0,
            ).ok
        )
        self.assertFalse(
            store.claim_mention(
                "new-tweet", author="carol", event_uuid="e1",
                max_day=10, max_user_day=10, now=T0,
            ).ok
        )
        ok, reason = store.ensure_send_claim(
            "t1", author="alice", max_day=10, max_user_day=10, now=T0
        )
        self.assertEqual((ok, reason), (False, "already replied to this mention"))
        ok, reason = store.ensure_send_claim(
            "t2", author="alice", max_day=10, max_user_day=10, now=T0
        )
        self.assertEqual((ok, reason), (False, "already replied to this mention"))
        ok, reason = store.ensure_send_claim(
            "t3", author="alice", max_day=10, max_user_day=10, now=T0
        )
        self.assertEqual((ok, reason), (False, "reply claimed by another path"))
        # Imported counters: 2 replies today, alice=1.
        self.assertFalse(
            store.claim_mention(
                "counter-cap", author="carol", event_uuid="e-cap",
                max_day=2, max_user_day=5, now=T0,
            ).ok
        )
        self.assertTrue(
            store.claim_mention(
                "counter-ok", author="carol", event_uuid="e-ok",
                max_day=3, max_user_day=5, now=T0,
            ).ok
        )
        # Imported original recent/day state is present.
        self.assertTrue(_table_contains(db_path, "original_recent", "legacy original"))

        # Approval import parity: rows, deliveries, dedupe, statuses, tool gate.
        self.assertEqual(len(broker.list_requests()), 6)
        pending = broker.get_request("r_pending")
        self.assertEqual(pending["status"], "pending")
        self.assertEqual(pending["summary"]["tweet_text"], "legacy pending")
        self.assertEqual(
            pending["deliveries"][0]["message_id"], "$evt1"
        )
        self.assertEqual(
            broker.find_request_by_delivery("matrix", "!room:s", "$evt1")["request_id"],
            "r_pending",
        )
        approved = broker.get_request("r_approved")
        self.assertEqual(approved["status"], "approved")
        self.assertEqual(approved["decided_action"], "approve")
        self.assertEqual(approved["deliveries"][0]["message_id"], "$evt2")
        self.assertTrue(broker.has_denied_like("900"))
        self.assertEqual(
            [item["request_id"] for item in broker.list_open_tool_requests()],
            ["r_tool"],
        )
        self.assertTrue(broker.mark_tool_gate_resolved("r_tool", now=T0))
        duplicate = broker.create_request(
            "reply", "800", author_username="stranger", now=T0
        )
        self.assertFalse(duplicate["created"])
        self.assertEqual(duplicate["reason"], "duplicate")
        # Delivery binding was imported and allows an exact one-shot decision.
        actor = {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"}
        decided = broker.decide(
            "r_pending", "approve", actor,
            expected_delivery={
                "platform": "matrix",
                "chat_id": "!room:s",
                "message_id": "$evt1",
            },
            now=T0,
        )
        self.assertTrue(decided["ok"])
        self.assertEqual(decided["status"], "approved")
        # Crash recovery requeues interrupted pre-decision delivery for retry and
        # marks interrupted dispatch terminal (never replayed).
        recovered = broker.recover_startup("new-owner", now=T0)
        self.assertEqual(broker.get_request("r_delivering")["status"], "pending_delivery")
        self.assertIn("interrupted", broker.get_request("r_delivering")["error"])
        self.assertEqual(broker.get_request("r_dispatching")["status"], "dispatch_failed")
        self.assertGreaterEqual(recovered["interrupted_delivery"], 1)
        self.assertGreaterEqual(recovered["interrupted_dispatch"], 1)
        self.assertIsNone(broker.claim_dispatch("r_dispatching", "new-owner", now=T0))

        # Reaction import parity: claims, optouts, stats, audit and fail-closed gates.
        posted = ledger.get_claim("501")
        self.assertEqual(posted["status"], "posted")
        self.assertEqual(posted["author_username"], "alice")
        self.assertAlmostEqual(float(posted["confidence"]), 0.9)
        self.assertEqual(ledger.get_claim("502")["status"], "failed")
        self.assertEqual(ledger.get_claim("503")["status"], "claimed")
        self.assertTrue(ledger.optout_tweet("502"))
        self.assertTrue(ledger.optout_author("@Bob"))
        stats = ledger.daily_stats(TODAY, "alice")
        self.assertEqual(stats["global"], 3)
        self.assertEqual(stats["per_user"], 2)
        self.assertEqual(stats["last_claimed_at"], T0 - 100)
        config = xbot_settings.PluginConfig(profile_home=self.td)
        ledger_claim = ledger.claim_like(
            self._candidate("501"), "501", "42", "alice",
            tweet_text="already posted", config=config,
            rubric=self._simple_rubric(), now=T0,
        )
        self.assertFalse(ledger_claim["claimed"])
        self.assertIn(
            ledger_claim["reason"],
            ("already_processed", "already_liked", "opted_out"),
        )
        opted = ledger.claim_like(
            self._candidate("999"), "999", "43", "bob",
            tweet_text="opted out author", config=config,
            rubric=self._simple_rubric(), now=T0,
        )
        self.assertFalse(opted["claimed"])
        self.assertEqual(opted["reason"], "opted_out")
        self.assertTrue(_table_rows(db_path, "approval_audit"))
        self.assertGreaterEqual(len(_table_rows(db_path, "reaction_audit")), 2)
        self.assertGreaterEqual(len(_table_rows(db_path, "migration_imports")), 3)

    def test_stale_day_counters_roll_over_but_tail_windows_preserve_recent(self):
        payload = _legacy_state_payload(T0)
        payload["day"] = YESTERDAY
        payload["counts"] = {"replies": 9}
        payload["per_user_day"] = {"alice": 9}
        payload["originals"] = {
            "last_post_at": T0 - 100000,
            "day": YESTERDAY,
            "day_count": 7,
            "recent": [
                {"id": f"o{index}", "text": f"old original {index}", "at": T0 - 1000 - index}
                for index in range(60)
            ],
        }
        _write_legacy_state(self.state_dir, payload)
        store = self._open()
        db_path = self._db_path()
        # Stale-day reply counters do not leak into today; recent tail is bounded to 50.
        self.assertTrue(
            store.claim_mention(
                "new-day-1", author="alice", event_uuid="nd1",
                max_day=1, max_user_day=1, now=T0,
            ).ok
        )
        self.assertFalse(
            store.claim_mention(
                "new-day-2", author="bob", event_uuid="nd2",
                max_day=1, max_user_day=1, now=T0,
            ).ok
        )
        recent_rows = _table_rows(db_path, "original_recent")
        self.assertLessEqual(len(recent_rows), 50)
        self.assertTrue(_table_contains(db_path, "original_recent", "old original 59"))
        self.assertFalse(_table_contains(db_path, "original_recent", "old original 0"))
        # Stale original day counter resets for today.
        original_rows = _table_contains(db_path, "original_state", TODAY)
        self.assertTrue(original_rows)

    def test_import_tail_windows_bound_replied_ids_events_and_original_recent(self):
        payload = _legacy_state_payload(T0)
        payload["replied_ids"] = [f"rid-{index}" for index in range(5005)]
        payload["seen_event_uuids"] = [f"evt-{index}" for index in range(5005)]
        payload["originals"]["recent"] = [
            {"id": f"orig-{index}", "text": f"text-{index}", "at": T0 - index}
            for index in range(55)
        ]
        _write_legacy_state(self.state_dir, payload)
        self._open()
        db_path = self._db_path()
        event_rows = _table_rows(db_path, "event_dedupe")
        self.assertLessEqual(len(event_rows), 5000)
        self.assertTrue(_table_contains(db_path, "event_dedupe", "evt-5004"))
        self.assertFalse(_table_contains(db_path, "event_dedupe", "evt-0"))
        recent_rows = _table_rows(db_path, "original_recent")
        self.assertLessEqual(len(recent_rows), 50)
        self.assertTrue(_table_contains(db_path, "original_recent", "text-54"))
        self.assertFalse(_table_contains(db_path, "original_recent", "text-0"))

    def test_rerun_skips_same_hash_and_later_legacy_mutation_fails_closed(self):
        legacy = _create_legacy_fixture(self.state_dir, T0)
        self._open()
        backup_count = len(
            [n for n in os.listdir(self.state_dir) if n.startswith("migration-backup-")]
        )
        request_rows_first = len(_table_rows(self._db_path(), "approval_requests"))
        self._open()
        backup_count_after = len(
            [n for n in os.listdir(self.state_dir) if n.startswith("migration-backup-")]
        )
        self.assertEqual(backup_count, backup_count_after)
        self.assertEqual(
            len(_table_rows(self._db_path(), "approval_requests")),
            request_rows_first,
        )
        imports = _table_rows(self._db_path(), "migration_imports")
        self.assertGreaterEqual(len(imports), 3)
        # Mutating legacy state after import fails closed.
        state_path = legacy["state.json"]
        original_bytes = Path(state_path).read_bytes()
        mutated = json.loads(original_bytes.decode("utf-8"))
        mutated["since_id"] = "2000"
        Path(state_path).write_text(json.dumps(mutated), encoding="utf-8")
        with self.assertRaises(xbot_store.StoreError):
            self._open()
        Path(state_path).write_bytes(original_bytes)
        # Mutating legacy approvals after import also fails closed.
        approvals_path = legacy["approvals.sqlite3"]
        approvals_bytes = Path(approvals_path).read_bytes()
        conn = sqlite3.connect(approvals_path)
        try:
            conn.execute(
                "INSERT INTO audit(ts,request_id,action,detail) VALUES(0,'xor','mutated','')"
            )
            conn.commit()
        finally:
            conn.close()
        with self.assertRaises(xbot_store.StoreError):
            self._open()
        Path(approvals_path).write_bytes(approvals_bytes)
        # Restored sources still open cleanly.
        self._open()

    def test_late_unrecorded_source_after_empty_legacy_import_fails_closed(self):
        _write_legacy_state(self.state_dir, {})
        self._open()
        imports = _table_rows(self._db_path(), "migration_imports")
        self.assertTrue(any(row["source"] == "state.json" for row in imports))
        reactions_path = os.path.join(self.state_dir, "reactions.sqlite3")
        conn = sqlite3.connect(reactions_path)
        try:
            conn.executescript(LEGACY_REACTION_SCHEMA)
            conn.commit()
        finally:
            conn.close()
        with self.assertRaises(xbot_store.StoreError):
            self._open()

    def test_legacy_reaction_import_bounds_optouts_and_preserves_active_claims(self):
        os.makedirs(self.state_dir, mode=0o700, exist_ok=True)
        reactions_path = os.path.join(self.state_dir, "reactions.sqlite3")
        conn = sqlite3.connect(reactions_path)
        try:
            conn.executescript(LEGACY_REACTION_SCHEMA)
            conn.execute(
                "INSERT INTO like_claims(tweet_id,status,author_id,author_username,"
                "day,claimed_at,decision,confidence,reason_code,reason,rubric_version,"
                "rubric_sha256,error) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    "active-old", "claimed", "42", "alice", TODAY, 1,
                    "like", 0.9, "insight", "active", "v1", "a" * 64, "",
                ),
            )
            for index in range(1, 6):
                conn.execute(
                    "INSERT INTO like_claims(tweet_id,status,author_id,author_username,"
                    "day,claimed_at,posted_at,decision,confidence,reason_code,reason,"
                    "rubric_version,rubric_sha256,error)"
                    " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        f"posted-{index}", "posted", "42", "alice", TODAY,
                        10 * index, 10 * index, "like", 0.9, "insight",
                        "posted", "v1", "a" * 64, "",
                    ),
                )
            for index in range(1, 5):
                conn.execute(
                    "INSERT INTO like_optout(kind,value,created_at) VALUES(?,?,?)",
                    ("tweet", f"opt-{index}", 100 + index),
                )
            conn.commit()
        finally:
            conn.close()
        with patch.object(xbot_store, "MAX_REACTION_CLAIMS", 3), patch.object(
            xbot_store, "MAX_REACTION_OPTOUTS", 2
        ):
            self._open()
        claims = _table_rows(self._db_path(), "reaction_claims")
        claim_ids = {str(row["tweet_id"]) for row in claims}
        self.assertIn("active-old", claim_ids)
        self.assertEqual(len(claims), 4, claims)
        self.assertNotIn("posted-1", claim_ids)
        self.assertNotIn("posted-2", claim_ids)
        optouts = _table_rows(self._db_path(), "reaction_optouts")
        self.assertEqual(len(optouts), 2, optouts)
        self.assertEqual(
            {str(row["value"]) for row in optouts}, {"opt-3", "opt-4"}
        )

    def test_corrupt_or_ambiguous_legacy_import_fails_closed_without_partial_import(self):
        self._require_store()
        # Corrupt legacy reaction DB rolls back import and leaves legacy bytes untouched.
        state_path = _write_legacy_state(self.state_dir, _legacy_state_payload(T0))
        approvals_path = _write_legacy_approvals(self.state_dir, T0)
        reactions_path = os.path.join(self.state_dir, "reactions.sqlite3")
        with open(reactions_path, "wb") as fh:
            fh.write(b"corrupt legacy sqlite bytes")
        before = {
            path: _sha256(path) for path in (state_path, approvals_path, reactions_path)
        }
        with self.assertRaises(xbot_store.StoreError):
            self._open()
        self.assertEqual(
            {path: _sha256(path) for path in before}, before
        )
        # Replace with a valid legacy reaction DB; a fresh open imports cleanly.
        os.remove(reactions_path)
        _write_legacy_reactions(self.state_dir, T0)
        store = self._open()
        self.assertTrue(_table_rows(self._db_path(), "approval_requests"))
        self.assertTrue(_table_rows(self._db_path(), "reaction_claims"))
        self.assertTrue(
            store.claim_mention(
                "after-corrupt", author="alice", event_uuid="after",
                max_day=5, max_user_day=5, now=T0,
            ).ok
        )

        # Ambiguous legacy approvals schema fails closed.
        other = tempfile.TemporaryDirectory()
        self.addCleanup(other.cleanup)
        other_dir = os.path.join(other.name, "xbot")
        os.makedirs(other_dir, mode=0o700)
        amb = os.path.join(other_dir, "approvals.sqlite3")
        conn = sqlite3.connect(amb)
        try:
            conn.execute("CREATE TABLE unrelated(name TEXT)")
            conn.commit()
        finally:
            conn.close()
        amb_hash = _sha256(amb)
        with self.assertRaises(xbot_store.StoreError):
            self._open(profile_home=other.name)
        self.assertEqual(_sha256(amb), amb_hash)
        other_db = self._db_path(profile_home=other.name)
        if os.path.exists(other_db) and "approval_requests" in _tables(other_db):
            self.assertEqual(_table_rows(other_db, "approval_requests"), [])

    def test_export_legacy_respects_since_id_roundtrips_and_backup_verifies(self):
        # Legacy state only: since_id must survive import -> export -> re-import.
        payload = _legacy_state_payload(T0)
        payload["replied_ids"] = ["told"]
        payload["direct_replies"] = {}
        payload["claims"] = {}
        payload["seen_event_uuids"] = ["eold"]
        payload["counts"] = {"replies": 1}
        payload["per_user_day"] = {"alice": 1}
        payload["since_id"] = "555"
        _write_legacy_state(self.state_dir, payload)
        store = self._open()
        self.assertTrue(
            store.claim_mention(
                "100", author="alice", event_uuid="ev100",
                max_day=5, max_user_day=5, now=T0,
            ).ok
        )
        store.record_reply("100", author="alice", reply_id="900", now=T0)
        broker = xbot_approval.ApprovalBroker(profile_home=self.td, now=lambda: T0)
        created = broker.create_request(
            "reply", "101", event_uuid="ev101", author_username="stranger", now=T0
        )
        rid = created["request"]["request_id"]
        broker.claim_delivery(rid, "deliverer", now=T0)
        broker.attach_deliveries(
            rid,
            [{"platform": "matrix", "chat_id": "!room:s", "message_id": "$m101", "status": "sent"}],
            now=T0,
        )
        broker.decide(
            rid, "approve",
            {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
            expected_delivery={"platform": "matrix", "chat_id": "!room:s", "message_id": "$m101"},
            now=T0,
        )
        ledger = xbot_reactions.ReactionLedger(profile_home=self.td, now=lambda: T0)
        config = xbot_settings.PluginConfig(profile_home=self.td)
        claimed = ledger.claim_like(
            self._candidate("700"), "700", "42", "alice",
            tweet_text="like this", config=config,
            rubric=self._simple_rubric(), now=T0,
        )
        self.assertTrue(claimed["claimed"])
        ledger.mark_posted("700", T0, 86400)

        out_dir = os.path.join(self.td, "legacy_export")
        result = store.export_legacy(out_dir, now=T0)
        self.assertIsInstance(result, dict)
        exported_state_path = os.path.join(out_dir, "state.json")
        exported_approvals = os.path.join(out_dir, "approvals.sqlite3")
        exported_reactions = os.path.join(out_dir, "reactions.sqlite3")
        self.assertTrue(os.path.exists(exported_state_path))
        self.assertTrue(os.path.exists(exported_approvals))
        self.assertTrue(os.path.exists(exported_reactions))
        exported_state = json.loads(Path(exported_state_path).read_text(encoding="utf-8"))
        self.assertEqual(exported_state.get("since_id"), "555")
        self.assertIn("100", exported_state.get("replied_ids") or [])
        self.assertIn("ev100", exported_state.get("seen_event_uuids") or [])
        self.assertGreaterEqual((exported_state.get("counts") or {}).get("replies", 0), 2)
        self.assertGreaterEqual((exported_state.get("per_user_day") or {}).get("alice", 0), 2)
        self.assertNotIn("SHOULD-NEVER-LEAK-0123456789", json.dumps(exported_state))
        conn = _connect(exported_approvals)
        try:
            names = {
                str(row[0])
                for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
            self.assertTrue({"requests", "deliveries", "dedupe", "audit"}.issubset(names))
            self.assertEqual(
                conn.execute("SELECT status FROM requests WHERE request_id=?", (rid,)).fetchone()[0],
                "approved",
            )
        finally:
            conn.close()
        conn = _connect(exported_reactions)
        try:
            names = {
                str(row[0])
                for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
            self.assertTrue({"like_claims", "like_optout", "like_audit"}.issubset(names))
            self.assertEqual(
                conn.execute("SELECT status FROM like_claims WHERE tweet_id='700'").fetchone()[0],
                "posted",
            )
        finally:
            conn.close()
        # Export result/manifest hashes match written files.
        result_text = json.dumps(result, default=str, sort_keys=True)
        for path in (exported_state_path, exported_approvals, exported_reactions):
            self.assertIn(_sha256(path), result_text)
        # Round-trip exported legacy files into a fresh profile.
        with tempfile.TemporaryDirectory() as other:
            other_state = self._state_dir_for(other)
            os.makedirs(other_state, mode=0o700)
            for name in ("state.json", "approvals.sqlite3", "reactions.sqlite3"):
                src = os.path.join(out_dir, name)
                with open(src, "rb") as fh:
                    data = fh.read()
                with open(os.path.join(other_state, name), "wb") as fh:
                    fh.write(data)
            other_store = self._open(profile_home=other)
            self.assertTrue(_table_contains(self._db_path(profile_home=other), "state_kv", "555"))
            self.assertFalse(
                other_store.claim_mention(
                    "100", author="alice", event_uuid="newevt",
                    max_day=10, max_user_day=10, now=T0,
                ).ok
            )
            other_broker = xbot_approval.ApprovalBroker(profile_home=other, now=lambda: T0)
            self.assertEqual(other_broker.get_request(rid)["status"], "approved")
            other_ledger = xbot_reactions.ReactionLedger(profile_home=other, now=lambda: T0)
            self.assertEqual(other_ledger.get_claim("700")["status"], "posted")

        # Verified backup creates a usable backup directory with manifest.
        backup_dest = os.path.join(self.td, "backup_dest")
        backup = store.backup(backup_dest, now=T0)
        self.assertIsInstance(backup, dict)
        backup_dir = Path(backup.get("backup_dir"))
        self.assertTrue(backup_dir.is_dir())
        self.assertTrue(str(backup_dir).startswith(backup_dest))
        self.assertTrue(any(path.is_file() for path in backup_dir.rglob("*")))
        self.assertTrue(any(path.suffix == ".json" for path in backup_dir.rglob("*")))
        db_copies = [
            path
            for path in backup_dir.rglob("*")
            if path.is_file() and path.read_bytes()[:16] == b"SQLite format 3\x00"
        ]
        self.assertTrue(db_copies, list(backup_dir.rglob("*")))
        conn = _connect(db_copies[0])
        try:
            names = {
                str(row[0])
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
            self.assertIn("schema_migrations", names)
        finally:
            conn.close()
        self.assertFalse(_db_contains_text(self._db_path(), "SHOULD-NEVER-LEAK-0123456789"))


class LegacyAccountingEdgeTest(StoreTestBase):
    def test_legacy_missing_counted_day_and_cooldown_import_fail_closed(self):
        payload = {
            "day": TODAY,
            "counts": {"replies": 1},
            "per_user_day": {"alice": 1},
            "claims": {
                "m1": {
                    "author": "alice",
                    "event_uuid": "ev-m1",
                    "kind": "mention",
                    "status": "claimed",
                },
                "o1": {
                    "author": "bob",
                    "kind": "operator_reply",
                    "status": "reserved",
                    "counted": True,
                    "day": TODAY,
                    "at": T0 - 20,
                },
            },
        }
        _write_legacy_state(self.state_dir, payload)
        store = self._open()
        rows = {
            str(row["tweet_id"]): row
            for row in _table_rows(self._db_path(), "reply_claims")
        }
        self.assertEqual(int(rows["m1"]["counted"]), 1)
        self.assertEqual(str(rows["m1"]["day"]), TODAY)
        self.assertEqual(int(rows["o1"]["counted"]), 1)
        cooldowns = _table_rows(self._db_path(), "cooldown_state")
        self.assertTrue(
            any(
                row["scope"] == "operator_reply"
                and int(row["last_at"]) == T0 - 20
                for row in cooldowns
            ),
            cooldowns,
        )
        self.assertTrue(store.release_claim("m1", now=T0 + 5))
        by_subject = {
            (row["scope"], row["subject"]): int(row["count"])
            for row in _table_rows(self._db_path(), "usage_counters")
        }
        self.assertEqual(by_subject.get(("reply", "")), 0)
        self.assertEqual(by_subject.get(("reply", "alice")), 0)


class RestoreHardeningTest(StoreTestBase):
    def test_restore_handles_corrupt_missing_db_mismatch_and_concurrent_restores(self):
        store = self._open()
        self.assertTrue(
            store.claim_mention(
                "restore-1",
                author="alice",
                event_uuid="ev-restore-1",
                max_day=5,
                max_user_day=5,
                now=T0,
            ).ok
        )
        backup = store.backup(os.path.join(self.td, "b-valid"), now=T0)
        backup_dir = backup["backup_dir"]
        db_path = self._db_path()

        # Mismatched profile backup must fail and leave corrupt live bytes intact.
        other = self._other_profile()
        other_store = self._open(profile_home=other)
        self.assertTrue(
            other_store.claim_mention(
                "other-1",
                author="alice",
                event_uuid="ev-other-1",
                max_day=5,
                max_user_day=5,
                now=T0,
            ).ok
        )
        other_backup = other_store.backup(os.path.join(other, "b-other"), now=T0)
        corrupt_bytes = b"not a sqlite database"
        with open(db_path, "wb") as fh:
            fh.write(corrupt_bytes)
        with self.assertRaises(xbot_store.StoreError):
            xbot_store.restore_backup(
                other_backup["backup_dir"], profile_home=self.td
            )
        self.assertEqual(Path(db_path).read_bytes(), corrupt_bytes)

        # Concurrent restores over a corrupt live DB serialize safely.
        barrier = threading.Barrier(2)
        results = []
        errors = []

        def do_restore():
            try:
                barrier.wait(10)
                results.append(
                    xbot_store.restore_backup(backup_dir, profile_home=self.td)
                )
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=do_restore) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(15)
        self.assertEqual(errors, [])
        self.assertEqual(len(results), 2)
        self.assertEqual(
            [name for name in os.listdir(self.state_dir) if name.startswith(".xbot-restore-")],
            [],
        )
        reopened = self._open()
        self.assertFalse(
            reopened.claim_mention(
                "restore-1",
                author="alice",
                event_uuid="ev-restore-2",
                max_day=5,
                max_user_day=5,
                now=T0,
            ).ok
        )

        # Missing state directory/database restore works without open_store.
        shutil.rmtree(self.state_dir)
        restored = xbot_store.restore_backup(backup_dir, profile_home=self.td)
        self.assertTrue(restored["restored"])
        self.assertEqual(oct(os.stat(db_path).st_mode & 0o777), "0o600")
        self.assertEqual(oct(os.stat(self.state_dir).st_mode & 0o777), "0o700")
        reopened = self._open()
        self.assertFalse(
            reopened.claim_mention(
                "restore-1",
                author="alice",
                event_uuid="ev-restore-3",
                max_day=5,
                max_user_day=5,
                now=T0,
            ).ok
        )
        live_before = Path(db_path).read_bytes()
        tampered_backup = os.path.join(self.td, "b-tampered")
        shutil.copytree(backup_dir, tampered_backup)
        with open(os.path.join(tampered_backup, "xbot.sqlite3"), "ab") as fh:
            fh.write(b"tamper")
        with self.assertRaises(xbot_store.StoreError):
            xbot_store.restore_backup(tampered_backup, profile_home=self.td)
        self.assertEqual(Path(db_path).read_bytes(), live_before)

    def test_restore_waits_for_active_transaction_lock(self):
        store = self._open()
        self.assertTrue(
            store.claim_mention(
                "lock-1",
                author="alice",
                event_uuid="ev-lock-1",
                max_day=5,
                max_user_day=5,
                now=T0,
            ).ok
        )
        backup = store.backup(os.path.join(self.td, "b-lock"), now=T0)
        tx_started = threading.Event()
        release_tx = threading.Event()
        restore_started = threading.Event()
        restore_done = threading.Event()
        outcome = {}

        def hold_transaction():
            with store.transaction() as conn:
                conn.execute("SELECT 1").fetchone()
                tx_started.set()
                release_tx.wait(10)

        def do_restore():
            restore_started.set()
            try:
                outcome["result"] = xbot_store.restore_backup(
                    backup["backup_dir"], profile_home=self.td
                )
            except Exception as exc:  # noqa: BLE001
                outcome["error"] = exc
            finally:
                restore_done.set()

        tx_thread = threading.Thread(target=hold_transaction)
        restore_thread = threading.Thread(target=do_restore)
        tx_thread.start()
        self.assertTrue(tx_started.wait(5))
        restore_thread.start()
        self.assertTrue(restore_started.wait(5))
        try:
            self.assertFalse(
                restore_done.wait(0.3),
                "restore must wait for an active transaction's shared lock",
            )
        finally:
            release_tx.set()
            tx_thread.join(10)
            restore_thread.join(10)
        self.assertTrue(restore_done.is_set())
        self.assertNotIn("error", outcome)
        self.assertTrue(outcome["result"]["restored"])
        reopened = self._open()
        self.assertFalse(
            reopened.claim_mention(
                "lock-1",
                author="alice",
                event_uuid="ev-lock-2",
                max_day=5,
                max_user_day=5,
                now=T0,
            ).ok
        )


class RetentionTest(StoreTestBase):
    def test_audit_tables_are_bounded_by_config(self):
        self._open()
        with patch.dict(
            os.environ,
            {"XBOT_APPROVAL_AUDIT_MAX": "5", "XBOT_LIKE_AUDIT_MAX": "5"},
        ):
            broker = xbot_approval.ApprovalBroker(profile_home=self.td, now=lambda: T0)
            for index in range(12):
                broker.record_audit("bounded", request_id=f"r{index}", now=T0)
            ledger = xbot_reactions.ReactionLedger(profile_home=self.td, now=lambda: T0)
            for index in range(12):
                ledger.audit("bounded", tweet_id=str(index), now=T0)
        db_path = self._db_path()
        self.assertLessEqual(len(_table_rows(db_path, "approval_audit")), 5)
        self.assertLessEqual(len(_table_rows(db_path, "reaction_audit")), 5)
        self.assertGreaterEqual(len(_table_rows(db_path, "approval_audit")), 1)
        self.assertGreaterEqual(len(_table_rows(db_path, "reaction_audit")), 1)

    def test_reply_claims_pruned_without_removing_active_and_usage_bounded(self):
        store = self._open()
        with patch.object(xbot_store, "MAX_REPLY_IDS", 3):
            self.assertTrue(
                store.claim_mention(
                    "active-1",
                    author="alice",
                    event_uuid="ev-active",
                    max_day=50,
                    max_user_day=50,
                    now=T0,
                ).ok
            )
            for index in range(6):
                tid = f"done-{index}"
                self.assertTrue(
                    store.claim_mention(
                        tid,
                        author="alice",
                        event_uuid=f"ev-{index}",
                        max_day=50,
                        max_user_day=50,
                        now=T0,
                    ).ok
                )
                self.assertTrue(store.record_reply(tid, author="alice", now=T0))
        rows = _table_rows(self._db_path(), "reply_claims")
        terminal = [
            row for row in rows if row["status"] in ("replied", "direct_replied", "failed")
        ]
        self.assertLessEqual(len(terminal), 3)
        self.assertTrue(any(str(row["tweet_id"]) == "active-1" for row in rows))
        self.assertEqual(
            len(terminal),
            3,
            "terminal retention should keep the newest bounded tail",
        )
        # Old usage rows are bounded by AGE while recent rows remain.
        conn = _connect(self._db_path())
        try:
            conn.execute(
                "INSERT INTO usage_counters(profile_id, scope, day, subject, count)"
                " VALUES(?,?,?,?,?)",
                (store.profile_id, "reply", "2020-01-01", "", 99),
            )
            conn.commit()
        finally:
            conn.close()
        store.release_claim("active-1", now=T0)
        days = {
            str(row["day"])
            for row in _table_rows(self._db_path(), "usage_counters")
        }
        self.assertNotIn("2020-01-01", days)
        self.assertIn(TODAY, days)

    def test_mark_undone_refreshes_optout_and_applies_prune(self):
        with patch.object(xbot_reactions, "MAX_OPTOUTS", 2):
            ledger = xbot_reactions.ReactionLedger(
                profile_home=self.td, now=lambda: T0
            )
            store = ledger.store
            ledger.add_optout("tweet", "55", now=T0)
            with store.transaction() as conn:
                conn.execute(
                    "INSERT INTO reaction_claims(profile_id, tweet_id, status, day,"
                    " claimed_at, posted_at, updated_at) VALUES(?,?,?,?,?,?,?)",
                    (store.profile_id, "55", "posted", TODAY, T0, T0, T0),
                )
            ledger.add_optout("tweet", "66", now=T0 + 10)
            ledger.mark_undone("55", now=T0 + 100)
            rows = {
                str(row["value"]): row
                for row in _table_rows(self._db_path(), "reaction_optouts")
            }
            self.assertEqual(set(rows), {"55", "66"})
            self.assertEqual(int(rows["55"]["created_at"]), T0 + 100)
            self.assertGreater(
                int(rows["55"]["seq"]), int(rows["66"]["seq"])
            )
            claims = {
                str(row["tweet_id"]): row
                for row in _table_rows(self._db_path(), "reaction_claims")
            }
            self.assertEqual(str(claims["55"]["status"]), "undone")
            ledger.add_optout("tweet", "77", now=T0 + 200)
            rows = {
                str(row["value"]): row
                for row in _table_rows(self._db_path(), "reaction_optouts")
            }
            self.assertEqual(set(rows), {"55", "77"})


class SchemaAndLockHardeningTest(StoreTestBase):
    def test_zero_byte_and_invalid_header_db_fail_closed_without_reset(self):
        for case in ("zero", "short", "header"):
            with self.subTest(case=case):
                d = tempfile.mkdtemp(dir=self.td)
                store = self._open_state_dir(d)
                self.assertTrue(
                    store.claim_mention(
                        "1",
                        author="alice",
                        event_uuid="ev-1",
                        max_day=5,
                        max_user_day=5,
                        now=T0,
                    ).ok
                )
                db = self._db_path(state_dir=d)
                conn = _connect(db)
                try:
                    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                finally:
                    conn.close()
                for suffix in ("-wal", "-shm"):
                    with contextlib.suppress(FileNotFoundError):
                        os.remove(db + suffix)
                if case == "zero":
                    with open(db, "wb"):
                        pass
                elif case == "short":
                    Path(db).write_bytes(b"SQLite")
                else:
                    Path(db).write_bytes(b"not a sqlite database header")
                raw = Path(db).read_bytes()
                with self.assertRaises(xbot_store.StoreError):
                    self._open_state_dir(d)
                self.assertEqual(Path(db).read_bytes(), raw)

    def test_schema_drift_columns_triggers_and_missing_tables_fail_open_and_verify(self):
        for case in ("trigger", "column", "missing_table"):
            with self.subTest(case=case):
                d = tempfile.mkdtemp(dir=self.td)
                store = self._open_state_dir(d)
                clean = store.verify()
                self.assertIs(clean.get("ok"), True)
                self.assertEqual(clean.get("errors"), [])
                db = self._db_path(state_dir=d)
                conn = _connect(db)
                try:
                    if case == "trigger":
                        conn.execute(
                            "CREATE TRIGGER tamper AFTER INSERT ON meta"
                            " BEGIN SELECT 1; END"
                        )
                    elif case == "column":
                        conn.execute(
                            "ALTER TABLE reply_claims ADD COLUMN tamper TEXT NOT NULL DEFAULT ''"
                        )
                    else:
                        conn.execute("DROP TABLE original_provenance")
                    conn.commit()
                finally:
                    conn.close()
                result = store.verify()
                self.assertIs(result.get("ok"), False)
                self.assertTrue(result.get("errors"))
                with self.assertRaises(xbot_store.StoreError):
                    self._open_state_dir(d)

    def test_open_lock_wait_is_bounded_and_fails_closed(self):
        store = self._open()
        lock_path = os.path.join(self.state_dir, ".xbot_store.open.lock")
        fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        old_timeout = xbot_store.STORE_LOCK_TIMEOUT
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            xbot_store.STORE_LOCK_TIMEOUT = 0.2
            started = time.monotonic()
            with self.assertRaisesRegex(xbot_store.StoreError, "store lock timeout"):
                with store.read():
                    pass
            elapsed = time.monotonic() - started
            self.assertGreaterEqual(elapsed, 0.15)
            self.assertLess(elapsed, 3.0)
            with self.assertRaisesRegex(xbot_store.StoreError, "store lock timeout"):
                with store.transaction():
                    pass
        finally:
            xbot_store.STORE_LOCK_TIMEOUT = old_timeout
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)
        with store.read() as conn:
            self.assertEqual(conn.execute("SELECT count(*) FROM meta").fetchone()[0], 1)

    def test_wal_and_shm_permissions_are_tightened(self):
        store = self._open()
        store.claim_mention(
            "1", author="alice", event_uuid="ev", max_day=5, max_user_day=5, now=T0
        )
        db = self._db_path()
        self.assertEqual(os.stat(db).st_mode & 0o777, 0o600)
        for suffix in ("-wal", "-shm"):
            path = db + suffix
            if os.path.exists(path):
                self.assertEqual(os.stat(path).st_mode & 0o777, 0o600)


class StoreSafetyRegressionTest(StoreTestBase):
    def test_record_abstain_only_converts_unsent_claims(self):
        store = self._open()
        # Unsent claim: converts to terminal abstain and releases both counters.
        self.assertTrue(
            store.claim_mention(
                "610",
                author="alice",
                event_uuid="ev-610",
                max_day=20,
                max_user_day=20,
                now=T0,
            ).ok
        )
        self.assertTrue(
            store.record_abstain(
                "610", author="alice", event_uuid="ev-610", now=T0 + 1
            )
        )
        row = store.get_reply_claim("610")
        self.assertEqual(row["status"], "abstained")
        self.assertEqual(int(row["counted"]), 0)
        self.assertEqual(int(row["send_started"]), 0)
        self.assertEqual(store.usage_count("reply", "", TODAY), 0)
        self.assertEqual(store.usage_count("reply", "alice", TODAY), 0)
        self.assertTrue(store.record_abstain("610", author="alice", now=T0 + 2))
        self.assertEqual(store.get_reply_claim("610")["status"], "abstained")
        self.assertEqual(store.usage_count("reply", "", TODAY), 0)

        # Post-attempted send_started=1 claim: refused, row and counters preserved.
        self.assertTrue(
            store.claim_mention(
                "611",
                author="alice",
                event_uuid="ev-611",
                max_day=20,
                max_user_day=20,
                now=T0,
            ).ok
        )
        self.assertTrue(store.mark_send_started("611", now=T0).ok)
        self.assertFalse(
            store.record_abstain(
                "611", author="alice", event_uuid="ev-abstain-611", now=T0 + 1
            )
        )
        row = store.get_reply_claim("611")
        self.assertEqual(row["status"], "claimed")
        self.assertEqual(int(row["send_started"]), 1)
        self.assertEqual(int(row["counted"]), 1)
        self.assertIsNone(row["failed_at"])
        self.assertEqual(store.usage_count("reply", "", TODAY), 1)
        self.assertEqual(store.usage_count("reply", "alice", TODAY), 1)
        self.assertTrue(store.has_event("ev-611"))
        self.assertFalse(store.has_event("ev-abstain-611"))

        # Failed tombstone: refused, exact row and counters preserved.
        self.assertTrue(
            store.claim_mention(
                "612",
                author="alice",
                event_uuid="ev-612",
                max_day=20,
                max_user_day=20,
                now=T0,
            ).ok
        )
        self.assertTrue(store.fail_mention("612", now=T0 + 1, error="boom"))
        failed_before = store.get_reply_claim("612")
        self.assertFalse(
            store.record_abstain(
                "612", author="alice", event_uuid="ev-abstain-612", now=T0 + 2
            )
        )
        self.assertEqual(store.get_reply_claim("612"), failed_before)
        self.assertEqual(store.usage_count("reply", "", TODAY), 2)
        self.assertEqual(store.usage_count("reply", "alice", TODAY), 2)
        self.assertFalse(store.has_event("ev-abstain-612"))

        # Replied row: preserved without counter decrement.
        self.assertTrue(
            store.claim_mention(
                "613",
                author="alice",
                event_uuid="ev-613",
                max_day=20,
                max_user_day=20,
                now=T0,
            ).ok
        )
        store.record_reply("613", author="alice", reply_id="r-613", now=T0 + 1)
        self.assertTrue(store.record_abstain("613", author="alice", now=T0 + 2))
        row = store.get_reply_claim("613")
        self.assertEqual(row["status"], "replied")
        self.assertEqual(int(row["counted"]), 1)
        self.assertEqual(store.usage_count("reply", "", TODAY), 3)
        self.assertEqual(store.usage_count("reply", "alice", TODAY), 3)

    def test_concurrent_mark_send_started_and_record_abstain_stay_coherent(self):
        store = self._open()
        for index in range(4):
            tid = f"62{index}"
            eid = f"ev-{tid}"
            self.assertTrue(
                store.claim_mention(
                    tid,
                    author="alice",
                    event_uuid=eid,
                    max_day=20,
                    max_user_day=20,
                    now=T0,
                ).ok
            )
            before = store.usage_count("reply", "", TODAY)
            barrier = threading.Barrier(2)
            results = {}

            def mark(_tid=tid, _barrier=barrier, _results=results):
                worker_store = self._open()
                _barrier.wait(10)
                _results["mark"] = worker_store.mark_send_started(
                    _tid, now=T0
                ).ok

            def abstain(_tid=tid, _eid=eid, _barrier=barrier, _results=results):
                worker_store = self._open()
                _barrier.wait(10)
                _results["abstain"] = worker_store.record_abstain(
                    _tid,
                    author="alice",
                    event_uuid=_eid,
                    now=T0,
                )

            threads = [
                threading.Thread(target=mark),
                threading.Thread(target=abstain),
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(10)
            row = store.get_reply_claim(tid)
            if results.get("mark"):
                self.assertFalse(results.get("abstain"))
                self.assertEqual(row["status"], "claimed")
                self.assertEqual(int(row["send_started"]), 1)
                self.assertEqual(int(row["counted"]), 1)
                self.assertEqual(
                    store.usage_count("reply", "", TODAY), before
                )
            else:
                self.assertTrue(results.get("abstain"))
                self.assertEqual(row["status"], "abstained")
                self.assertEqual(int(row["send_started"]), 0)
                self.assertEqual(int(row["counted"]), 0)
                self.assertEqual(
                    store.usage_count("reply", "", TODAY), before - 1
                )

    def test_direct_send_claims_and_failed_post_tombstone_are_non_releasable(self):
        store = self._open()
        claimed = store.claim_mention(
            "200",
            author="alice",
            event_uuid="ev-200",
            max_day=5,
            max_user_day=5,
            now=T0,
            send_started=True,
        )
        self.assertTrue(claimed.ok)
        row = store.get_reply_claim("200")
        self.assertEqual(int(row["send_started"]), 1)
        self.assertFalse(store.release_claim("200", event_uuid="ev-200", now=T0))
        self.assertTrue(store.has_event("ev-200"))
        self.assertTrue(
            store.fail_mention("200", now=T0 + 1, error="x api down")
        )
        row = store.get_reply_claim("200")
        self.assertEqual(row["status"], "failed")
        self.assertEqual(int(row["send_started"]), 1)
        self.assertEqual(int(row["counted"]), 1)
        self.assertEqual(int(row["failed_at"]), T0 + 1)
        self.assertFalse(store.release_claim("200", now=T0 + 2))
        self.assertTrue(store.has_event("ev-200"))
        # Unsent claims can be marked send_started atomically before posting.
        unsent = store.claim_mention(
            "201",
            author="alice",
            event_uuid="ev-201",
            max_day=5,
            max_user_day=5,
            now=T0,
        )
        self.assertTrue(unsent.ok)
        self.assertEqual(int(store.get_reply_claim("201")["send_started"]), 0)
        marked = store.mark_send_started("201", now=T0)
        self.assertTrue(marked.ok)
        self.assertEqual(int(store.get_reply_claim("201")["send_started"]), 1)
        self.assertFalse(store.release_claim("201", now=T0))

    def test_release_claim_rejects_mismatched_event_and_preserves_shared_dedupe(self):
        store = self._open()
        self.assertTrue(
            store.claim_mention(
                "500",
                author="alice",
                event_uuid="ev-shared",
                max_day=10,
                max_user_day=10,
                now=T0,
            ).ok
        )
        with store.transaction() as conn:
            conn.execute(
                "INSERT INTO reply_claims(profile_id, tweet_id, kind, status,"
                " author, event_uuid, day, counted, send_started, claimed_at,"
                " created_at, updated_at, seq)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    store.profile_id,
                    "501",
                    "mention",
                    "claimed",
                    "alice",
                    "ev-shared",
                    TODAY,
                    0,
                    0,
                    T0,
                    T0,
                    T0,
                    9999,
                ),
            )
        self.assertFalse(
            store.release_claim("500", event_uuid="wrong-event", now=T0)
        )
        self.assertEqual(store.get_reply_claim("500")["status"], "claimed")
        self.assertTrue(store.has_event("ev-shared"))
        self.assertTrue(store.release_claim("500", event_uuid="ev-shared", now=T0))
        self.assertIsNone(store.get_reply_claim("500"))
        self.assertTrue(store.has_event("ev-shared"))
        self.assertTrue(
            store.claim_mention(
                "502",
                author="alice",
                event_uuid="ev-solo",
                max_day=10,
                max_user_day=10,
                now=T0,
            ).ok
        )
        self.assertTrue(store.release_claim("502", event_uuid="ev-solo", now=T0))
        self.assertFalse(store.has_event("ev-solo"))

    def test_legacy_direct_reply_timestamp_and_duplicate_lists_import_parity(self):
        old_at = T0 - 13 * 3600
        payload = {
            "replied_ids": ["t2", "t2"],
            "seen_event_uuids": ["e-dup", "e-dup"],
            "direct_replies": {"t2": {"reply_id": "r2", "at": old_at}},
            "claims": {},
            "day": TODAY,
            "counts": {},
            "per_user_day": {},
        }
        _write_legacy_state(self.state_dir, payload)
        store = self._open()
        row = store.get_reply_claim("t2")
        self.assertIsNotNone(row)
        self.assertEqual(row["status"], "replied")
        self.assertEqual(row["kind"], "direct_reply")
        self.assertEqual(int(row["claimed_at"]), old_at)
        self.assertEqual(row["day"], xbot_store.utc_day(old_at))
        self.assertTrue(store.has_event("e-dup"))
        out_dir = os.path.join(self.td, "legacy_export_overlap")
        store.export_legacy(out_dir, now=T0)
        exported = json.loads(
            Path(out_dir, "state.json").read_text(encoding="utf-8")
        )
        self.assertEqual(exported["replied_ids"].count("t2"), 1)
        self.assertEqual(exported["seen_event_uuids"].count("e-dup"), 1)
        self.assertEqual(exported["direct_replies"]["t2"]["at"], old_at)
        self.assertEqual(len(_table_rows(self._db_path(), "reply_claims")), 1)

    def test_export_legacy_rejects_destination_inside_state_dir(self):
        store = self._open()
        for out in (self.state_dir, os.path.join(self.state_dir, "nested")):
            with self.subTest(out=out):
                with self.assertRaisesRegex(
                    xbot_store.StoreError, "outside state_dir"
                ):
                    store.export_legacy(out, now=T0)
        self.assertFalse(os.path.exists(os.path.join(self.state_dir, "nested")))
        leak = os.path.join(self.td, "leak")
        os.symlink(self.state_dir, leak)
        with self.assertRaisesRegex(xbot_store.StoreError, "outside state_dir"):
            store.export_legacy(os.path.join(leak, "nested"), now=T0)

    def test_backup_rejects_corrupt_destination_and_schema_drift(self):
        # Schema drift is detected on the destination before the manifest/hash.
        d1 = tempfile.mkdtemp(dir=self.td)
        store = self._open_state_dir(d1)
        db1 = self._db_path(state_dir=d1)
        conn = _connect(db1)
        try:
            conn.execute(
                "CREATE TRIGGER tamper AFTER INSERT ON meta BEGIN SELECT 1; END"
            )
            conn.commit()
        finally:
            conn.close()
        dest1 = os.path.join(self.td, "backup_schema")
        with self.assertRaisesRegex(xbot_store.StoreError, "backup schema invalid"):
            store.backup(dest1, now=T0)
        self.assertEqual(
            [n for n in os.listdir(dest1) if n.startswith("backup-")], []
        )

        # Corrupt pages are caught by destination integrity_check.
        d2 = tempfile.mkdtemp(dir=self.td)
        store2 = self._open_state_dir(d2)
        store2.audit("seed", "detail " * 100, now=T0)
        db2 = self._db_path(state_dir=d2)
        conn = _connect(db2)
        try:
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            page_size = int(conn.execute("PRAGMA page_size").fetchone()[0])
            root = int(
                conn.execute(
                    "SELECT rootpage FROM sqlite_master WHERE name='store_audit'"
                ).fetchone()[0]
            )
        finally:
            conn.close()
        raw = bytearray(Path(db2).read_bytes())
        offset = (root - 1) * page_size
        raw[offset + 100 : offset + 4000] = b"\xff" * 3900
        Path(db2).write_bytes(raw)
        dest2 = os.path.join(self.td, "backup_corrupt")
        with self.assertRaisesRegex(
            xbot_store.StoreError, "backup integrity check failed"
        ):
            store2.backup(dest2, now=T0)
        self.assertEqual(
            [n for n in os.listdir(dest2) if n.startswith("backup-")], []
        )

    def test_restore_removes_stale_journal_and_fails_closed_on_checkpoint_error(self):
        store = self._open()
        store.claim_mention(
            "r-1",
            author="alice",
            event_uuid="ev-r1",
            max_day=5,
            max_user_day=5,
            now=T0,
        )
        backup = store.backup(os.path.join(self.td, "b-restore"), now=T0)
        live_db = self._db_path()
        stale_journal = Path(live_db + "-journal")
        stale_journal.write_bytes(b"stale rollback journal")
        restored = xbot_store.restore_backup(
            backup["backup_dir"], profile_home=self.td, now=T0
        )
        self.assertTrue(restored["restored"])
        self.assertFalse(stale_journal.exists())
        self.assertFalse(os.path.exists(live_db + "-wal"))

        # While a WAL exists and a reader blocks checkpointing, restore aborts
        # before replacing the DB or deleting the WAL.
        blocker = sqlite3.connect(live_db, isolation_level=None)
        try:
            blocker.execute("PRAGMA journal_mode=WAL")
            blocker.execute(
                "INSERT INTO meta(profile_id, key, value) VALUES(?,?,?)",
                (store.profile_id, "restore-probe", "1"),
            )
            blocker.commit()
            blocker.execute("BEGIN")
            blocker.execute("SELECT * FROM meta").fetchall()
            wal_path = live_db + "-wal"
            self.assertTrue(os.path.exists(wal_path))
            with self.assertRaisesRegex(
                xbot_store.StoreError, "checkpoint failed before restore"
            ):
                xbot_store.restore_backup(
                    backup["backup_dir"], profile_home=self.td, now=T0
                )
            self.assertTrue(os.path.exists(wal_path))
            probe = sqlite3.connect(live_db)
            try:
                row = probe.execute(
                    "SELECT value FROM meta WHERE key='restore-probe'"
                ).fetchone()
            finally:
                probe.close()
            self.assertEqual(row[0], "1")
        finally:
            blocker.close()

        # A successful restore replaces the DB before deleting sidecars.
        observed = {}
        raw_conn = sqlite3.connect(live_db, isolation_level=None)
        real_replace = os.replace
        try:
            raw_conn.execute("PRAGMA journal_mode=WAL")
            raw_conn.execute(
                "INSERT INTO meta(profile_id, key, value) VALUES(?,?,?)",
                (store.profile_id, "restore-probe-2", "1"),
            )
            raw_conn.commit()
            self.assertTrue(os.path.exists(live_db + "-wal"))

            def spy_replace(src, dst):
                if os.path.abspath(dst) == os.path.abspath(live_db):
                    observed["wal_at_replace"] = os.path.exists(
                        live_db + "-wal"
                    )
                return real_replace(src, dst)

            with patch("xbot_store.os.replace", side_effect=spy_replace):
                xbot_store.restore_backup(
                    backup["backup_dir"], profile_home=self.td, now=T0
                )
        finally:
            raw_conn.close()
        self.assertTrue(observed.get("wal_at_replace"))
        self.assertFalse(os.path.exists(live_db + "-wal"))
        self.assertFalse(os.path.exists(live_db + "-shm"))
        self.assertFalse(os.path.exists(live_db + "-journal"))


if __name__ == "__main__":
    unittest.main()
