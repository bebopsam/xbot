"""xbot_store: authoritative profile-scoped SQLite ledger for xbot.

One profile owns one ``<state_dir>/xbot.sqlite3`` database behind
``XbotStore``/``SqliteStore`` and ``open_store(...)``. The store owns schema
migrations, profile binding, short atomic transactions, generic leases with
fencing tokens, reply/event/usage state, original-post reservations, durable
run usage, and legacy state import/export/backup/restore.

SQLite settings: WAL, ``synchronous=FULL``, ``busy_timeout=5000``,
``foreign_keys=ON`` and explicit ``BEGIN IMMEDIATE`` for every mutation.
Every table is keyed by ``profile_id`` so a copied database fails closed and a
future Postgres backend can map the same schema with row locks/retries.
"""
from __future__ import annotations

import argparse
import contextlib
import dataclasses
import datetime
import fcntl
import hashlib
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import time
import urllib.parse
from abc import ABC, abstractmethod

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import xbot_settings


class StoreError(RuntimeError):
    """Fail-closed store error (corruption, mismatch, lock timeout, bad import)."""


class XbotStore(ABC):
    """Profile-scoped xbot ledger contract implemented by :class:`SqliteStore`.

    Implementations must bind one database/profile to one state directory,
    expose short transactions, and fail closed on corruption, schema/profile
    mismatch, lock timeout, or import mismatch.
    """

    @abstractmethod
    def now(self) -> int: ...

    @abstractmethod
    def status(self) -> dict: ...

    @abstractmethod
    def verify(self) -> dict: ...

    @abstractmethod
    def migrate(self, now=None) -> dict: ...

    @abstractmethod
    def backup(self, dest_dir, now=None) -> dict: ...

    @abstractmethod
    def restore(self, backup_dir, now=None) -> dict: ...

    @abstractmethod
    def export_legacy(self, out_dir, now=None) -> dict: ...

    @abstractmethod
    def acquire_lease(self, lease_name, owner, ttl, now=None): ...

    @abstractmethod
    def renew_lease(self, lease_name, owner, fencing_token, ttl, now=None): ...

    @abstractmethod
    def release_lease(self, lease_name, owner, fencing_token, now=None) -> bool: ...

    @abstractmethod
    def lease_valid(self, lease_name, owner, fencing_token, now=None) -> bool: ...

    @abstractmethod
    def claim_mention(
        self, tweet_id, *, author="", event_uuid="", max_day=None,
        max_user_day=None, now=None, lease_queue_id=None, lease_owner="",
        lease_fencing_token=None,
    ) -> ClaimResult: ...

    @abstractmethod
    def ensure_send_claim(
        self,
        tweet_id,
        author="",
        max_day=None,
        max_user_day=None,
        now=None,
        event_uuid="",
    ): ...

    @abstractmethod
    def record_reply(self, tweet_id, *, author="", reply_id="", now=None): ...

    @abstractmethod
    def release_claim(
        self,
        tweet_id,
        event_uuid="",
        now=None,
        *,
        lease_queue_id=None,
        lease_owner=None,
        lease_fencing_token=None,
        allow_expired=False,
        allow_dispatched=False,
    ) -> bool: ...

    @abstractmethod
    def reply_status(self, tweet_id) -> str: ...

    @abstractmethod
    def is_replied(self, tweet_id) -> bool: ...

    @abstractmethod
    def is_claimed(self, tweet_id) -> bool: ...

    @abstractmethod
    def is_taken(self, tweet_id) -> bool: ...

    @abstractmethod
    def claim_operator_reply(
        self, tweet_id, *, author="", request_id="", max_day=None,
        max_user_day=None, cooldown_seconds=0, now=None,
    ) -> str: ...

    @abstractmethod
    def complete_operator_reply(
        self, tweet_id, reply_id="", *, author="", request_id="", now=None
    ): ...

    @abstractmethod
    def fail_operator_reply(self, tweet_id, now=None, error="") -> bool: ...

    @abstractmethod
    def operator_reply_gate_reason(
        self, author, *, max_day=None, max_user_day=None,
        cooldown_seconds=0, now=None,
    ) -> str: ...

    @abstractmethod
    def usage_count(self, scope: str, subject: str = "", day: str | None = None) -> int: ...

    @abstractmethod
    def get_run_usage(self, run_key, now=None) -> int: ...

    @abstractmethod
    def get_since_id(self): ...

    @abstractmethod
    def advance_since_id(self, max_id, now=None) -> None: ...

    @abstractmethod
    def has_event(self, event_uuid) -> bool: ...

    @abstractmethod
    def remember_event(self, event_uuid, now=None) -> None: ...

    @abstractmethod
    def check_original_limits(self, now, daily_cap, min_interval) -> str: ...

    @abstractmethod
    def reserve_original(
        self, text, now, daily_cap, min_interval, duplicate_check=None
    ): ...

    @abstractmethod
    def complete_original(self, seq, tweet_id, now=None) -> bool: ...

    @abstractmethod
    def original_recent_texts(self, limit=None) -> list[str]: ...

    @abstractmethod
    def audit(self, action, detail="", now=None) -> None: ...


@dataclasses.dataclass(frozen=True)
class ClaimResult:
    ok: bool
    reason: str = ""
    status: str = ""


@dataclasses.dataclass(frozen=True)
class Lease:
    lease_name: str
    owner: str
    fencing_token: int
    expires_at: int
    updated_at: int = 0


MAX_EVENT_DEDUPE = 5000
MAX_ORIGINAL_RECENT = 50
MAX_RUN_KEYS = 1000
MAX_DEDUPE_ROWS = 5000
MAX_REPLY_IDS = 5000
MAX_USAGE_DAYS = 31
MAX_REACTION_CLAIMS = 5000
MAX_REACTION_OPTOUTS = 5000
STORE_AUDIT_MAX = 1000
DEFAULT_APPROVAL_AUDIT_MAX = 1000
DEFAULT_REACTION_AUDIT_MAX = 1000
RUN_USAGE_TTL_SECONDS = 24 * 3600
PENDING_STATUSES = ("pending_delivery", "delivering", "pending")
TERMINAL_STATUSES = (
    "dispatched",
    "denied",
    "expired",
    "delivery_failed",
    "gate_rejected",
    "post_failed",
    "dispatch_failed",
)

_BASE_DDL = (
    """CREATE TABLE meta (
        profile_id TEXT NOT NULL,
        key TEXT NOT NULL,
        value TEXT NOT NULL,
        PRIMARY KEY (profile_id, key)
    )""",
    """CREATE TABLE sequences (
        profile_id TEXT NOT NULL,
        name TEXT NOT NULL,
        value INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (profile_id, name)
    )""",
    """CREATE TABLE state_kv (
        profile_id TEXT NOT NULL,
        key TEXT NOT NULL,
        value TEXT NOT NULL DEFAULT '',
        updated_at INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (profile_id, key)
    )""",
    """CREATE TABLE reply_claims (
        profile_id TEXT NOT NULL,
        tweet_id TEXT NOT NULL,
        kind TEXT NOT NULL DEFAULT 'mention',
        status TEXT NOT NULL DEFAULT 'claimed',
        author TEXT NOT NULL DEFAULT '',
        author_id TEXT NOT NULL DEFAULT '',
        event_uuid TEXT NOT NULL DEFAULT '',
        request_id TEXT NOT NULL DEFAULT '',
        day TEXT NOT NULL DEFAULT '',
        counted INTEGER NOT NULL DEFAULT 1,
        send_started INTEGER NOT NULL DEFAULT 0,
        reply_id TEXT NOT NULL DEFAULT '',
        direct INTEGER NOT NULL DEFAULT 0,
        claimed_at INTEGER NOT NULL DEFAULT 0,
        created_at INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL DEFAULT 0,
        failed_at INTEGER,
        seq INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (profile_id, tweet_id)
    )""",
    """CREATE TABLE event_dedupe (
        profile_id TEXT NOT NULL,
        event_uuid TEXT NOT NULL,
        created_at INTEGER NOT NULL DEFAULT 0,
        seq INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (profile_id, event_uuid)
    )""",
    """CREATE TABLE usage_counters (
        profile_id TEXT NOT NULL,
        scope TEXT NOT NULL,
        day TEXT NOT NULL,
        subject TEXT NOT NULL DEFAULT '',
        count INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (profile_id, scope, day, subject)
    )""",
    """CREATE TABLE cooldown_state (
        profile_id TEXT NOT NULL,
        scope TEXT NOT NULL,
        subject TEXT NOT NULL DEFAULT '',
        last_at INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (profile_id, scope, subject)
    )""",
    """CREATE TABLE run_usage (
        profile_id TEXT NOT NULL,
        run_key TEXT NOT NULL,
        count INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (profile_id, run_key)
    )""",
    """CREATE TABLE original_state (
        profile_id TEXT NOT NULL,
        last_post_at REAL NOT NULL DEFAULT 0,
        day TEXT NOT NULL DEFAULT '',
        day_count INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (profile_id)
    )""",
    """CREATE TABLE original_recent (
        profile_id TEXT NOT NULL,
        seq INTEGER NOT NULL,
        tweet_id TEXT NOT NULL DEFAULT '',
        text TEXT NOT NULL DEFAULT '',
        at INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (profile_id, seq)
    )""",
    """CREATE TABLE approval_requests (
        profile_id TEXT NOT NULL,
        id INTEGER NOT NULL,
        request_id TEXT NOT NULL,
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
        tool_gate_resolved INTEGER NOT NULL DEFAULT 0,
        dispatch_fencing_token INTEGER NOT NULL DEFAULT 0,
        version INTEGER NOT NULL DEFAULT 0,
        terminal_at INTEGER,
        PRIMARY KEY (profile_id, id),
        UNIQUE (profile_id, request_id)
    )""",
    """CREATE TABLE approval_deliveries (
        profile_id TEXT NOT NULL,
        id INTEGER NOT NULL,
        request_id TEXT NOT NULL,
        platform TEXT NOT NULL,
        chat_id TEXT NOT NULL,
        message_id TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL,
        error TEXT NOT NULL DEFAULT '',
        created_at INTEGER NOT NULL,
        PRIMARY KEY (profile_id, id)
    )""",
    """CREATE TABLE approval_dedupe (
        profile_id TEXT NOT NULL,
        kind TEXT NOT NULL,
        value TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        seq INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (profile_id, kind, value)
    )""",
    """CREATE TABLE approval_audit (
        profile_id TEXT NOT NULL,
        id INTEGER NOT NULL,
        ts INTEGER NOT NULL,
        request_id TEXT NOT NULL DEFAULT '',
        action TEXT NOT NULL,
        actor_platform TEXT NOT NULL DEFAULT '',
        actor_user_id TEXT NOT NULL DEFAULT '',
        actor_chat_id TEXT NOT NULL DEFAULT '',
        detail TEXT NOT NULL DEFAULT '',
        PRIMARY KEY (profile_id, id)
    )""",
    """CREATE TABLE reaction_claims (
        profile_id TEXT NOT NULL,
        tweet_id TEXT NOT NULL,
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
        error TEXT NOT NULL DEFAULT '',
        updated_at INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (profile_id, tweet_id)
    )""",
    """CREATE TABLE reaction_optouts (
        profile_id TEXT NOT NULL,
        kind TEXT NOT NULL,
        value TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        seq INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (profile_id, kind, value)
    )""",
    """CREATE TABLE reaction_audit (
        profile_id TEXT NOT NULL,
        id INTEGER NOT NULL,
        ts INTEGER NOT NULL,
        tweet_id TEXT NOT NULL DEFAULT '',
        action TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT '',
        actor TEXT NOT NULL DEFAULT '',
        detail TEXT NOT NULL DEFAULT '',
        PRIMARY KEY (profile_id, id)
    )""",
    """CREATE TABLE store_audit (
        profile_id TEXT NOT NULL,
        id INTEGER NOT NULL,
        ts INTEGER NOT NULL,
        action TEXT NOT NULL,
        detail TEXT NOT NULL DEFAULT '',
        PRIMARY KEY (profile_id, id)
    )""",
    """CREATE TABLE migration_imports (
        profile_id TEXT NOT NULL,
        source TEXT NOT NULL,
        source_sha256 TEXT NOT NULL,
        row_counts_json TEXT NOT NULL DEFAULT '{}',
        imported_at INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (profile_id, source)
    )""",
    """CREATE TABLE leases (
        profile_id TEXT NOT NULL,
        lease_name TEXT NOT NULL,
        owner TEXT NOT NULL,
        fencing_token INTEGER NOT NULL,
        expires_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (profile_id, lease_name)
    )""",
    "CREATE INDEX idx_reply_claims_event ON reply_claims(profile_id, event_uuid)",
    "CREATE INDEX idx_approval_requests_status ON approval_requests(profile_id, status, id)",
    "CREATE INDEX idx_approval_deliveries_request ON approval_deliveries(profile_id, request_id, id)",
    "CREATE INDEX idx_approval_deliveries_lookup ON approval_deliveries(profile_id, platform, chat_id, message_id, status)",
    "CREATE INDEX idx_reaction_claims_day ON reaction_claims(profile_id, day)",
)

_INGRESS_DDL = (
    """CREATE TABLE ingress_events (
        profile_id TEXT NOT NULL,
        queue_id INTEGER NOT NULL,
        event_uuid TEXT NOT NULL DEFAULT '',
        event_type TEXT NOT NULL DEFAULT '',
        tweet_id TEXT NOT NULL DEFAULT '',
        author_id TEXT NOT NULL DEFAULT '',
        author_username TEXT NOT NULL DEFAULT '',
        conversation_id TEXT NOT NULL DEFAULT '',
        action_key TEXT NOT NULL DEFAULT '',
        source TEXT NOT NULL DEFAULT '',
        payload_kind TEXT NOT NULL DEFAULT 'activity_event',
        payload_json TEXT NOT NULL DEFAULT '{}',
        payload_bytes INTEGER NOT NULL DEFAULT 0,
        payload_sha256 TEXT NOT NULL DEFAULT '',
        schema_version INTEGER NOT NULL DEFAULT 1,
        status TEXT NOT NULL DEFAULT 'pending',
        attempts INTEGER NOT NULL DEFAULT 0,
        max_attempts INTEGER NOT NULL DEFAULT 5,
        available_at INTEGER NOT NULL DEFAULT 0,
        lease_owner TEXT NOT NULL DEFAULT '',
        fencing_token INTEGER NOT NULL DEFAULT 0,
        claimed_at INTEGER,
        lease_expires_at INTEGER,
        dispatch_started INTEGER NOT NULL DEFAULT 0,
        dispatch_started_at INTEGER,
        completed_at INTEGER,
        terminal_reason TEXT NOT NULL DEFAULT '',
        last_error TEXT NOT NULL DEFAULT '',
        created_at INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (profile_id, queue_id)
    )""",
    """CREATE UNIQUE INDEX ux_ingress_events_event_uuid
        ON ingress_events(profile_id, event_uuid)
        WHERE event_uuid <> ''""",
    """CREATE UNIQUE INDEX ux_ingress_events_tweet
        ON ingress_events(profile_id, tweet_id)
        WHERE tweet_id <> ''""",
    """CREATE UNIQUE INDEX ux_ingress_events_action
        ON ingress_events(profile_id, action_key)
        WHERE action_key <> ''""",
    """CREATE INDEX idx_ingress_events_claim
        ON ingress_events(profile_id, status, available_at, queue_id)""",
    """CREATE INDEX idx_ingress_events_lease
        ON ingress_events(profile_id, status, lease_expires_at)""",
    """CREATE INDEX idx_ingress_events_created
        ON ingress_events(profile_id, created_at)""",
    """CREATE TABLE ingress_dedupe (
        profile_id TEXT NOT NULL,
        kind TEXT NOT NULL,
        value TEXT NOT NULL,
        queue_id INTEGER NOT NULL,
        created_at INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (profile_id, kind, value)
    )""",
    """CREATE INDEX idx_ingress_dedupe_created
        ON ingress_dedupe(profile_id, created_at)""",
    """CREATE TABLE ingress_audit (
        profile_id TEXT NOT NULL,
        audit_id INTEGER NOT NULL,
        ts INTEGER NOT NULL DEFAULT 0,
        action TEXT NOT NULL DEFAULT '',
        source TEXT NOT NULL DEFAULT '',
        queue_id INTEGER,
        event_uuid TEXT NOT NULL DEFAULT '',
        event_type TEXT NOT NULL DEFAULT '',
        tweet_id TEXT NOT NULL DEFAULT '',
        reason_code TEXT NOT NULL DEFAULT '',
        detail TEXT NOT NULL DEFAULT '',
        payload_bytes INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (profile_id, audit_id)
    )""",
    """CREATE INDEX idx_ingress_audit_ts
        ON ingress_audit(profile_id, ts)""",
)

_CLAIM_LEASE_DDL = (
    "ALTER TABLE reply_claims ADD COLUMN lease_queue_id INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE reply_claims ADD COLUMN lease_owner TEXT NOT NULL DEFAULT ''",
    "ALTER TABLE reply_claims ADD COLUMN lease_fencing_token INTEGER NOT NULL DEFAULT 0",
)

_RATE_LIMIT_DDL = (
    """CREATE TABLE x_rate_buckets (
        profile_id TEXT NOT NULL,
        app_id TEXT NOT NULL,
        scope TEXT NOT NULL,
        subject_id TEXT NOT NULL,
        bucket_key TEXT NOT NULL,
        window_seconds INTEGER NOT NULL,
        capacity REAL NOT NULL,
        tokens REAL NOT NULL,
        updated_at INTEGER NOT NULL DEFAULT 0,
        reset_at INTEGER NOT NULL DEFAULT 0,
        blocked_until INTEGER NOT NULL DEFAULT 0,
        consecutive_429 INTEGER NOT NULL DEFAULT 0,
        total_429 INTEGER NOT NULL DEFAULT 0,
        total_backoff_seconds REAL NOT NULL DEFAULT 0,
        last_status INTEGER NOT NULL DEFAULT 0,
        last_endpoint TEXT NOT NULL DEFAULT '',
        pause_reason TEXT NOT NULL DEFAULT '',
        PRIMARY KEY (profile_id, app_id, scope, subject_id, bucket_key, window_seconds)
    )""",
    """CREATE INDEX idx_x_rate_buckets_endpoint
        ON x_rate_buckets(profile_id, last_endpoint)""",
    """CREATE TABLE x_rate_reservations (
        profile_id TEXT NOT NULL,
        reservation_id TEXT NOT NULL,
        account_id TEXT NOT NULL,
        app_id TEXT NOT NULL,
        action TEXT NOT NULL,
        endpoint_key TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'reserved',
        fencing_token INTEGER NOT NULL DEFAULT 0,
        created_at INTEGER NOT NULL DEFAULT 0,
        expires_at INTEGER NOT NULL DEFAULT 0,
        finished_at INTEGER,
        observed_status INTEGER,
        PRIMARY KEY (profile_id, reservation_id)
    )""",
    """CREATE INDEX idx_x_rate_reservations_status
        ON x_rate_reservations(profile_id, status, created_at)""",
    """CREATE TABLE x_rate_audit (
        profile_id TEXT NOT NULL,
        audit_id INTEGER NOT NULL,
        ts INTEGER NOT NULL DEFAULT 0,
        action TEXT NOT NULL DEFAULT '',
        kind TEXT NOT NULL DEFAULT '',
        endpoint_key TEXT NOT NULL DEFAULT '',
        account_id TEXT NOT NULL DEFAULT '',
        app_id TEXT NOT NULL DEFAULT '',
        scope TEXT NOT NULL DEFAULT '',
        window_seconds INTEGER NOT NULL DEFAULT 0,
        status INTEGER,
        PRIMARY KEY (profile_id, audit_id)
    )""",
    """CREATE INDEX idx_x_rate_audit_ts
        ON x_rate_audit(profile_id, ts)""",
)

_MIGRATIONS = (
    {"version": 1, "name": "base_store", "statements": _BASE_DDL},
    {"version": 2, "name": "ingress_queue", "statements": _INGRESS_DDL},
    {
        "version": 3,
        "name": "reply_claim_lease_fencing",
        "statements": _CLAIM_LEASE_DDL,
    },
    {"version": 4, "name": "x_rate_limit", "statements": _RATE_LIMIT_DDL},
)


def _ddl_sha256(statements) -> str:
    canonical = "\n".join(" ".join(str(s).split()) for s in statements)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


MIGRATIONS = tuple(
    {
        "version": int(item["version"]),
        "name": str(item["name"]),
        "statements": tuple(item["statements"]),
        "ddl_sha256": _ddl_sha256(item["statements"]),
    }
    for item in _MIGRATIONS
)


def _canonical_json(value) -> str:
    try:
        return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    except (TypeError, ValueError):
        return "{}"


def _utc_day(ts) -> str:
    return time.strftime("%Y-%m-%d", time.gmtime(int(ts)))


def _sha256_file(path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _normalize_author(value) -> str:
    return str(value or "").strip().lower().lstrip("@")


def _valid_day(value) -> str:
    text = str(value or "").strip()
    if len(text) != 10:
        return ""
    try:
        datetime.date.fromisoformat(text)
    except ValueError:
        return ""
    return text


@contextlib.contextmanager
def _open_lock(state_dir, *, exclusive=True, timeout_ms=5000):
    """Cross-process/thread store lock: exclusive for open/restore, shared for IO."""
    path = os.path.join(state_dir, ".xbot_store.open.lock")
    fd = None
    try:
        fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
        with contextlib.suppress(OSError):
            os.chmod(path, 0o600)
        mode = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
        if timeout_ms is None:
            timeout_ms = 5000
        deadline = time.monotonic() + max(0, int(timeout_ms)) / 1000.0
        while True:
            try:
                fcntl.flock(fd, mode | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    os.close(fd)
                    fd = None
                    raise StoreError("store lock timeout")
                time.sleep(0.01)
        yield
    finally:
        if fd is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)


def _require_le(directory: str, source: str):
    required = {
        "requests": {
            "id",
            "request_id",
            "kind",
            "status",
            "tweet_id",
            "event_uuid",
            "author_id",
            "author_username",
            "conversation_id",
            "trigger",
            "summary_json",
            "meta_json",
            "rubric_version",
            "created_at",
            "expires_at",
            "decided_at",
            "decided_action",
            "decided_by_platform",
            "decided_by_user_id",
            "decided_by_chat_id",
            "delivery_owner",
            "dispatch_claimed_at",
            "dispatch_owner",
            "dispatch_result",
            "error",
        },
        "deliveries": {
            "id",
            "request_id",
            "platform",
            "chat_id",
            "message_id",
            "status",
            "error",
            "created_at",
        },
        "dedupe": {"kind", "value", "created_at"},
        "audit": {
            "id",
            "ts",
            "request_id",
            "action",
            "actor_platform",
            "actor_user_id",
            "actor_chat_id",
            "detail",
        },
        "like_claims": {
            "tweet_id",
            "status",
            "author_id",
            "author_username",
            "day",
            "claimed_at",
            "posted_at",
            "undo_deadline",
            "decision",
            "confidence",
            "reason_code",
            "reason",
            "rubric_version",
            "rubric_sha256",
            "error",
        },
        "like_optout": {"kind", "value", "created_at"},
        "like_audit": {"id", "ts", "tweet_id", "action", "status", "actor", "detail"},
    }
    for table, columns in required.items():
        if table not in directory:
            continue
        missing = columns - directory[table]
        if missing:
            raise StoreError(f"legacy {source} schema ambiguous: {table} missing columns")


def _read_legacy_sqlite(path: str, source: str):
    """Read a legacy SQLite DB via read-only backup into memory and return tables."""
    abs_path = os.path.abspath(path)
    uri = "file:" + urllib.parse.quote(abs_path, safe="/") + "?mode=ro"
    mem = sqlite3.connect(":memory:")
    mem.row_factory = sqlite3.Row
    src = None
    try:
        src = sqlite3.connect(uri, uri=True, timeout=5.0)
        src.backup(mem)
    except sqlite3.Error as exc:
        mem.close()
        raise StoreError(f"legacy {source} is corrupt or unreadable") from exc
    finally:
        if src is not None:
            with contextlib.suppress(Exception):
                src.close()
    try:
        tables = [
            str(row[0])
            for row in mem.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        ]
        info = {}
        for table in tables:
            info[table] = {
                str(row[1])
                for row in mem.execute(f"PRAGMA table_info({table})").fetchall()
            }
        if source == "approvals.sqlite3":
            required = {"requests", "deliveries", "dedupe", "audit"}
        elif source == "reactions.sqlite3":
            required = {"like_claims", "like_optout", "like_audit"}
        else:
            required = set()
        missing_tables = required - set(tables)
        if missing_tables:
            raise StoreError(f"legacy {source} schema ambiguous: missing tables")
        _require_le(info, source)
        data = {}
        for table in required:
            data[table] = [dict(row) for row in mem.execute(f"SELECT * FROM {table}").fetchall()]
        return data
    except sqlite3.Error as exc:
        raise StoreError(f"legacy {source} schema unreadable") from exc
    finally:
        mem.close()


class SqliteStore(XbotStore):
    def __init__(
        self,
        state_dir: str,
        profile_home: str | None,
        now_fn,
        busy_timeout_ms: int | None = None,
    ):
        self.state_dir = os.path.abspath(os.path.expanduser(str(state_dir)))
        self.profile_home = profile_home
        self.db_path = os.path.join(self.state_dir, "xbot.sqlite3")
        self.now_fn = now_fn
        self.busy_timeout_ms = (
            max(1, int(busy_timeout_ms)) if busy_timeout_ms is not None else 5000
        )
        self.profile_key = hashlib.sha256(
            os.path.realpath(self.state_dir).encode("utf-8")
        ).hexdigest()
        self.profile_id = self.profile_key
        self._prepare()

    # ── connection / schema ────────────────────────────────────────────────
    def now(self) -> int:
        if callable(self.now_fn):
            return int(self.now_fn())
        return int(time.time())

    def _connect(
        self, *, wal: bool = False, busy_timeout_ms: int | None = None
    ) -> sqlite3.Connection:
        timeout_ms = (
            self.busy_timeout_ms
            if busy_timeout_ms is None
            else max(1, int(busy_timeout_ms))
        )
        try:
            conn = sqlite3.connect(
                self.db_path,
                timeout=max(0.001, timeout_ms / 1000.0),
                isolation_level=None,
            )
        except sqlite3.Error as exc:
            raise StoreError("store database open failed") from exc
        conn.row_factory = sqlite3.Row
        try:
            conn.execute(f"PRAGMA busy_timeout={timeout_ms}")
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("SELECT count(*) FROM sqlite_master").fetchone()
            conn.execute("PRAGMA synchronous=FULL")
            if wal:
                conn.execute("PRAGMA journal_mode=WAL")
        except sqlite3.Error as exc:
            with contextlib.suppress(Exception):
                conn.close()
            raise StoreError("store database is corrupt or unreadable") from exc
        return conn

    @contextlib.contextmanager
    def transaction(self, *, timeout_ms=None):
        effective_ms = (
            self.busy_timeout_ms if timeout_ms is None else max(1, int(timeout_ms))
        )
        with _open_lock(
            self.state_dir,
            exclusive=False,
            timeout_ms=effective_ms,
        ):
            conn = self._connect(busy_timeout_ms=effective_ms)
            try:
                conn.execute("BEGIN IMMEDIATE")
                yield conn
                conn.execute("COMMIT")
            except StoreError:
                with contextlib.suppress(Exception):
                    conn.execute("ROLLBACK")
                raise
            except sqlite3.OperationalError as exc:
                with contextlib.suppress(Exception):
                    conn.execute("ROLLBACK")
                text = str(exc).lower()
                if "locked" in text or "busy" in text:
                    raise StoreError("store lock timeout") from exc
                raise StoreError("store transaction failed") from exc
            except sqlite3.DatabaseError as exc:
                with contextlib.suppress(Exception):
                    conn.execute("ROLLBACK")
                raise StoreError("store database error") from exc
            except BaseException:
                with contextlib.suppress(Exception):
                    conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    @contextlib.contextmanager
    def read(self, *, timeout_ms=None):
        effective_ms = (
            self.busy_timeout_ms if timeout_ms is None else max(1, int(timeout_ms))
        )
        with _open_lock(
            self.state_dir,
            exclusive=False,
            timeout_ms=effective_ms,
        ):
            conn = self._connect(busy_timeout_ms=effective_ms)
            try:
                yield conn
            except sqlite3.DatabaseError as exc:
                raise StoreError("store database error") from exc
            finally:
                conn.close()

    def _prepare(self) -> None:
        os.makedirs(self.state_dir, mode=0o700, exist_ok=True)
        with contextlib.suppress(OSError):
            os.chmod(self.state_dir, 0o700)
        with _open_lock(self.state_dir, timeout_ms=self.busy_timeout_ms):
            conn = None
            try:
                conn = self._connect(wal=True)
                self._apply_migrations(conn)
                self._bind_profile(conn)
                with contextlib.suppress(OSError):
                    os.chmod(self.db_path, 0o600)
                self._check_and_import_legacy(conn)
            except StoreError:
                raise
            except sqlite3.DatabaseError as exc:
                raise StoreError("store database error") from exc
            finally:
                if conn is not None:
                    conn.close()
            with contextlib.suppress(OSError):
                os.chmod(self.db_path, 0o600)

    def _apply_migrations(self, conn) -> None:
        now = self.now()
        table_exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_migrations'"
        ).fetchone()
        known = {m["version"]: m for m in MIGRATIONS}
        if table_exists:
            rows = conn.execute(
                "SELECT version, name, ddl_sha256 FROM schema_migrations ORDER BY version"
            ).fetchall()
            stored_versions = [int(row["version"]) for row in rows]
            expected_prefix = [m["version"] for m in MIGRATIONS[: len(rows)]]
            if stored_versions != expected_prefix:
                raise StoreError("unknown or ambiguous schema migration state")
            for row in rows:
                migration = known.get(int(row["version"]))
                if migration is None:
                    raise StoreError("unknown newer schema migration")
                if (
                    str(row["name"]) != migration["name"]
                    or str(row["ddl_sha256"]) != migration["ddl_sha256"]
                ):
                    raise StoreError("schema migration checksum mismatch")
            pending = [m for m in MIGRATIONS if m["version"] > max(stored_versions or [0])]
        else:
            existing = [
                str(r[0])
                for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            ]
            if existing:
                raise StoreError("unknown schema without migrations table")
            pending = list(MIGRATIONS)
        if not pending:
            return
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS schema_migrations ("
                "version INTEGER PRIMARY KEY, name TEXT NOT NULL,"
                " ddl_sha256 TEXT NOT NULL, applied_at INTEGER NOT NULL DEFAULT 0)"
            )
            for migration in pending:
                for statement in migration["statements"]:
                    conn.execute(statement)
                conn.execute(
                    "INSERT INTO schema_migrations(version, name, ddl_sha256, applied_at)"
                    " VALUES(?,?,?,?)",
                    (
                        migration["version"],
                        migration["name"],
                        migration["ddl_sha256"],
                        now,
                    ),
                )
            conn.execute("COMMIT")
        except BaseException:
            with contextlib.suppress(Exception):
                conn.execute("ROLLBACK")
            raise

    def _bind_profile(self, conn) -> None:
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                "SELECT value FROM meta WHERE key='profile_key' LIMIT 1"
            ).fetchone()
            if row is not None:
                if str(row["value"]) != self.profile_key:
                    conn.execute("ROLLBACK")
                    raise StoreError("profile key mismatch")
                if not conn.execute(
                    "SELECT 1 FROM meta WHERE profile_id=? AND key='profile_key'",
                    (self.profile_id,),
                ).fetchone():
                    conn.execute(
                        "INSERT INTO meta(profile_id, key, value)"
                        " VALUES(?,?,?)",
                        (self.profile_id, "profile_key", self.profile_key),
                    )
            else:
                conn.execute(
                    "INSERT INTO meta(profile_id, key, value) VALUES(?,?,?)",
                    (self.profile_id, "profile_key", self.profile_key),
                )
            conn.execute("COMMIT")
        except StoreError:
            raise
        except BaseException:
            with contextlib.suppress(Exception):
                conn.execute("ROLLBACK")
            raise

    # ── sequences / counters ────────────────────────────────────────────────
    def _next_seq(self, conn, name: str) -> int:
        row = conn.execute(
            "SELECT value FROM sequences WHERE profile_id=? AND name=?",
            (self.profile_id, str(name)),
        ).fetchone()
        if row is None:
            value = 1
            conn.execute(
                "INSERT INTO sequences(profile_id, name, value) VALUES(?,?,?)",
                (self.profile_id, str(name), value),
            )
        else:
            value = int(row["value"]) + 1
            conn.execute(
                "UPDATE sequences SET value=? WHERE profile_id=? AND name=?",
                (value, self.profile_id, str(name)),
            )
        return value

    def _set_seq_at_least(self, conn, name: str, value: int) -> None:
        row = conn.execute(
            "SELECT value FROM sequences WHERE profile_id=? AND name=?",
            (self.profile_id, str(name)),
        ).fetchone()
        current = int(row["value"]) if row is not None else 0
        if int(value) > current:
            if row is None:
                conn.execute(
                    "INSERT INTO sequences(profile_id, name, value) VALUES(?,?,?)",
                    (self.profile_id, str(name), int(value)),
                )
            else:
                conn.execute(
                    "UPDATE sequences SET value=? WHERE profile_id=? AND name=?",
                    (int(value), self.profile_id, str(name)),
                )

    def _increment_usage(self, conn, scope, day, subject, delta) -> None:
        row = conn.execute(
            "SELECT count FROM usage_counters"
            " WHERE profile_id=? AND scope=? AND day=? AND subject=?",
            (self.profile_id, scope, day, str(subject or "")),
        ).fetchone()
        new_value = (int(row["count"]) if row is not None else 0) + int(delta)
        if new_value < 0:
            new_value = 0
        if row is None:
            conn.execute(
                "INSERT INTO usage_counters"
                "(profile_id, scope, day, subject, count) VALUES(?,?,?,?,?)",
                (self.profile_id, scope, day, str(subject or ""), new_value),
            )
        else:
            conn.execute(
                "UPDATE usage_counters SET count=?"
                " WHERE profile_id=? AND scope=? AND day=? AND subject=?",
                (new_value, self.profile_id, scope, day, str(subject or "")),
            )

    def usage_count(self, scope: str, subject: str = "", day: str | None = None) -> int:
        if day is None:
            day = _utc_day(self.now())
        with self.read() as conn:
            row = conn.execute(
                "SELECT count FROM usage_counters"
                " WHERE profile_id=? AND scope=? AND day=? AND subject=?",
                (self.profile_id, str(scope), str(day), str(subject or "")),
            ).fetchone()
            return int(row["count"]) if row is not None else 0

    def _set_cooldown(self, conn, scope, subject, last_at) -> None:
        row = conn.execute(
            "SELECT 1 FROM cooldown_state"
            " WHERE profile_id=? AND scope=? AND subject=?",
            (self.profile_id, str(scope), str(subject or "")),
        ).fetchone()
        if row is None:
            conn.execute(
                "INSERT INTO cooldown_state"
                "(profile_id, scope, subject, last_at) VALUES(?,?,?,?)",
                (self.profile_id, str(scope), str(subject or ""), int(last_at or 0)),
            )
        else:
            conn.execute(
                "UPDATE cooldown_state SET last_at=?"
                " WHERE profile_id=? AND scope=? AND subject=?",
                (int(last_at or 0), self.profile_id, str(scope), str(subject or "")),
            )

    def _get_cooldown(self, conn, scope, subject) -> int:
        row = conn.execute(
            "SELECT last_at FROM cooldown_state"
            " WHERE profile_id=? AND scope=? AND subject=?",
            (self.profile_id, str(scope), str(subject or "")),
        ).fetchone()
        return int(row["last_at"]) if row is not None else 0

    def _prune_event_dedupe(self, conn) -> None:
        conn.execute(
            "DELETE FROM event_dedupe WHERE profile_id=? AND seq NOT IN ("
            "SELECT seq FROM event_dedupe WHERE profile_id=?"
            " ORDER BY seq DESC LIMIT ?)",
            (self.profile_id, self.profile_id, MAX_EVENT_DEDUPE),
        )

    def _prune_original_recent(self, conn) -> None:
        conn.execute(
            "DELETE FROM original_recent WHERE profile_id=? AND seq NOT IN ("
            "SELECT seq FROM original_recent WHERE profile_id=?"
            " ORDER BY seq DESC LIMIT ?)",
            (self.profile_id, self.profile_id, MAX_ORIGINAL_RECENT),
        )

    def _prune_reply_claims(self, conn) -> None:
        """Bound terminal/replied claims while never pruning active claims."""
        conn.execute(
            "DELETE FROM reply_claims WHERE profile_id=?"
            " AND status IN ('replied','direct_replied','failed')"
            " AND seq NOT IN (SELECT seq FROM reply_claims WHERE profile_id=?"
            " AND status IN ('replied','direct_replied','failed')"
            " ORDER BY seq DESC LIMIT ?)",
            (self.profile_id, self.profile_id, MAX_REPLY_IDS),
        )

    def _prune_reaction_claims(self, conn, limit=None) -> None:
        limit = max(1, int(MAX_REACTION_CLAIMS if limit is None else limit))
        conn.execute(
            "DELETE FROM reaction_claims WHERE profile_id=?"
            " AND status IN ('posted','failed','undone')"
            " AND tweet_id NOT IN (SELECT tweet_id FROM reaction_claims"
            " WHERE profile_id=? ORDER BY claimed_at DESC, tweet_id DESC LIMIT ?)",
            (self.profile_id, self.profile_id, limit),
        )

    def _prune_reaction_optouts(self, conn, limit=None) -> None:
        limit = max(1, int(MAX_REACTION_OPTOUTS if limit is None else limit))
        conn.execute(
            "DELETE FROM reaction_optouts WHERE profile_id=? AND seq NOT IN ("
            "SELECT seq FROM reaction_optouts WHERE profile_id=?"
            " ORDER BY seq DESC LIMIT ?)",
            (self.profile_id, self.profile_id, limit),
        )

    def _prune_usage_counters(self, conn, today: str) -> None:
        day_text = _valid_day(today)
        if not day_text:
            return
        cutoff = (
            datetime.date.fromisoformat(day_text)
            - datetime.timedelta(days=MAX_USAGE_DAYS)
        ).isoformat()
        conn.execute(
            "DELETE FROM usage_counters WHERE profile_id=?"
            " AND (day='' OR day < ?)",
            (self.profile_id, cutoff),
        )

    def _run_count_tx(self, conn, run_key, now: int) -> int:
        conn.execute(
            "DELETE FROM run_usage WHERE profile_id=? AND updated_at < ?",
            (self.profile_id, now - RUN_USAGE_TTL_SECONDS),
        )
        row = conn.execute(
            "SELECT count FROM run_usage WHERE profile_id=? AND run_key=?",
            (self.profile_id, str(run_key)),
        ).fetchone()
        return int(row["count"]) if row is not None else 0

    def _bump_run_usage_tx(self, conn, run_key, now: int) -> int:
        count = self._run_count_tx(conn, run_key, now)
        new_count = count + 1
        existing = conn.execute(
            "SELECT 1 FROM run_usage WHERE profile_id=? AND run_key=?",
            (self.profile_id, str(run_key)),
        ).fetchone()
        if existing is None:
            conn.execute(
                "INSERT INTO run_usage(profile_id, run_key, count, updated_at)"
                " VALUES(?,?,?,?)",
                (self.profile_id, str(run_key), new_count, now),
            )
        else:
            conn.execute(
                "UPDATE run_usage SET count=?, updated_at=?"
                " WHERE profile_id=? AND run_key=?",
                (new_count, now, self.profile_id, str(run_key)),
            )
        conn.execute(
            "DELETE FROM run_usage WHERE profile_id=? AND run_key NOT IN ("
            "SELECT run_key FROM run_usage WHERE profile_id=?"
            " ORDER BY updated_at DESC, run_key DESC LIMIT ?)",
            (self.profile_id, self.profile_id, MAX_RUN_KEYS),
        )
        return new_count

    def get_run_usage(self, run_key, now=None) -> int:
        if not run_key:
            return 0
        now = self.now() if now is None else int(now)
        with self.read() as conn:
            row = conn.execute(
                "SELECT count FROM run_usage"
                " WHERE profile_id=? AND run_key=? AND updated_at >= ?",
                (self.profile_id, str(run_key), now - RUN_USAGE_TTL_SECONDS),
            ).fetchone()
            return int(row["count"]) if row is not None else 0

    # ── profile key values / event dedupe ───────────────────────────────────
    def get_since_id(self):
        with self.read() as conn:
            row = conn.execute(
                "SELECT value FROM state_kv WHERE profile_id=? AND key='since_id'",
                (self.profile_id,),
            ).fetchone()
            return str(row["value"]) if row is not None and str(row["value"]) != "" else None

    def advance_since_id(self, max_id, now=None) -> None:
        if max_id is None:
            return
        now = self.now() if now is None else int(now)
        new_value = str(max_id)
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT value FROM state_kv WHERE profile_id=? AND key='since_id'",
                (self.profile_id,),
            ).fetchone()
            if row is not None:
                old = str(row["value"] or "")
                try:
                    if old != "" and int(new_value) <= int(old):
                        return
                except (TypeError, ValueError):
                    pass
            if row is None:
                conn.execute(
                    "INSERT INTO state_kv(profile_id, key, value, updated_at)"
                    " VALUES(?,?,?,?)",
                    (self.profile_id, "since_id", new_value, now),
                )
            else:
                conn.execute(
                    "UPDATE state_kv SET value=?, updated_at=?"
                    " WHERE profile_id=? AND key='since_id'",
                    (new_value, now, self.profile_id),
                )

    def has_event(self, event_uuid) -> bool:
        eid = str(event_uuid or "")
        if not eid:
            return False
        with self.read() as conn:
            return (
                conn.execute(
                    "SELECT 1 FROM event_dedupe"
                    " WHERE profile_id=? AND event_uuid=?",
                    (self.profile_id, eid),
                ).fetchone()
                is not None
            )

    def remember_event(self, event_uuid, now=None) -> None:
        eid = str(event_uuid or "")
        if not eid:
            return
        now = self.now() if now is None else int(now)
        with self.transaction() as conn:
            if conn.execute(
                "SELECT 1 FROM event_dedupe WHERE profile_id=? AND event_uuid=?",
                (self.profile_id, eid),
            ).fetchone():
                return
            conn.execute(
                "INSERT INTO event_dedupe(profile_id, event_uuid, created_at, seq)"
                " VALUES(?,?,?,?)",
                (self.profile_id, eid, now, self._next_seq(conn, "event_dedupe")),
            )
            self._prune_event_dedupe(conn)

    # ── reply claims ────────────────────────────────────────────────────────
    def get_reply_claim(self, tweet_id):
        tid = str(tweet_id or "")
        with self.read() as conn:
            row = conn.execute(
                "SELECT * FROM reply_claims WHERE profile_id=? AND tweet_id=?",
                (self.profile_id, tid),
            ).fetchone()
            return dict(row) if row is not None else None

    def reply_status(self, tweet_id) -> str:
        row = self.get_reply_claim(tweet_id)
        if row is None:
            return ""
        if str(row.get("status") or "") in ("replied", "direct_replied"):
            return "already_replied"
        return "already_claimed"

    def is_replied(self, tweet_id) -> bool:
        return self.reply_status(tweet_id) == "already_replied"

    def is_claimed(self, tweet_id) -> bool:
        row = self.get_reply_claim(tweet_id)
        return row is not None and str(row.get("status") or "") not in (
            "replied",
            "direct_replied",
        )

    def is_taken(self, tweet_id) -> bool:
        return self.get_reply_claim(tweet_id) is not None

    def _ingress_lease_guard_tx(
        self,
        conn,
        tweet_id,
        lease_queue_id,
        lease_owner,
        lease_fencing_token,
        now,
        *,
        allow_expired=False,
        allow_dispatched=False,
    ) -> bool:
        """Prove the ingress queue row still belongs to this lease/fence."""
        try:
            qid = int(lease_queue_id)
            token = int(lease_fencing_token)
        except (TypeError, ValueError):
            return False
        owner = str(lease_owner or "").strip()[:256]
        if qid <= 0 or not owner or token <= 0:
            return False
        sql = (
            "SELECT 1 FROM ingress_events WHERE profile_id=? AND queue_id=?"
            " AND tweet_id=? AND status='leased' AND lease_owner=?"
            " AND fencing_token=?"
        )
        params: list[Any] = [self.profile_id, qid, str(tweet_id or ""), owner, token]
        if not allow_dispatched:
            sql += " AND dispatch_started=0"
        if allow_expired:
            sql += " AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?"
        else:
            sql += " AND lease_expires_at IS NOT NULL AND lease_expires_at > ?"
        params.append(int(now))
        return conn.execute(sql, tuple(params)).fetchone() is not None

    def _event_uuid_conflict_tx(self, conn, event_uuid, tweet_id) -> bool:
        """True when an event UUID already belongs to another tweet/action."""
        eid = str(event_uuid or "")
        tid = str(tweet_id or "")
        if not eid:
            return False
        if conn.execute(
            "SELECT 1 FROM reply_claims WHERE profile_id=? AND event_uuid=?"
            " AND tweet_id<>?",
            (self.profile_id, eid, tid),
        ).fetchone():
            return True
        if conn.execute(
            "SELECT 1 FROM event_dedupe WHERE profile_id=? AND event_uuid=?",
            (self.profile_id, eid),
        ).fetchone():
            return conn.execute(
                "SELECT 1 FROM reply_claims WHERE profile_id=? AND tweet_id=?"
                " AND event_uuid=?",
                (self.profile_id, tid, eid),
            ).fetchone() is None
        return False

    def claim_mention(
        self,
        tweet_id,
        *,
        author="",
        event_uuid="",
        max_day=None,
        max_user_day=None,
        now=None,
        lease_queue_id=None,
        lease_owner="",
        lease_fencing_token=None,
    ) -> ClaimResult:
        tid = str(tweet_id or "").strip()
        if not tid:
            return ClaimResult(False, "missing_tweet_id")
        author_n = _normalize_author(author)
        eid = str(event_uuid or "")
        now = self.now() if now is None else int(now)
        day = _utc_day(now)
        lease_requested = bool(
            lease_queue_id not in (None, "", 0, "0")
            or str(lease_owner or "").strip()
            or lease_fencing_token not in (None, "", 0, "0")
        )
        with self.transaction() as conn:
            if lease_requested:
                if not self._ingress_lease_guard_tx(
                    conn,
                    tid,
                    lease_queue_id,
                    lease_owner,
                    lease_fencing_token,
                    now,
                    allow_expired=False,
                ):
                    return ClaimResult(False, "lease_lost")
                lqid = int(lease_queue_id)
                lowner = str(lease_owner or "").strip()[:256]
                ltoken = int(lease_fencing_token)
            else:
                lqid = 0
                lowner = ""
                ltoken = 0
            existing = conn.execute(
                "SELECT status FROM reply_claims WHERE profile_id=? AND tweet_id=?",
                (self.profile_id, tid),
            ).fetchone()
            if existing is not None:
                return ClaimResult(False, "already_claimed", str(existing["status"]))
            if eid and conn.execute(
                "SELECT 1 FROM event_dedupe WHERE profile_id=? AND event_uuid=?",
                (self.profile_id, eid),
            ).fetchone():
                return ClaimResult(False, "duplicate_event")
            if max_day is not None:
                global_count = self._usage_tx(conn, "reply", day, "")
                if int(max_day) <= 0 or global_count >= int(max_day):
                    return ClaimResult(False, "daily_reply_cap")
            if max_user_day is not None and author_n:
                user_count = self._usage_tx(conn, "reply", day, author_n)
                if int(max_user_day) <= 0 or user_count >= int(max_user_day):
                    return ClaimResult(False, "per_user_reply_cap")
            conn.execute(
                "INSERT INTO reply_claims(profile_id, tweet_id, kind, status, author,"
                " event_uuid, request_id, day, counted, send_started, reply_id, direct,"
                " claimed_at, created_at, updated_at, seq, lease_queue_id,"
                " lease_owner, lease_fencing_token)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    self.profile_id,
                    tid,
                    "mention",
                    "claimed",
                    author_n,
                    eid,
                    "",
                    day,
                    1,
                    0,
                    "",
                    0,
                    now,
                    now,
                    now,
                    self._next_seq(conn, "reply_claim"),
                    lqid,
                    lowner,
                    ltoken,
                ),
            )
            if eid:
                conn.execute(
                    "INSERT INTO event_dedupe(profile_id, event_uuid, created_at, seq)"
                    " VALUES(?,?,?,?)",
                    (self.profile_id, eid, now, self._next_seq(conn, "event_dedupe")),
                )
                self._prune_event_dedupe(conn)
            self._increment_usage(conn, "reply", day, "", 1)
            if author_n:
                self._increment_usage(conn, "reply", day, author_n, 1)
            self._prune_usage_counters(conn, day)
        return ClaimResult(True, "")

    def _usage_tx(self, conn, scope, day, subject) -> int:
        row = conn.execute(
            "SELECT count FROM usage_counters"
            " WHERE profile_id=? AND scope=? AND day=? AND subject=?",
            (self.profile_id, scope, day, str(subject or "")),
        ).fetchone()
        return int(row["count"]) if row is not None else 0

    def ensure_send_claim(
        self,
        tweet_id,
        author="",
        max_day=None,
        max_user_day=None,
        now=None,
        event_uuid="",
    ):
        tid = str(tweet_id or "").strip()
        if not tid:
            return False, "missing tweet id"
        author_n = _normalize_author(author)
        eid = str(event_uuid or "")
        now = self.now() if now is None else int(now)
        day = _utc_day(now)
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM reply_claims WHERE profile_id=? AND tweet_id=?",
                (self.profile_id, tid),
            ).fetchone()
            if row is not None:
                status = str(row["status"] or "")
                kind = str(row["kind"] or "mention")
                if status in ("replied", "direct_replied") or int(row["direct"] or 0):
                    return False, "already replied to this mention"
                if kind != "mention":
                    return False, "reply claimed by another path"
                if status == "failed":
                    return False, "reply already in progress or attempted"
                if int(row["send_started"] or 0) or status != "claimed":
                    return False, "reply already in progress or attempted"
                if eid and self._event_uuid_conflict_tx(conn, eid, tid):
                    return False, "duplicate_event"
                conn.execute(
                    "UPDATE reply_claims SET send_started=1, updated_at=?"
                    " WHERE profile_id=? AND tweet_id=?",
                    (now, self.profile_id, tid),
                )
                if eid and not conn.execute(
                    "SELECT 1 FROM event_dedupe WHERE profile_id=? AND event_uuid=?",
                    (self.profile_id, eid),
                ).fetchone():
                    conn.execute(
                        "INSERT INTO event_dedupe(profile_id, event_uuid, created_at, seq)"
                        " VALUES(?,?,?,?)",
                        (self.profile_id, eid, now, self._next_seq(conn, "event_dedupe")),
                    )
                    self._prune_event_dedupe(conn)
                self._prune_usage_counters(conn, day)
                return True, ""
            if eid and self._event_uuid_conflict_tx(conn, eid, tid):
                return False, "duplicate_event"
            if max_day is not None:
                global_count = self._usage_tx(conn, "reply", day, "")
                if int(max_day) <= 0 or global_count >= int(max_day):
                    return False, "daily reply cap reached"
            if max_user_day is not None and author_n:
                user_count = self._usage_tx(conn, "reply", day, author_n)
                if int(max_user_day) <= 0 or user_count >= int(max_user_day):
                    return False, "per-user daily cap reached"
            conn.execute(
                "INSERT INTO reply_claims(profile_id, tweet_id, kind, status, author,"
                " event_uuid, request_id, day, counted, send_started, reply_id, direct,"
                " claimed_at, created_at, updated_at, seq)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    self.profile_id,
                    tid,
                    "mention",
                    "claimed",
                    author_n,
                    eid,
                    "",
                    day,
                    1,
                    1,
                    "",
                    0,
                    now,
                    now,
                    now,
                    self._next_seq(conn, "reply_claim"),
                ),
            )
            if eid and not conn.execute(
                "SELECT 1 FROM event_dedupe WHERE profile_id=? AND event_uuid=?",
                (self.profile_id, eid),
            ).fetchone():
                conn.execute(
                    "INSERT INTO event_dedupe(profile_id, event_uuid, created_at, seq)"
                    " VALUES(?,?,?,?)",
                    (self.profile_id, eid, now, self._next_seq(conn, "event_dedupe")),
                )
                self._prune_event_dedupe(conn)
            self._increment_usage(conn, "reply", day, "", 1)
            if author_n:
                self._increment_usage(conn, "reply", day, author_n, 1)
            self._prune_usage_counters(conn, day)
            return True, ""

    def record_reply(self, tweet_id, *, author="", reply_id="", now=None):
        tid = str(tweet_id or "").strip()
        if not tid:
            return {"ok": False, "reason": "missing_tweet_id"}
        author_n = _normalize_author(author)
        rid = str(reply_id or "")[:64]
        now = self.now() if now is None else int(now)
        day = _utc_day(now)
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM reply_claims WHERE profile_id=? AND tweet_id=?",
                (self.profile_id, tid),
            ).fetchone()
            if row is not None:
                if str(row["status"] or "") in ("replied", "direct_replied"):
                    if rid and not str(row["reply_id"] or ""):
                        conn.execute(
                            "UPDATE reply_claims SET reply_id=?, updated_at=?"
                            " WHERE profile_id=? AND tweet_id=?",
                            (rid, now, self.profile_id, tid),
                        )
                        self._prune_reply_claims(conn)
                        self._prune_usage_counters(conn, day)
                    return {"ok": True, "idempotent": True}
                was_counted = bool(int(row["counted"] or 0))
                conn.execute(
                    "UPDATE reply_claims SET status='replied', send_started=1,"
                    " reply_id=CASE WHEN ?!='' THEN ? ELSE reply_id END,"
                    " updated_at=?, claimed_at=CASE WHEN claimed_at=0 THEN ? ELSE claimed_at END"
                    " WHERE profile_id=? AND tweet_id=?",
                    (rid, rid, now, now, self.profile_id, tid),
                )
                if not was_counted and str(row["kind"] or "mention") == "mention":
                    conn.execute(
                        "UPDATE reply_claims SET counted=1 WHERE profile_id=? AND tweet_id=?",
                        (self.profile_id, tid),
                    )
                    claim_day = str(row["day"] or "") or day
                    self._increment_usage(conn, "reply", claim_day, "", 1)
                    claim_author = _normalize_author(row["author"]) or author_n
                    if claim_author:
                        self._increment_usage(conn, "reply", claim_day, claim_author, 1)
                self._prune_reply_claims(conn)
                self._prune_usage_counters(conn, day)
                return {"ok": True, "idempotent": False}
            conn.execute(
                "INSERT INTO reply_claims(profile_id, tweet_id, kind, status, author,"
                " event_uuid, request_id, day, counted, send_started, reply_id, direct,"
                " claimed_at, created_at, updated_at, seq)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    self.profile_id,
                    tid,
                    "mention",
                    "replied",
                    author_n,
                    "",
                    "",
                    day,
                    1,
                    1,
                    rid,
                    0,
                    now,
                    now,
                    now,
                    self._next_seq(conn, "reply_claim"),
                ),
            )
            self._increment_usage(conn, "reply", day, "", 1)
            if author_n:
                self._increment_usage(conn, "reply", day, author_n, 1)
            self._prune_reply_claims(conn)
            self._prune_usage_counters(conn, day)
            return {"ok": True, "idempotent": False}

    def release_claim_tx(
        self,
        conn,
        tweet_id,
        now=None,
        *,
        event_uuid="",
        lease_queue_id=None,
        lease_owner=None,
        lease_fencing_token=None,
        allow_expired=False,
        allow_dispatched=False,
    ) -> bool:
        tid = str(tweet_id or "").strip()
        if not tid:
            return False
        now = self.now() if now is None else int(now)
        row = conn.execute(
            "SELECT * FROM reply_claims WHERE profile_id=? AND tweet_id=?",
            (self.profile_id, tid),
        ).fetchone()
        if row is None:
            return False
        if str(row["kind"] or "") != "mention":
            return False
        if str(row["status"] or "") not in ("claimed", "reserved"):
            return False
        if int(row["send_started"] or 0):
            return False
        if int(row["direct"] or 0):
            return False
        if str(row["reply_id"] or "") or row["failed_at"] is not None:
            return False
        row_eid = str(row["event_uuid"] or "")
        provided_eid = str(event_uuid or "")
        if provided_eid and row_eid and provided_eid != row_eid:
            return False
        row_lqid = int(row["lease_queue_id"] or 0)
        row_lowner = str(row["lease_owner"] or "")
        row_ltoken = int(row["lease_fencing_token"] or 0)
        row_bound = bool(row_lqid or row_lowner or row_ltoken)
        lease_args_given = any(
            value is not None
            for value in (lease_queue_id, lease_owner, lease_fencing_token)
        )
        if lease_args_given:
            try:
                expected_qid = int(lease_queue_id)
                expected_token = int(lease_fencing_token)
            except (TypeError, ValueError):
                return False
            expected_owner = str(lease_owner or "").strip()[:256]
            if expected_qid <= 0 or not expected_owner or expected_token <= 0:
                return False
            if not row_bound or (
                row_lqid != expected_qid
                or row_lowner != expected_owner
                or row_ltoken != expected_token
            ):
                return False
            if not self._ingress_lease_guard_tx(
                conn,
                tid,
                expected_qid,
                expected_owner,
                expected_token,
                now,
                allow_expired=allow_expired,
                allow_dispatched=allow_dispatched,
            ):
                return False
        elif row_bound:
            # Queue-bound pre-dispatch claims may only be released by the
            # owning lease/fence (or fenced recovery with allow_expired=True).
            return False
        cur = conn.execute(
            "DELETE FROM reply_claims"
            " WHERE profile_id=? AND tweet_id=? AND kind='mention'"
            " AND status IN ('claimed','reserved') AND send_started=0"
            " AND direct=0 AND reply_id='' AND failed_at IS NULL"
            " AND lease_queue_id=? AND lease_owner=? AND lease_fencing_token=?",
            (
                self.profile_id,
                tid,
                row_lqid,
                row_lowner,
                row_ltoken,
            ),
        )
        if cur.rowcount != 1:
            return False
        if int(row["counted"] or 0):
            claim_day = _valid_day(row["day"]) or _utc_day(now)
            self._increment_usage(conn, "reply", claim_day, "", -1)
            claim_author = _normalize_author(row["author"])
            if claim_author:
                self._increment_usage(conn, "reply", claim_day, claim_author, -1)
        if row_eid:
            other_claim = conn.execute(
                "SELECT 1 FROM reply_claims WHERE profile_id=? AND event_uuid=?"
                " AND tweet_id<>?",
                (self.profile_id, row_eid, tid),
            ).fetchone()
            if other_claim is None:
                conn.execute(
                    "DELETE FROM event_dedupe WHERE profile_id=? AND event_uuid=?",
                    (self.profile_id, row_eid),
                )
        self._prune_usage_counters(conn, _utc_day(now))
        return True

    def release_claim(
        self,
        tweet_id,
        event_uuid="",
        now=None,
        *,
        lease_queue_id=None,
        lease_owner=None,
        lease_fencing_token=None,
        allow_expired=False,
        allow_dispatched=False,
    ) -> bool:
        """Release only an unsent in-flight mention claim.

        Replied/direct/failed terminal tombstones and post-attempt claims
        (send_started=1) are never deleted or decremented. Queue-bound claims
        additionally require the matching lease/fence while the ingress row
        still belongs to that lease (or explicit fenced recovery for an expired
        prior lease). Only the removed row's day counters and owned event-dedupe
        entry are touched.
        """
        tid = str(tweet_id or "").strip()
        if not tid:
            return False
        now = self.now() if now is None else int(now)
        with self.transaction() as conn:
            return self.release_claim_tx(
                conn,
                tid,
                now=now,
                event_uuid=event_uuid,
                lease_queue_id=lease_queue_id,
                lease_owner=lease_owner,
                lease_fencing_token=lease_fencing_token,
                allow_expired=allow_expired,
                allow_dispatched=allow_dispatched,
            )

    def operator_reply_gate_reason(
        self,
        author,
        *,
        max_day=None,
        max_user_day=None,
        cooldown_seconds=0,
        now=None,
    ) -> str:
        author_n = _normalize_author(author)
        now = self.now() if now is None else int(now)
        day = _utc_day(now)
        with self.read() as conn:
            if max_day is not None:
                count = self._usage_tx(conn, "reply", day, "")
                if int(max_day) <= 0 or count >= int(max_day):
                    return "daily_reply_cap"
            if max_user_day is not None and author_n:
                count = self._usage_tx(conn, "reply", day, author_n)
                if int(max_user_day) <= 0 or count >= int(max_user_day):
                    return "per_user_reply_cap"
            if int(cooldown_seconds or 0) > 0:
                last = self._get_cooldown(conn, "operator_reply", "")
                if last and now - last < int(cooldown_seconds):
                    return "operator_reply_cooldown"
            return ""

    def claim_operator_reply(
        self,
        tweet_id,
        *,
        author="",
        request_id="",
        max_day=None,
        max_user_day=None,
        cooldown_seconds=0,
        now=None,
    ) -> str:
        tid = str(tweet_id or "").strip()
        if not tid:
            return "missing_tweet_id"
        author_n = _normalize_author(author)
        now = self.now() if now is None else int(now)
        day = _utc_day(now)
        with self.transaction() as conn:
            if conn.execute(
                "SELECT 1 FROM reply_claims WHERE profile_id=? AND tweet_id=?",
                (self.profile_id, tid),
            ).fetchone():
                return "already_claimed"
            if max_day is not None:
                count = self._usage_tx(conn, "reply", day, "")
                if int(max_day) <= 0 or count >= int(max_day):
                    return "daily_reply_cap"
            if max_user_day is not None and author_n:
                count = self._usage_tx(conn, "reply", day, author_n)
                if int(max_user_day) <= 0 or count >= int(max_user_day):
                    return "per_user_reply_cap"
            if int(cooldown_seconds or 0) > 0:
                last = self._get_cooldown(conn, "operator_reply", "")
                if last and now - last < int(cooldown_seconds):
                    return "operator_reply_cooldown"
            conn.execute(
                "INSERT INTO reply_claims(profile_id, tweet_id, kind, status, author,"
                " event_uuid, request_id, day, counted, send_started, reply_id, direct,"
                " claimed_at, created_at, updated_at, seq)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    self.profile_id,
                    tid,
                    "operator_reply",
                    "reserved",
                    author_n,
                    "",
                    str(request_id or "")[:128],
                    day,
                    1,
                    0,
                    "",
                    0,
                    now,
                    now,
                    now,
                    self._next_seq(conn, "reply_claim"),
                ),
            )
            self._increment_usage(conn, "reply", day, "", 1)
            if author_n:
                self._increment_usage(conn, "reply", day, author_n, 1)
            self._set_cooldown(conn, "operator_reply", "", now)
            self._prune_usage_counters(conn, day)
            return ""

    def complete_operator_reply(
        self,
        tweet_id,
        reply_id="",
        *,
        author="",
        request_id="",
        now=None,
    ):
        tid = str(tweet_id or "").strip()
        if not tid:
            return {"ok": False, "reason": "missing_tweet_id"}
        author_n = _normalize_author(author)
        rid = str(reply_id or "")[:64]
        now = self.now() if now is None else int(now)
        day = _utc_day(now)
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM reply_claims WHERE profile_id=? AND tweet_id=?",
                (self.profile_id, tid),
            ).fetchone()
            if row is not None:
                if str(row["status"] or "") in ("replied", "direct_replied"):
                    return {"ok": True, "idempotent": True}
                conn.execute(
                    "UPDATE reply_claims SET kind='operator_reply', status='replied',"
                    " send_started=1, reply_id=CASE WHEN ?!='' THEN ? ELSE reply_id END,"
                    " direct=1, updated_at=?"
                    " WHERE profile_id=? AND tweet_id=?",
                    (rid, rid, now, self.profile_id, tid),
                )
                if not int(row["counted"] or 0):
                    conn.execute(
                        "UPDATE reply_claims SET counted=1 WHERE profile_id=? AND tweet_id=?",
                        (self.profile_id, tid),
                    )
                    claim_day = str(row["day"] or "") or day
                    self._increment_usage(conn, "reply", claim_day, "", 1)
                    claim_author = _normalize_author(row["author"]) or author_n
                    if claim_author:
                        self._increment_usage(conn, "reply", claim_day, claim_author, 1)
                last = self._get_cooldown(conn, "operator_reply", "")
                if now > last:
                    self._set_cooldown(conn, "operator_reply", "", now)
                self._prune_reply_claims(conn)
                self._prune_usage_counters(conn, day)
                return {"ok": True, "idempotent": False}
            conn.execute(
                "INSERT INTO reply_claims(profile_id, tweet_id, kind, status, author,"
                " event_uuid, request_id, day, counted, send_started, reply_id, direct,"
                " claimed_at, created_at, updated_at, seq)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    self.profile_id,
                    tid,
                    "operator_reply",
                    "replied",
                    author_n,
                    "",
                    str(request_id or "")[:128],
                    day,
                    1,
                    1,
                    rid,
                    1,
                    now,
                    now,
                    now,
                    self._next_seq(conn, "reply_claim"),
                ),
            )
            self._increment_usage(conn, "reply", day, "", 1)
            if author_n:
                self._increment_usage(conn, "reply", day, author_n, 1)
            self._set_cooldown(conn, "operator_reply", "", now)
            self._prune_reply_claims(conn)
            self._prune_usage_counters(conn, day)
            return {"ok": True, "idempotent": False}

    def fail_operator_reply(self, tweet_id, now=None, error="") -> bool:
        tid = str(tweet_id or "").strip()
        if not tid:
            return False
        now = self.now() if now is None else int(now)
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM reply_claims WHERE profile_id=? AND tweet_id=?",
                (self.profile_id, tid),
            ).fetchone()
            if row is None or str(row["status"] or "") not in ("reserved", "claimed"):
                return False
            conn.execute(
                "UPDATE reply_claims SET status='failed', counted=0, failed_at=?,"
                " updated_at=? WHERE profile_id=? AND tweet_id=?",
                (now, now, self.profile_id, tid),
            )
            if int(row["counted"] or 0):
                claim_day = str(row["day"] or "") or _utc_day(now)
                self._increment_usage(conn, "reply", claim_day, "", -1)
                claim_author = _normalize_author(row["author"])
                if claim_author:
                    self._increment_usage(conn, "reply", claim_day, claim_author, -1)
            latest_row = conn.execute(
                "SELECT MAX(claimed_at) AS last FROM reply_claims"
                " WHERE profile_id=? AND kind IN ('operator_reply','direct_reply')"
                " AND status!='failed'",
                (self.profile_id,),
            ).fetchone()
            latest = int((latest_row["last"] if latest_row is not None else 0) or 0)
            self._set_cooldown(conn, "operator_reply", "", latest)
            self._prune_reply_claims(conn)
            self._prune_usage_counters(conn, _utc_day(now))
            return True

    # ── leases ──────────────────────────────────────────────────────────────
    def acquire_lease(self, lease_name, owner, ttl, now=None):
        name = str(lease_name or "")[:128]
        owner_s = str(owner or "")[:256]
        if not name or not owner_s:
            return None
        now = self.now() if now is None else int(now)
        expires = now + max(0, int(ttl))
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM leases WHERE profile_id=? AND lease_name=?",
                (self.profile_id, name),
            ).fetchone()
            if row is not None and int(row["expires_at"]) > now:
                return None
            token = self._next_seq(conn, "lease_fencing")
            if row is not None:
                prev = int(row["fencing_token"])
                if token <= prev:
                    token = prev + 1
                    self._set_seq_at_least(conn, "lease_fencing", token)
                cur = conn.execute(
                    "UPDATE leases SET owner=?, fencing_token=?, expires_at=?, updated_at=?"
                    " WHERE profile_id=? AND lease_name=? AND fencing_token=?",
                    (owner_s, token, expires, now, self.profile_id, name, prev),
                )
                if cur.rowcount != 1:
                    return None
            else:
                conn.execute(
                    "INSERT INTO leases(profile_id, lease_name, owner, fencing_token,"
                    " expires_at, updated_at) VALUES(?,?,?,?,?,?)",
                    (self.profile_id, name, owner_s, token, expires, now),
                )
            return Lease(name, owner_s, token, expires, now)

    def renew_lease(self, lease_name, owner, fencing_token, ttl, now=None):
        name = str(lease_name or "")[:128]
        owner_s = str(owner or "")[:256]
        try:
            token = int(fencing_token)
        except (TypeError, ValueError):
            return None
        now = self.now() if now is None else int(now)
        expires = now + max(0, int(ttl))
        with self.transaction() as conn:
            cur = conn.execute(
                "UPDATE leases SET expires_at=?, updated_at=?"
                " WHERE profile_id=? AND lease_name=? AND owner=?"
                " AND fencing_token=? AND expires_at>?",
                (expires, now, self.profile_id, name, owner_s, token, now),
            )
            if cur.rowcount != 1:
                return None
            return Lease(name, owner_s, token, expires, now)

    def release_lease(self, lease_name, owner, fencing_token, now=None) -> bool:
        name = str(lease_name or "")[:128]
        owner_s = str(owner or "")[:256]
        try:
            token = int(fencing_token)
        except (TypeError, ValueError):
            return False
        now = self.now() if now is None else int(now)
        with self.transaction() as conn:
            cur = conn.execute(
                "DELETE FROM leases WHERE profile_id=? AND lease_name=? AND owner=?"
                " AND fencing_token=? AND expires_at>?",
                (self.profile_id, name, owner_s, token, now),
            )
            return cur.rowcount == 1

    def lease_valid(self, lease_name, owner, fencing_token, now=None) -> bool:
        name = str(lease_name or "")[:128]
        owner_s = str(owner or "")[:256]
        try:
            token = int(fencing_token)
        except (TypeError, ValueError):
            return False
        now = self.now() if now is None else int(now)
        with self.read() as conn:
            row = conn.execute(
                "SELECT owner, fencing_token, expires_at FROM leases"
                " WHERE profile_id=? AND lease_name=?",
                (self.profile_id, name),
            ).fetchone()
            return bool(
                row is not None
                and str(row["owner"]) == owner_s
                and int(row["fencing_token"]) == token
                and int(row["expires_at"]) > now
            )

    # ── original posts ──────────────────────────────────────────────────────
    def check_original_limits(self, now, daily_cap, min_interval) -> str:
        now_f = float(now)
        today = _utc_day(now_f)
        with self.read() as conn:
            row = conn.execute(
                "SELECT last_post_at, day, day_count FROM original_state"
                " WHERE profile_id=?",
                (self.profile_id,),
            ).fetchone()
        if row is None:
            return ""
        try:
            last = float(row["last_post_at"] or 0)
        except (TypeError, ValueError):
            last = 0.0
        min_interval = int(min_interval or 0)
        if last and min_interval > 0 and now_f - last < min_interval:
            remaining = int(min_interval - (now_f - last))
            return f"minimum interval not reached ({remaining}s remaining)"
        day_count = int(row["day_count"] or 0) if str(row["day"] or "") == today else 0
        daily_cap = int(daily_cap or 0)
        if daily_cap and day_count >= daily_cap:
            return f"daily original post cap reached ({daily_cap})"
        return ""

    def reserve_original(
        self, text, now, daily_cap, min_interval, duplicate_check=None
    ):
        now_f = float(now)
        today = _utc_day(now_f)
        daily_cap = int(daily_cap or 0)
        min_interval = int(min_interval or 0)
        if duplicate_check is None:
            try:
                from xbot_original import validate as _orig_validate

                duplicate_check = lambda candidate, recent: (
                    _orig_validate(candidate, recent)[1] or ""
                )
            except Exception:
                duplicate_check = None
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT last_post_at, day, day_count FROM original_state"
                " WHERE profile_id=?",
                (self.profile_id,),
            ).fetchone()
            last = 0.0
            day_count = 0
            if row is not None:
                try:
                    last = float(row["last_post_at"] or 0)
                except (TypeError, ValueError):
                    last = 0.0
                if str(row["day"] or "") == today:
                    day_count = int(row["day_count"] or 0)
            if last and min_interval > 0 and now_f - last < min_interval:
                remaining = int(min_interval - (now_f - last))
                return {
                    "ok": False,
                    "error": f"minimum interval not reached ({remaining}s remaining)",
                }
            if daily_cap and day_count >= daily_cap:
                return {
                    "ok": False,
                    "error": f"daily original post cap reached ({daily_cap})",
                }
            if duplicate_check is not None:
                recent_rows = conn.execute(
                    "SELECT text FROM original_recent WHERE profile_id=?"
                    " ORDER BY seq DESC LIMIT ?",
                    (self.profile_id, MAX_ORIGINAL_RECENT),
                ).fetchall()
                recent_texts = [
                    str(r["text"])
                    for r in recent_rows
                    if r["text"] is not None
                ]
                duplicate_error = duplicate_check(str(text or ""), recent_texts)
                if duplicate_error:
                    return {"ok": False, "error": str(duplicate_error)}
            day_count += 1
            if row is None:
                conn.execute(
                    "INSERT INTO original_state"
                    "(profile_id, last_post_at, day, day_count, updated_at)"
                    " VALUES(?,?,?,?,?)",
                    (self.profile_id, now_f, today, day_count, int(now_f)),
                )
            else:
                conn.execute(
                    "UPDATE original_state SET last_post_at=?, day=?, day_count=?,"
                    " updated_at=? WHERE profile_id=?",
                    (now_f, today, day_count, int(now_f), self.profile_id),
                )
            seq = self._next_seq(conn, "original_recent")
            conn.execute(
                "INSERT INTO original_recent(profile_id, seq, tweet_id, text, at)"
                " VALUES(?,?,?,?,?)",
                (self.profile_id, seq, "", str(text or ""), int(now_f)),
            )
            self._prune_original_recent(conn)
            return {"ok": True, "error": "", "seq": seq}

    def complete_original(self, seq, tweet_id, now=None) -> bool:
        now = self.now() if now is None else int(now)
        try:
            seq_i = int(seq)
        except (TypeError, ValueError):
            return False
        with self.transaction() as conn:
            cur = conn.execute(
                "UPDATE original_recent SET tweet_id=?"
                " WHERE profile_id=? AND seq=?",
                (str(tweet_id or "")[:64], self.profile_id, seq_i),
            )
            return cur.rowcount == 1

    def original_recent_texts(self, limit=None) -> list[str]:
        if limit is None:
            limit = MAX_ORIGINAL_RECENT
        with self.read() as conn:
            rows = conn.execute(
                "SELECT text FROM original_recent WHERE profile_id=?"
                " ORDER BY seq DESC LIMIT ?",
                (self.profile_id, max(1, int(limit))),
            ).fetchall()
            return [str(row["text"]) for row in rows if row["text"] is not None]

    # ── status / verify / audit ─────────────────────────────────────────────
    def _table_count(self, conn, table: str) -> int:
        row = conn.execute(
            f"SELECT COUNT(*) AS n FROM {table} WHERE profile_id=?",
            (self.profile_id,),
        ).fetchone()
        return int(row["n"]) if row is not None else 0

    def status(self) -> dict:
        with self.read() as conn:
            migrations = [
                {"version": int(r["version"]), "name": str(r["name"])}
                for r in conn.execute(
                    "SELECT version, name FROM schema_migrations ORDER BY version"
                ).fetchall()
            ]
            legacy = [
                {"source": str(r["source"]), "sha256": str(r["source_sha256"])}
                for r in conn.execute(
                    "SELECT source, source_sha256 FROM migration_imports"
                    " WHERE profile_id=? ORDER BY source",
                    (self.profile_id,),
                ).fetchall()
            ]
            counts = {
                table: self._table_count(conn, table)
                for table in (
                    "reply_claims",
                    "event_dedupe",
                    "usage_counters",
                    "run_usage",
                    "original_recent",
                    "approval_requests",
                    "approval_deliveries",
                    "approval_audit",
                    "reaction_claims",
                    "reaction_optouts",
                    "reaction_audit",
                    "leases",
                    "x_rate_buckets",
                    "x_rate_reservations",
                    "x_rate_audit",
                )
            }
            since_id = conn.execute(
                "SELECT value FROM state_kv WHERE profile_id=? AND key='since_id'",
                (self.profile_id,),
            ).fetchone()
            return {
                "ok": True,
                "profile_key": self.profile_key,
                "schema_version": migrations[-1]["version"] if migrations else 0,
                "migrations": migrations,
                "since_id": str(since_id["value"]) if since_id is not None else None,
                "counts": counts,
                "legacy_imports": legacy,
            }

    def migrate(self, now=None) -> dict:
        """Re-check legacy sources and import any newly present ones safely."""
        with _open_lock(self.state_dir):
            conn = self._connect()
            try:
                self._check_and_import_legacy(conn)
            finally:
                conn.close()
        return {"ok": True, "status": self.status(), "verify": self.verify()}

    def verify(self) -> dict:
        errors = []
        try:
            with self.read() as conn:
                integrity = conn.execute("PRAGMA integrity_check").fetchone()
                if integrity is None or str(integrity[0]).lower() != "ok":
                    errors.append("integrity_check failed")
                try:
                    rows = conn.execute(
                        "SELECT version, name, ddl_sha256 FROM schema_migrations"
                        " ORDER BY version"
                    ).fetchall()
                except sqlite3.Error:
                    rows = []
                known = {m["version"]: m for m in MIGRATIONS}
                if len(rows) != len(MIGRATIONS):
                    errors.append("schema migration count mismatch")
                for row, expected in zip(rows, MIGRATIONS):
                    version = int(row["version"])
                    migration = known.get(version)
                    if (
                        migration is None
                        or int(expected["version"]) != version
                        or str(row["name"]) != expected["name"]
                        or str(row["ddl_sha256"]) != expected["ddl_sha256"]
                    ):
                        errors.append("schema migration checksum mismatch")
                        break
                meta = conn.execute(
                    "SELECT value FROM meta WHERE key='profile_key' LIMIT 1"
                ).fetchone()
                if meta is None or str(meta["value"]) != self.profile_key:
                    errors.append("profile key mismatch")
                tables = {
                    str(r[0])
                    for r in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    ).fetchall()
                }
                required_tables = {
                    "state_kv",
                    "reply_claims",
                    "event_dedupe",
                    "usage_counters",
                    "cooldown_state",
                    "run_usage",
                    "original_state",
                    "original_recent",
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
                    "ingress_events",
                    "ingress_dedupe",
                    "ingress_audit",
                    "x_rate_buckets",
                    "x_rate_reservations",
                    "x_rate_audit",
                    "meta",
                    "schema_migrations",
                }
                if not required_tables.issubset(tables):
                    errors.append("required table missing")
                for source, legacy_path in self._legacy_paths().items():
                    row = conn.execute(
                        "SELECT source_sha256 FROM migration_imports"
                        " WHERE profile_id=? AND source=?",
                        (self.profile_id, source),
                    ).fetchone()
                    if row is None:
                        continue
                    if os.path.exists(legacy_path):
                        if _sha256_file(legacy_path) != str(row["source_sha256"]):
                            errors.append(f"legacy source mutated: {source}")
        except StoreError:
            errors.append("database unreadable")
        except Exception:
            errors.append("verification failed")
        return {
            "ok": not errors,
            "errors": errors,
            "schema_version": MIGRATIONS[-1]["version"],
        }

    def audit(self, action, detail="", now=None) -> None:
        now = self.now() if now is None else int(now)
        safe_detail = str(detail or "")
        try:
            from xbot_approval import safe_error as _safe_error

            safe_detail = _safe_error(safe_detail, 300)
        except Exception:
            safe_detail = safe_detail[:300]
        with self.transaction() as conn:
            audit_id = self._next_seq(conn, "store_audit")
            conn.execute(
                "INSERT INTO store_audit(profile_id, id, ts, action, detail)"
                " VALUES(?,?,?,?,?)",
                (
                    self.profile_id,
                    audit_id,
                    now,
                    str(action or "")[:64],
                    safe_detail,
                ),
            )
            conn.execute(
                "DELETE FROM store_audit WHERE profile_id=? AND id NOT IN ("
                "SELECT id FROM store_audit WHERE profile_id=?"
                " ORDER BY id DESC LIMIT ?)",
                (self.profile_id, self.profile_id, STORE_AUDIT_MAX),
            )

    # ── legacy import ───────────────────────────────────────────────────────
    def _legacy_paths(self) -> dict:
        return {
            "state.json": os.path.join(self.state_dir, "state.json"),
            "approvals.sqlite3": os.path.join(self.state_dir, "approvals.sqlite3"),
            "reactions.sqlite3": os.path.join(self.state_dir, "reactions.sqlite3"),
        }

    def _store_has_runtime_data(self, conn) -> bool:
        for table in (
            "state_kv",
            "reply_claims",
            "event_dedupe",
            "usage_counters",
            "cooldown_state",
            "run_usage",
            "original_state",
            "original_recent",
            "approval_requests",
            "approval_deliveries",
            "approval_dedupe",
            "approval_audit",
            "reaction_claims",
            "reaction_optouts",
            "reaction_audit",
            "leases",
            "store_audit",
            "migration_imports",
            "sequences",
            "ingress_events",
            "ingress_dedupe",
            "ingress_audit",
            "x_rate_buckets",
            "x_rate_reservations",
            "x_rate_audit",
        ):
            row = conn.execute(
                f"SELECT 1 FROM {table} WHERE profile_id=? LIMIT 1",
                (self.profile_id,),
            ).fetchone()
            if row is not None:
                return True
        return False

    def _check_and_import_legacy(self, conn) -> None:
        paths = self._legacy_paths()
        recorded = {
            str(row["source"]): str(row["source_sha256"])
            for row in conn.execute(
                "SELECT source, source_sha256 FROM migration_imports"
                " WHERE profile_id=?",
                (self.profile_id,),
            ).fetchall()
        }
        pending = []
        for source, path in paths.items():
            if not os.path.isfile(path):
                continue
            digest = _sha256_file(path)
            if source in recorded:
                if recorded[source] != digest:
                    raise StoreError(f"legacy source mutated after import: {source}")
                continue
            pending.append((source, path, digest))
        if not pending:
            return
        if self._store_has_runtime_data(conn):
            names = ", ".join(item[0] for item in pending)
            raise StoreError(
                f"unrecorded legacy sources present after runtime data: {names}"
            )

        prepared = []
        for source, path, digest in pending:
            if source == "state.json":
                data = self._prepare_legacy_state(path)
                rows_count = data["counts"]["total"]
            elif source == "approvals.sqlite3":
                data = self._prepare_legacy_approvals(path)
                rows_count = data["counts"]["total"]
            elif source == "reactions.sqlite3":
                data = self._prepare_legacy_reactions(path)
                rows_count = data["counts"]["total"]
            else:  # pragma: no cover - fixed paths
                continue
            prepared.append(
                {
                    "source": source,
                    "path": path,
                    "sha256": digest,
                    "bytes": os.path.getsize(path),
                    "rows": rows_count,
                    "data": data,
                }
            )

        self._write_migration_backup(prepared, paths)

        now = self.now()
        conn.execute("BEGIN IMMEDIATE")
        try:
            for item in prepared:
                source = item["source"]
                data = item["data"]
                if source == "state.json":
                    counts = self._import_legacy_state_tx(conn, data, now)
                elif source == "approvals.sqlite3":
                    counts = self._import_legacy_approvals_tx(conn, data, now)
                else:
                    counts = self._import_legacy_reactions_tx(conn, data, now)
                if counts.get("total", 0) != item["data"]["counts"]["total"]:
                    raise StoreError(f"legacy {source} import count mismatch")
                conn.execute(
                    "INSERT INTO migration_imports(profile_id, source, source_sha256,"
                    " row_counts_json, imported_at) VALUES(?,?,?,?,?)",
                    (
                        self.profile_id,
                        source,
                        item["sha256"],
                        _canonical_json(counts),
                        now,
                    ),
                )
            conn.execute("COMMIT")
        except StoreError:
            with contextlib.suppress(Exception):
                conn.execute("ROLLBACK")
            raise
        except BaseException as exc:
            with contextlib.suppress(Exception):
                conn.execute("ROLLBACK")
            if isinstance(exc, sqlite3.Error):
                raise StoreError("legacy import failed") from exc
            raise

    def _write_migration_backup(self, prepared, paths) -> None:
        now = self.now()
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(now))
        base = f"migration-backup-{stamp}-{os.getpid()}"
        backup_dir = os.path.join(self.state_dir, base)
        suffix = 1
        while os.path.exists(backup_dir):
            backup_dir = os.path.join(self.state_dir, f"{base}-{suffix}")
            suffix += 1
        os.makedirs(backup_dir, mode=0o700)
        with contextlib.suppress(OSError):
            os.chmod(backup_dir, 0o700)
        manifest_sources = {}
        prepared_map = {item["source"]: item for item in prepared}
        for source, path in paths.items():
            if not os.path.isfile(path):
                continue
            with open(path, "rb") as fh:
                raw = fh.read()
            dest = os.path.join(backup_dir, source)
            with open(dest, "wb") as fh:
                fh.write(raw)
            with contextlib.suppress(OSError):
                os.chmod(dest, 0o600)
            item = prepared_map.get(source)
            entry = {
                "sha256": hashlib.sha256(raw).hexdigest(),
                "bytes": len(raw),
            }
            if item is not None:
                entry["rows"] = int(item["rows"])
            manifest_sources[source] = entry
        manifest = {
            "format": "xbot-migration-backup-v1",
            "created_at": int(now),
            "sources": manifest_sources,
        }
        manifest_path = os.path.join(backup_dir, "manifest.json")
        with open(manifest_path, "w", encoding="utf-8") as fh:
            json.dump(manifest, fh, indent=2, sort_keys=True)
        with contextlib.suppress(OSError):
            os.chmod(manifest_path, 0o600)

    def _prepare_legacy_state(self, path: str) -> dict:
        try:
            with open(path, "rb") as fh:
                raw = fh.read()
            data = json.loads(raw.decode("utf-8"))
        except Exception as exc:
            raise StoreError("legacy state.json is corrupt") from exc
        if not isinstance(data, dict):
            raise StoreError("legacy state.json is not an object")
        now = self.now()
        today = _utc_day(now)
        state_day = _valid_day(data.get("day"))
        fallback_day = state_day or today
        payload = {
            "since_id": None,
            "event_uuids": [],
            "replied_ids": [],
            "direct_replies": {},
            "claims": {},
            "counts": {},
            "per_user_day": {},
            "day": state_day or None,
            "originals": None,
            "operator_cooldown_at": 0,
        }
        since = data.get("since_id")
        if since is not None and str(since) != "":
            payload["since_id"] = str(since)[:64]
        seen = data.get("seen_event_uuids")
        if isinstance(seen, list):
            payload["event_uuids"] = [str(item)[:200] for item in seen if str(item)][-MAX_EVENT_DEDUPE:]
        replied = data.get("replied_ids")
        if isinstance(replied, list):
            payload["replied_ids"] = [str(item)[:64] for item in replied if str(item)][-MAX_REPLY_IDS:]
        direct = data.get("direct_replies")
        if isinstance(direct, dict):
            out = {}
            for tid, entry in list(direct.items())[-MAX_REPLY_IDS:]:
                if isinstance(entry, dict):
                    try:
                        at = int(entry.get("at") or 0)
                    except (TypeError, ValueError):
                        at = 0
                    out[str(tid)[:64]] = {
                        "reply_id": str(entry.get("reply_id") or "")[:64],
                        "at": at,
                    }
            payload["direct_replies"] = out
        claims = data.get("claims")
        if isinstance(claims, dict):
            out = {}
            for tid, entry in list(claims.items())[-MAX_REPLY_IDS:]:
                if not isinstance(entry, dict):
                    continue
                kind = str(entry.get("kind") or "mention")[:32]
                status = str(entry.get("status") or "claimed")[:32]
                if "counted" in entry:
                    counted = bool(entry.get("counted"))
                else:
                    # Legacy adapter/mention in-flight claims lacked counted;
                    # their counters were already incremented in state.json.
                    counted = kind in ("mention", "adapter") and status != "failed"
                entry_day = _valid_day(entry.get("day")) or fallback_day
                out[str(tid)[:64]] = {
                    "author": _normalize_author(entry.get("author")),
                    "event_uuid": str(entry.get("event_uuid") or "")[:200],
                    "send_started": bool(entry.get("send_started")),
                    "kind": kind,
                    "status": status,
                    "counted": counted,
                    "day": entry_day,
                    "request_id": str(entry.get("request_id") or "")[:128],
                    "reply_id": str(entry.get("reply_id") or "")[:64],
                    "at": int(entry.get("at") or 0)
                    if str(entry.get("at") or "").lstrip("-").isdigit()
                    else 0,
                }
            payload["claims"] = out
        cooldown_candidates = []
        for entry in (payload.get("direct_replies") or {}).values():
            try:
                at = int((entry or {}).get("at") or 0)
            except (TypeError, ValueError):
                at = 0
            if at > 0:
                cooldown_candidates.append(at)
        for entry in (payload.get("claims") or {}).values():
            if str(entry.get("kind") or "") not in (
                "operator_reply",
                "direct_reply",
            ):
                continue
            if str(entry.get("status") or "") == "failed":
                continue
            try:
                at = int(entry.get("at") or 0)
            except (TypeError, ValueError):
                at = 0
            if at > 0:
                cooldown_candidates.append(at)
        payload["operator_cooldown_at"] = (
            max(cooldown_candidates) if cooldown_candidates else 0
        )
        if isinstance(state_day, str) and len(state_day) == 10:
            if state_day == today:
                counts = data.get("counts")
                replies = 0
                if isinstance(counts, dict):
                    try:
                        replies = max(0, int(counts.get("replies") or 0))
                    except (TypeError, ValueError):
                        replies = 0
                if replies:
                    payload["counts"] = {"replies": replies}
                per_user = data.get("per_user_day")
                if isinstance(per_user, dict):
                    out_users = {}
                    for author, value in per_user.items():
                        try:
                            count = max(0, int(value or 0))
                        except (TypeError, ValueError):
                            continue
                        if count:
                            out_users[_normalize_author(author)] = count
                    payload["per_user_day"] = out_users
        originals = data.get("originals")
        if isinstance(originals, dict):
            try:
                last_post_at = float(originals.get("last_post_at") or 0)
            except (TypeError, ValueError):
                last_post_at = 0.0
            oday = str(originals.get("day") or "")[:10]
            try:
                day_count = max(0, int(originals.get("day_count") or 0))
            except (TypeError, ValueError):
                day_count = 0
            if oday != today:
                day_count = 0
            recent_out = []
            recent = originals.get("recent")
            if isinstance(recent, list):
                for entry in recent[-MAX_ORIGINAL_RECENT:]:
                    if not isinstance(entry, dict):
                        continue
                    try:
                        at = int(entry.get("at") or 0)
                    except (TypeError, ValueError):
                        at = 0
                    recent_out.append(
                        {
                            "id": str(entry.get("id") or "")[:64],
                            "text": str(entry.get("text") or "")[:4000],
                            "at": at,
                        }
                    )
            payload["originals"] = {
                "last_post_at": last_post_at,
                "day": today,
                "day_count": day_count,
                "recent": recent_out,
            }
        total = (
            (1 if payload["since_id"] is not None else 0)
            + len(payload["event_uuids"])
            + len(payload["replied_ids"])
            + len(payload["direct_replies"])
            + len(payload["claims"])
            + (1 if payload["counts"] else 0)
            + len(payload["per_user_day"])
            + (1 if payload.get("operator_cooldown_at") else 0)
            + (1 if payload["originals"] is not None else 0)
            + len((payload["originals"] or {}).get("recent") or [])
        )
        return {"payload": payload, "counts": {"total": total}}

    def _import_legacy_state_tx(self, conn, data: dict, now: int) -> dict:
        payload = data["payload"]
        today = _utc_day(now)
        counts = {}
        if payload.get("since_id") is not None:
            conn.execute(
                "INSERT INTO state_kv(profile_id, key, value, updated_at)"
                " VALUES(?,?,?,?)",
                (self.profile_id, "since_id", payload["since_id"], now),
            )
            counts["since_id"] = 1
        event_added = 0
        for eid in payload.get("event_uuids") or []:
            cur = conn.execute(
                "INSERT OR IGNORE INTO event_dedupe(profile_id, event_uuid, created_at, seq)"
                " VALUES(?,?,?,?)",
                (self.profile_id, eid, now, self._next_seq(conn, "event_dedupe")),
            )
            if cur.rowcount:
                event_added += 1
        self._prune_event_dedupe(conn)
        counts["event_uuids"] = event_added
        reply_added = 0
        seq_default = 0
        for tid in payload.get("replied_ids") or []:
            if conn.execute(
                "SELECT 1 FROM reply_claims WHERE profile_id=? AND tweet_id=?",
                (self.profile_id, tid),
            ).fetchone():
                continue
            seq_default += 1
            conn.execute(
                "INSERT INTO reply_claims(profile_id, tweet_id, kind, status, author,"
                " event_uuid, request_id, day, counted, send_started, reply_id, direct,"
                " claimed_at, created_at, updated_at, seq)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    self.profile_id,
                    tid,
                    "mention",
                    "replied",
                    "",
                    "",
                    "",
                    today,
                    0,
                    1,
                    "",
                    0,
                    now,
                    now,
                    now,
                    self._next_seq(conn, "reply_claim"),
                ),
            )
            reply_added += 1
        counts["replied_ids"] = reply_added
        direct_added = 0
        for tid, entry in (payload.get("direct_replies") or {}).items():
            at = int(entry.get("at") or now)
            day = _utc_day(at) if at else today
            existing = conn.execute(
                "SELECT 1 FROM reply_claims WHERE profile_id=? AND tweet_id=?",
                (self.profile_id, tid),
            ).fetchone()
            if existing:
                conn.execute(
                    "UPDATE reply_claims SET kind='direct_reply', status='replied',"
                    " reply_id=?, direct=1, send_started=1, claimed_at=CASE WHEN claimed_at=0 THEN ? ELSE claimed_at END"
                    " WHERE profile_id=? AND tweet_id=?",
                    (entry.get("reply_id") or "", at, self.profile_id, tid),
                )
            else:
                conn.execute(
                    "INSERT INTO reply_claims(profile_id, tweet_id, kind, status, author,"
                    " event_uuid, request_id, day, counted, send_started, reply_id, direct,"
                    " claimed_at, created_at, updated_at, seq)"
                    " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        self.profile_id,
                        tid,
                        "direct_reply",
                        "replied",
                        "",
                        "",
                        "",
                        day,
                        0,
                        1,
                        entry.get("reply_id") or "",
                        1,
                        at,
                        at or now,
                        now,
                        self._next_seq(conn, "reply_claim"),
                    ),
                )
            direct_added += 1
        counts["direct_replies"] = direct_added
        claims_added = 0
        for tid, entry in (payload.get("claims") or {}).items():
            existing = conn.execute(
                "SELECT 1 FROM reply_claims WHERE profile_id=? AND tweet_id=?",
                (self.profile_id, tid),
            ).fetchone()
            if existing:
                continue
            kind = entry.get("kind") or "mention"
            status = entry.get("status") or "claimed"
            counted = bool(entry.get("counted"))
            day = _valid_day(entry.get("day")) or today
            claimed_at = int(entry.get("at") or 0) or now
            conn.execute(
                "INSERT INTO reply_claims(profile_id, tweet_id, kind, status, author,"
                " event_uuid, request_id, day, counted, send_started, reply_id, direct,"
                " claimed_at, created_at, updated_at, failed_at, seq)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    self.profile_id,
                    tid,
                    kind,
                    status,
                    _normalize_author(entry.get("author")),
                    entry.get("event_uuid") or "",
                    entry.get("request_id") or "",
                    day,
                    1 if counted else 0,
                    1 if entry.get("send_started") else 0,
                    entry.get("reply_id") or "",
                    1 if status in ("replied", "direct_replied") else 0,
                    claimed_at,
                    claimed_at,
                    now,
                    claimed_at if status == "failed" else None,
                    self._next_seq(conn, "reply_claim"),
                ),
            )
            claims_added += 1
        counts["claims"] = claims_added
        cooldown_at = int(payload.get("operator_cooldown_at") or 0)
        if cooldown_at:
            self._set_cooldown(conn, "operator_reply", "", cooldown_at)
            counts["operator_cooldown"] = 1
        counter_added = 0
        replies = int((payload.get("counts") or {}).get("replies") or 0)
        if replies:
            conn.execute(
                "INSERT INTO usage_counters"
                "(profile_id, scope, day, subject, count) VALUES(?,?,?,?,?)",
                (self.profile_id, "reply", today, "", replies),
            )
            counter_added += 1
        for author, count in (payload.get("per_user_day") or {}).items():
            if count:
                conn.execute(
                    "INSERT INTO usage_counters"
                    "(profile_id, scope, day, subject, count) VALUES(?,?,?,?,?)",
                    (self.profile_id, "reply", today, str(author), int(count)),
                )
                counter_added += 1
        counts["usage_counters"] = counter_added
        originals = payload.get("originals")
        original_added = 0
        if isinstance(originals, dict):
            conn.execute(
                "INSERT INTO original_state"
                "(profile_id, last_post_at, day, day_count, updated_at)"
                " VALUES(?,?,?,?,?)",
                (
                    self.profile_id,
                    float(originals.get("last_post_at") or 0),
                    originals.get("day") or today,
                    int(originals.get("day_count") or 0),
                    now,
                ),
            )
            original_added += 1
            for entry in originals.get("recent") or []:
                seq = self._next_seq(conn, "original_recent")
                conn.execute(
                    "INSERT INTO original_recent(profile_id, seq, tweet_id, text, at)"
                    " VALUES(?,?,?,?,?)",
                    (
                        self.profile_id,
                        seq,
                        entry.get("id") or "",
                        entry.get("text") or "",
                        int(entry.get("at") or 0),
                    ),
                )
                original_added += 1
            self._prune_original_recent(conn)
        counts["originals"] = original_added
        self._prune_reply_claims(conn)
        self._prune_usage_counters(conn, today)
        total = sum(
            int(v)
            for k, v in counts.items()
            if k not in ("total",)
        )
        counts["total"] = total
        return counts

    def _prepare_legacy_approvals(self, path: str) -> dict:
        tables = _read_legacy_sqlite(path, "approvals.sqlite3")
        requests = tables.get("requests", [])
        deliveries = tables.get("deliveries", [])
        dedupe = tables.get("dedupe", [])
        audit = tables.get("audit", [])
        total = len(requests) + len(deliveries) + len(dedupe) + len(audit)
        return {
            "requests": requests,
            "deliveries": deliveries,
            "dedupe": dedupe,
            "audit": audit,
            "counts": {
                "requests": len(requests),
                "deliveries": len(deliveries),
                "dedupe": len(dedupe),
                "audit": len(audit),
                "total": total,
            },
        }

    def _import_legacy_approvals_tx(self, conn, data: dict, now: int) -> dict:
        max_request_id = 0
        for row in data["requests"]:
            request_id = str(row.get("request_id") or "")
            if not request_id:
                raise StoreError("legacy approvals request missing request_id")
            req_id_int = int(row.get("id") or 0)
            if req_id_int <= 0:
                req_id_int = self._next_seq(conn, "approval_request_id")
            max_request_id = max(max_request_id, req_id_int)
            status = str(row.get("status") or "")
            decided_at = row.get("decided_at")
            terminal_at = (
                int(decided_at)
                if status in TERMINAL_STATUSES and decided_at is not None
                else None
            )
            conn.execute(
                "INSERT INTO approval_requests(profile_id, id, request_id, kind, status,"
                " tweet_id, event_uuid, author_id, author_username, conversation_id,"
                " trigger, summary_json, meta_json, rubric_version, created_at,"
                " expires_at, decided_at, decided_action, decided_by_platform,"
                " decided_by_user_id, decided_by_chat_id, delivery_owner,"
                " dispatch_claimed_at, dispatch_owner, dispatch_result, error,"
                " tool_gate_resolved, dispatch_fencing_token, version, terminal_at)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    self.profile_id,
                    req_id_int,
                    request_id,
                    str(row.get("kind") or ""),
                    status,
                    str(row.get("tweet_id") or ""),
                    str(row.get("event_uuid") or ""),
                    str(row.get("author_id") or ""),
                    str(row.get("author_username") or ""),
                    str(row.get("conversation_id") or ""),
                    str(row.get("trigger") or ""),
                    str(row.get("summary_json") or "{}"),
                    str(row.get("meta_json") or "{}"),
                    str(row.get("rubric_version") or ""),
                    int(row.get("created_at") or now),
                    int(row.get("expires_at") or now),
                    int(decided_at) if decided_at is not None else None,
                    row.get("decided_action"),
                    row.get("decided_by_platform"),
                    row.get("decided_by_user_id"),
                    row.get("decided_by_chat_id"),
                    str(row.get("delivery_owner") or ""),
                    int(row["dispatch_claimed_at"])
                    if row.get("dispatch_claimed_at") is not None
                    else None,
                    str(row.get("dispatch_owner") or ""),
                    str(row.get("dispatch_result") or ""),
                    str(row.get("error") or ""),
                    int(row.get("tool_gate_resolved") or 0),
                    0,
                    0,
                    terminal_at,
                ),
            )
        self._set_seq_at_least(conn, "approval_request_id", max_request_id)
        max_delivery_id = 0
        for row in data["deliveries"]:
            delivery_id = int(row.get("id") or 0)
            if delivery_id <= 0:
                delivery_id = self._next_seq(conn, "approval_delivery")
            max_delivery_id = max(max_delivery_id, delivery_id)
            conn.execute(
                "INSERT INTO approval_deliveries(profile_id, id, request_id, platform,"
                " chat_id, message_id, status, error, created_at)"
                " VALUES(?,?,?,?,?,?,?,?,?)",
                (
                    self.profile_id,
                    delivery_id,
                    str(row.get("request_id") or ""),
                    str(row.get("platform") or ""),
                    str(row.get("chat_id") or ""),
                    str(row.get("message_id") or ""),
                    str(row.get("status") or ""),
                    str(row.get("error") or ""),
                    int(row.get("created_at") or now),
                ),
            )
        self._set_seq_at_least(conn, "approval_delivery", max_delivery_id)
        for row in sorted(
            data["dedupe"],
            key=lambda r: (int(r.get("created_at") or 0), str(r.get("kind") or ""), str(r.get("value") or "")),
        ):
            conn.execute(
                "INSERT INTO approval_dedupe"
                "(profile_id, kind, value, created_at, seq) VALUES(?,?,?,?,?)",
                (
                    self.profile_id,
                    str(row.get("kind") or ""),
                    str(row.get("value") or ""),
                    int(row.get("created_at") or now),
                    self._next_seq(conn, "approval_dedupe"),
                ),
            )
        max_audit_id = 0
        for row in data["audit"]:
            audit_id = int(row.get("id") or 0)
            if audit_id <= 0:
                audit_id = self._next_seq(conn, "approval_audit")
            max_audit_id = max(max_audit_id, audit_id)
            conn.execute(
                "INSERT INTO approval_audit(profile_id, id, ts, request_id, action,"
                " actor_platform, actor_user_id, actor_chat_id, detail)"
                " VALUES(?,?,?,?,?,?,?,?,?)",
                (
                    self.profile_id,
                    audit_id,
                    int(row.get("ts") or now),
                    str(row.get("request_id") or ""),
                    str(row.get("action") or ""),
                    str(row.get("actor_platform") or ""),
                    str(row.get("actor_user_id") or ""),
                    str(row.get("actor_chat_id") or ""),
                    str(row.get("detail") or ""),
                ),
            )
        self._set_seq_at_least(conn, "approval_audit", max_audit_id)
        counts = dict(data["counts"])
        got = {
            "requests": self._count_tx(conn, "approval_requests"),
            "deliveries": self._count_tx(conn, "approval_deliveries"),
            "dedupe": self._count_tx(conn, "approval_dedupe"),
            "audit": self._count_tx(conn, "approval_audit"),
        }
        if (
            got["requests"] < counts["requests"]
            or got["deliveries"] < counts["deliveries"]
            or got["dedupe"] < counts["dedupe"]
            or got["audit"] < counts["audit"]
        ):
            raise StoreError("legacy approvals row count mismatch")
        counts["total"] = counts["total"]
        return counts

    def _count_tx(self, conn, table: str) -> int:
        row = conn.execute(
            f"SELECT COUNT(*) AS n FROM {table} WHERE profile_id=?",
            (self.profile_id,),
        ).fetchone()
        return int(row["n"]) if row is not None else 0

    def _prepare_legacy_reactions(self, path: str) -> dict:
        tables = _read_legacy_sqlite(path, "reactions.sqlite3")
        claims = tables.get("like_claims", [])
        optouts = tables.get("like_optout", [])
        audit = tables.get("like_audit", [])
        total = len(claims) + len(optouts) + len(audit)
        return {
            "claims": claims,
            "optouts": optouts,
            "audit": audit,
            "counts": {
                "like_claims": len(claims),
                "like_optout": len(optouts),
                "like_audit": len(audit),
                "total": total,
            },
        }

    def _import_legacy_reactions_tx(self, conn, data: dict, now: int) -> dict:
        per_day_global = {}
        per_day_user = {}
        max_last = 0
        for row in data["claims"]:
            tweet_id = str(row.get("tweet_id") or "")
            if not tweet_id:
                raise StoreError("legacy reaction claim missing tweet_id")
            author = _normalize_author(row.get("author_username"))
            day = str(row.get("day") or _utc_day(now))
            claimed_at = int(row.get("claimed_at") or now)
            max_last = max(max_last, claimed_at)
            conn.execute(
                "INSERT INTO reaction_claims(profile_id, tweet_id, status,"
                " author_id, author_username, day, claimed_at, posted_at, undo_deadline,"
                " decision, confidence, reason_code, reason, rubric_version,"
                " rubric_sha256, error, updated_at)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    self.profile_id,
                    tweet_id,
                    str(row.get("status") or "claimed"),
                    str(row.get("author_id") or ""),
                    author,
                    day,
                    claimed_at,
                    int(row["posted_at"]) if row.get("posted_at") is not None else None,
                    int(row["undo_deadline"])
                    if row.get("undo_deadline") is not None
                    else None,
                    str(row.get("decision") or ""),
                    float(row["confidence"]) if row.get("confidence") is not None else None,
                    str(row.get("reason_code") or ""),
                    str(row.get("reason") or ""),
                    str(row.get("rubric_version") or ""),
                    str(row.get("rubric_sha256") or ""),
                    str(row.get("error") or ""),
                    now,
                ),
            )
            per_day_global[day] = per_day_global.get(day, 0) + 1
            if author:
                key = (day, author)
                per_day_user[key] = per_day_user.get(key, 0) + 1
        for day, count in per_day_global.items():
            conn.execute(
                "INSERT INTO usage_counters"
                "(profile_id, scope, day, subject, count) VALUES(?,?,?,?,?)",
                (self.profile_id, "like", day, "", int(count)),
            )
        for (day, author), count in per_day_user.items():
            conn.execute(
                "INSERT INTO usage_counters"
                "(profile_id, scope, day, subject, count) VALUES(?,?,?,?,?)",
                (self.profile_id, "like", day, author, int(count)),
            )
        if max_last:
            self._set_cooldown(conn, "like", "", max_last)
        for row in sorted(
            data["optouts"],
            key=lambda r: (int(r.get("created_at") or 0), str(r.get("kind") or ""), str(r.get("value") or "")),
        ):
            kind = str(row.get("kind") or "")
            value = str(row.get("value") or "")
            if kind == "author":
                value = _normalize_author(value)
            if kind not in ("tweet", "author") or not value:
                continue
            conn.execute(
                "INSERT INTO reaction_optouts"
                "(profile_id, kind, value, created_at, seq) VALUES(?,?,?,?,?)",
                (
                    self.profile_id,
                    kind,
                    value,
                    int(row.get("created_at") or now),
                    self._next_seq(conn, "reaction_optout"),
                ),
            )
        max_audit_id = 0
        for row in data["audit"]:
            audit_id = int(row.get("id") or 0)
            if audit_id <= 0:
                audit_id = self._next_seq(conn, "reaction_audit")
            max_audit_id = max(max_audit_id, audit_id)
            conn.execute(
                "INSERT INTO reaction_audit(profile_id, id, ts, tweet_id, action,"
                " status, actor, detail) VALUES(?,?,?,?,?,?,?,?)",
                (
                    self.profile_id,
                    audit_id,
                    int(row.get("ts") or now),
                    str(row.get("tweet_id") or ""),
                    str(row.get("action") or ""),
                    str(row.get("status") or ""),
                    str(row.get("actor") or ""),
                    str(row.get("detail") or ""),
                ),
            )
        self._set_seq_at_least(conn, "reaction_audit", max_audit_id)
        counts = dict(data["counts"])
        if (
            self._count_tx(conn, "reaction_claims") < counts["like_claims"]
            or self._count_tx(conn, "reaction_optouts") < counts["like_optout"]
            or self._count_tx(conn, "reaction_audit") < counts["like_audit"]
        ):
            raise StoreError("legacy reactions row count mismatch")
        self._prune_reaction_claims(conn)
        self._prune_reaction_optouts(conn)
        self._prune_usage_counters(conn, _utc_day(now))
        return counts

    # ── legacy export ───────────────────────────────────────────────────────
    def export_legacy(self, out_dir, now=None) -> dict:
        out_dir = os.path.abspath(os.path.expanduser(str(out_dir)))
        os.makedirs(out_dir, mode=0o700, exist_ok=True)
        with contextlib.suppress(OSError):
            os.chmod(out_dir, 0o700)
        now = self.now() if now is None else int(now)
        today = _utc_day(now)
        with _open_lock(self.state_dir, exclusive=False):
            conn = self._connect()
            try:
                conn.execute("BEGIN")
                try:
                    state_data = self._export_state_tx(conn, today)
                    approvals_rows = self._export_approvals_tx(conn)
                    reactions_rows = self._export_reactions_tx(conn)
                finally:
                    with contextlib.suppress(Exception):
                        conn.execute("ROLLBACK")
            finally:
                conn.close()

        state_path = os.path.join(out_dir, "state.json")
        with open(state_path, "w", encoding="utf-8") as fh:
            json.dump(state_data, fh, indent=2, sort_keys=True)
        with contextlib.suppress(OSError):
            os.chmod(state_path, 0o600)

        approvals_path = os.path.join(out_dir, "approvals.sqlite3")
        self._write_legacy_approvals(approvals_path, approvals_rows)
        reactions_path = os.path.join(out_dir, "reactions.sqlite3")
        self._write_legacy_reactions(reactions_path, reactions_rows)

        files = {}
        for name, path in (
            ("state.json", state_path),
            ("approvals.sqlite3", approvals_path),
            ("reactions.sqlite3", reactions_path),
        ):
            files[name] = {
                "path": path,
                "sha256": _sha256_file(path),
                "bytes": os.path.getsize(path),
            }
        return {
            "exported_at": now,
            "out_dir": out_dir,
            "files": files,
            "row_counts": {
                "approvals_requests": len(approvals_rows["requests"]),
                "approvals_deliveries": len(approvals_rows["deliveries"]),
                "approvals_dedupe": len(approvals_rows["dedupe"]),
                "approvals_audit": len(approvals_rows["audit"]),
                "reaction_claims": len(reactions_rows["like_claims"]),
                "reaction_optouts": len(reactions_rows["like_optout"]),
                "reaction_audit": len(reactions_rows["like_audit"]),
            },
        }

    def _export_state_tx(self, conn, today: str) -> dict:
        since_row = conn.execute(
            "SELECT value FROM state_kv WHERE profile_id=? AND key='since_id'",
            (self.profile_id,),
        ).fetchone()
        claimed_rows = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM reply_claims WHERE profile_id=?"
                " ORDER BY seq ASC, tweet_id ASC",
                (self.profile_id,),
            ).fetchall()
        ]
        replied_ids = []
        claims = {}
        direct_replies = {}
        for row in claimed_rows:
            tid = str(row["tweet_id"])
            status = str(row["status"] or "")
            if status in ("replied", "direct_replied"):
                if tid not in replied_ids:
                    replied_ids.append(tid)
                if str(row["kind"] or "") in ("operator_reply", "direct_reply") or int(row["direct"] or 0):
                    direct_replies[tid] = {
                        "reply_id": str(row["reply_id"] or ""),
                        "at": int(row["claimed_at"] or row["updated_at"] or 0),
                    }
            else:
                claims[tid] = {
                    "author": str(row["author"] or ""),
                    "event_uuid": str(row["event_uuid"] or ""),
                    "send_started": bool(int(row["send_started"] or 0)),
                    "kind": str(row["kind"] or "mention"),
                    "status": status,
                    "counted": bool(int(row["counted"] or 0)),
                    "day": str(row["day"] or ""),
                    "request_id": str(row["request_id"] or ""),
                    "at": int(row["claimed_at"] or row["updated_at"] or 0),
                }
                if str(row["reply_id"] or ""):
                    claims[tid]["reply_id"] = str(row["reply_id"])
                if row.get("failed_at") is not None:
                    claims[tid]["failed_at"] = int(row["failed_at"])
        replied_ids = replied_ids[-MAX_REPLY_IDS:]
        events = [
            str(r["event_uuid"])
            for r in conn.execute(
                "SELECT event_uuid FROM event_dedupe WHERE profile_id=?"
                " ORDER BY seq ASC",
                (self.profile_id,),
            ).fetchall()
        ][-MAX_EVENT_DEDUPE:]
        replies_global = self._usage_tx(conn, "reply", today, "")
        per_user = {}
        for row in conn.execute(
            "SELECT subject, count FROM usage_counters"
            " WHERE profile_id=? AND scope='reply' AND day=? AND subject!=''",
            (self.profile_id, today),
        ).fetchall():
            if int(row["count"] or 0):
                per_user[str(row["subject"])] = int(row["count"])
        counts = {"replies": replies_global} if replies_global else {}
        originals = {
            "last_post_at": 0,
            "day": today,
            "day_count": 0,
            "recent": [],
        }
        original_row = conn.execute(
            "SELECT last_post_at, day, day_count FROM original_state"
            " WHERE profile_id=?",
            (self.profile_id,),
        ).fetchone()
        if original_row is not None:
            originals["last_post_at"] = float(original_row["last_post_at"] or 0)
            originals["day"] = str(original_row["day"] or today)
            originals["day_count"] = int(original_row["day_count"] or 0)
        recent_rows = conn.execute(
            "SELECT tweet_id, text, at FROM original_recent WHERE profile_id=?"
            " ORDER BY seq ASC",
            (self.profile_id,),
        ).fetchall()
        originals["recent"] = [
            {
                "id": str(r["tweet_id"] or ""),
                "text": str(r["text"] or ""),
                "at": int(r["at"] or 0),
            }
            for r in recent_rows
        ][-MAX_ORIGINAL_RECENT:]
        return {
            "since_id": str(since_row["value"]) if since_row is not None else None,
            "replied_ids": replied_ids,
            "seen_event_uuids": events,
            "claims": claims,
            "per_user_day": per_user,
            "day": today,
            "counts": counts,
            "direct_replies": direct_replies,
            "originals": originals,
        }

    def _export_approvals_tx(self, conn) -> dict:
        requests = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM approval_requests WHERE profile_id=? ORDER BY id ASC",
                (self.profile_id,),
            ).fetchall()
        ]
        deliveries = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM approval_deliveries WHERE profile_id=? ORDER BY id ASC",
                (self.profile_id,),
            ).fetchall()
        ]
        dedupe = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM approval_dedupe WHERE profile_id=? ORDER BY seq ASC",
                (self.profile_id,),
            ).fetchall()
        ]
        audit = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM approval_audit WHERE profile_id=? ORDER BY id ASC",
                (self.profile_id,),
            ).fetchall()
        ]
        return {
            "requests": requests,
            "deliveries": deliveries,
            "dedupe": dedupe,
            "audit": audit,
        }

    def _export_reactions_tx(self, conn) -> dict:
        claims = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM reaction_claims WHERE profile_id=? ORDER BY claimed_at ASC, tweet_id ASC",
                (self.profile_id,),
            ).fetchall()
        ]
        optouts = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM reaction_optouts WHERE profile_id=? ORDER BY seq ASC",
                (self.profile_id,),
            ).fetchall()
        ]
        audit = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM reaction_audit WHERE profile_id=? ORDER BY id ASC",
                (self.profile_id,),
            ).fetchall()
        ]
        return {
            "like_claims": claims,
            "like_optout": optouts,
            "like_audit": audit,
        }

    @staticmethod
    def _write_legacy_approvals(path: str, rows: dict) -> None:
        if os.path.exists(path):
            os.remove(path)
        conn = sqlite3.connect(path)
        try:
            conn.executescript(
                """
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
            )
            for row in rows["requests"]:
                conn.execute(
                    "INSERT INTO requests(id, request_id, kind, status, tweet_id,"
                    " event_uuid, author_id, author_username, conversation_id, trigger,"
                    " summary_json, meta_json, rubric_version, created_at, expires_at,"
                    " decided_at, decided_action, decided_by_platform,"
                    " decided_by_user_id, decided_by_chat_id, delivery_owner,"
                    " dispatch_claimed_at, dispatch_owner, dispatch_result, error,"
                    " tool_gate_resolved)"
                    " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        int(row.get("id") or 0) or None,
                        str(row.get("request_id") or ""),
                        str(row.get("kind") or ""),
                        str(row.get("status") or ""),
                        str(row.get("tweet_id") or ""),
                        str(row.get("event_uuid") or ""),
                        str(row.get("author_id") or ""),
                        str(row.get("author_username") or ""),
                        str(row.get("conversation_id") or ""),
                        str(row.get("trigger") or ""),
                        str(row.get("summary_json") or "{}"),
                        str(row.get("meta_json") or "{}"),
                        str(row.get("rubric_version") or ""),
                        int(row.get("created_at") or 0),
                        int(row.get("expires_at") or 0),
                        row.get("decided_at"),
                        row.get("decided_action"),
                        row.get("decided_by_platform"),
                        row.get("decided_by_user_id"),
                        row.get("decided_by_chat_id"),
                        str(row.get("delivery_owner") or ""),
                        row.get("dispatch_claimed_at"),
                        str(row.get("dispatch_owner") or ""),
                        str(row.get("dispatch_result") or ""),
                        str(row.get("error") or ""),
                        int(row.get("tool_gate_resolved") or 0),
                    ),
                )
            for row in rows["deliveries"]:
                conn.execute(
                    "INSERT INTO deliveries(id, request_id, platform, chat_id,"
                    " message_id, status, error, created_at)"
                    " VALUES(?,?,?,?,?,?,?,?)",
                    (
                        int(row.get("id") or 0) or None,
                        str(row.get("request_id") or ""),
                        str(row.get("platform") or ""),
                        str(row.get("chat_id") or ""),
                        str(row.get("message_id") or ""),
                        str(row.get("status") or ""),
                        str(row.get("error") or ""),
                        int(row.get("created_at") or 0),
                    ),
                )
            for row in rows["dedupe"]:
                conn.execute(
                    "INSERT OR REPLACE INTO dedupe(kind, value, created_at)"
                    " VALUES(?,?,?)",
                    (
                        str(row.get("kind") or ""),
                        str(row.get("value") or ""),
                        int(row.get("created_at") or 0),
                    ),
                )
            for row in rows["audit"]:
                conn.execute(
                    "INSERT INTO audit(id, ts, request_id, action, actor_platform,"
                    " actor_user_id, actor_chat_id, detail)"
                    " VALUES(?,?,?,?,?,?,?,?)",
                    (
                        int(row.get("id") or 0) or None,
                        int(row.get("ts") or 0),
                        str(row.get("request_id") or ""),
                        str(row.get("action") or ""),
                        str(row.get("actor_platform") or ""),
                        str(row.get("actor_user_id") or ""),
                        str(row.get("actor_chat_id") or ""),
                        str(row.get("detail") or ""),
                    ),
                )
            conn.commit()
        finally:
            conn.close()
        with contextlib.suppress(OSError):
            os.chmod(path, 0o600)

    @staticmethod
    def _write_legacy_reactions(path: str, rows: dict) -> None:
        if os.path.exists(path):
            os.remove(path)
        conn = sqlite3.connect(path)
        try:
            conn.executescript(
                """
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
            )
            for row in rows["like_claims"]:
                conn.execute(
                    "INSERT INTO like_claims(tweet_id, status, author_id,"
                    " author_username, day, claimed_at, posted_at, undo_deadline,"
                    " decision, confidence, reason_code, reason, rubric_version,"
                    " rubric_sha256, error) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        str(row.get("tweet_id") or ""),
                        str(row.get("status") or ""),
                        str(row.get("author_id") or ""),
                        str(row.get("author_username") or ""),
                        str(row.get("day") or ""),
                        int(row.get("claimed_at") or 0),
                        row.get("posted_at"),
                        row.get("undo_deadline"),
                        str(row.get("decision") or ""),
                        row.get("confidence"),
                        str(row.get("reason_code") or ""),
                        str(row.get("reason") or ""),
                        str(row.get("rubric_version") or ""),
                        str(row.get("rubric_sha256") or ""),
                        str(row.get("error") or ""),
                    ),
                )
            for row in rows["like_optout"]:
                conn.execute(
                    "INSERT OR REPLACE INTO like_optout(kind, value, created_at)"
                    " VALUES(?,?,?)",
                    (
                        str(row.get("kind") or ""),
                        str(row.get("value") or ""),
                        int(row.get("created_at") or 0),
                    ),
                )
            for row in rows["like_audit"]:
                conn.execute(
                    "INSERT INTO like_audit(id, ts, tweet_id, action, status, actor, detail)"
                    " VALUES(?,?,?,?,?,?,?)",
                    (
                        int(row.get("id") or 0) or None,
                        int(row.get("ts") or 0),
                        str(row.get("tweet_id") or ""),
                        str(row.get("action") or ""),
                        str(row.get("status") or ""),
                        str(row.get("actor") or ""),
                        str(row.get("detail") or ""),
                    ),
                )
            conn.commit()
        finally:
            conn.close()
        with contextlib.suppress(OSError):
            os.chmod(path, 0o600)

    # ── verified backup / restore ───────────────────────────────────────────
    def backup(self, dest_dir, now=None) -> dict:
        dest_dir = os.path.abspath(os.path.expanduser(str(dest_dir)))
        os.makedirs(dest_dir, mode=0o700, exist_ok=True)
        with contextlib.suppress(OSError):
            os.chmod(dest_dir, 0o700)
        now = self.now() if now is None else int(now)
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(now))
        backup_dir = os.path.join(dest_dir, f"backup-{stamp}-{os.getpid()}")
        suffix = 1
        while os.path.exists(backup_dir):
            backup_dir = os.path.join(dest_dir, f"backup-{stamp}-{os.getpid()}-{suffix}")
            suffix += 1
        os.makedirs(backup_dir, mode=0o700)
        with contextlib.suppress(OSError):
            os.chmod(backup_dir, 0o700)
        backup_db = os.path.join(backup_dir, "xbot.sqlite3")
        with _open_lock(self.state_dir, exclusive=False):
            src = self._connect()
            dst = sqlite3.connect(backup_db)
            try:
                src.backup(dst)
                dst.commit()
            except sqlite3.Error as exc:
                raise StoreError("store backup failed") from exc
            finally:
                dst.close()
                src.close()
        with contextlib.suppress(OSError):
            os.chmod(backup_db, 0o600)
        digest = _sha256_file(backup_db)
        manifest = {
            "format": "xbot-sqlite-backup-v1",
            "created_at": now,
            "source_profile_key": self.profile_key,
            "files": {
                "xbot.sqlite3": {
                    "sha256": digest,
                    "bytes": os.path.getsize(backup_db),
                }
            },
        }
        manifest_path = os.path.join(backup_dir, "manifest.json")
        with open(manifest_path, "w", encoding="utf-8") as fh:
            json.dump(manifest, fh, indent=2, sort_keys=True)
        with contextlib.suppress(OSError):
            os.chmod(manifest_path, 0o600)
        return {
            "backup_dir": backup_dir,
            "manifest": manifest_path,
            "sha256": digest,
            "files": manifest["files"],
        }

    def restore(self, backup_dir, now=None) -> dict:
        """Restore a verified backup into this profile's state directory."""
        return restore_backup(
            backup_dir,
            state_dir=self.state_dir,
            now=self.now() if now is None else int(now),
        )


def _resolve_state_dir(profile_home=None, state_dir=None, settings=None) -> str:
    if state_dir is not None:
        return os.path.abspath(os.path.expanduser(str(state_dir)))
    config = xbot_settings.PluginConfig(settings=settings, profile_home=profile_home)
    return os.path.abspath(os.path.expanduser(str(config.state_dir)))


def restore_backup(
    backup_dir,
    *,
    profile_home=None,
    state_dir=None,
    settings=None,
    now=None,
) -> dict:
    """Verify a backup without opening the live DB and atomically restore it.

    Works when the live database is missing, corrupt, or has an unknown schema,
    checksum, or profile mismatch. Never migrates/imports the live database
    before replacement and preserves mode 0600 on the restored file.
    """
    target_dir = _resolve_state_dir(
        profile_home=profile_home, state_dir=state_dir, settings=settings
    )
    target_key = hashlib.sha256(
        os.path.realpath(target_dir).encode("utf-8")
    ).hexdigest()
    backup_dir = os.path.abspath(os.path.expanduser(str(backup_dir)))
    manifest_path = os.path.join(backup_dir, "manifest.json")
    try:
        with open(manifest_path, "r", encoding="utf-8") as fh:
            manifest = json.load(fh)
    except Exception as exc:
        raise StoreError("backup manifest missing or invalid") from exc
    if not isinstance(manifest, dict):
        raise StoreError("backup manifest missing or invalid")
    files = manifest.get("files")
    entry = files.get("xbot.sqlite3") if isinstance(files, dict) else None
    if not isinstance(entry, dict) or not entry.get("sha256"):
        raise StoreError("backup manifest missing database entry")
    if str(manifest.get("source_profile_key") or "") != target_key:
        raise StoreError("backup manifest profile key mismatch")
    backup_db = os.path.join(backup_dir, "xbot.sqlite3")
    if not os.path.isfile(backup_db):
        raise StoreError("backup database missing")
    digest = _sha256_file(backup_db)
    if digest != str(entry["sha256"]):
        raise StoreError("backup database checksum mismatch")
    if entry.get("bytes") is not None:
        try:
            expected_bytes = int(entry["bytes"])
        except (TypeError, ValueError):
            raise StoreError("backup manifest invalid byte count")
        if os.path.getsize(backup_db) != expected_bytes:
            raise StoreError("backup database size mismatch")
    verify_conn = None
    try:
        verify_conn = sqlite3.connect(
            f"file:{urllib.parse.quote(backup_db, safe='/')}?mode=ro",
            uri=True,
            timeout=5.0,
        )
        integrity = verify_conn.execute("PRAGMA integrity_check").fetchone()
        if integrity is None or str(integrity[0]).lower() != "ok":
            raise StoreError("backup database integrity check failed")
        row = verify_conn.execute(
            "SELECT value FROM meta WHERE key='profile_key' LIMIT 1"
        ).fetchone()
        if row is None or str(row[0]) != target_key:
            raise StoreError("backup profile key mismatch")
        rows = verify_conn.execute(
            "SELECT version, name, ddl_sha256 FROM schema_migrations ORDER BY version"
        ).fetchall()
        if len(rows) != len(MIGRATIONS):
            raise StoreError("backup schema migration mismatch")
        for row, expected in zip(rows, MIGRATIONS):
            if (
                int(row[0]) != expected["version"]
                or str(row[1]) != expected["name"]
                or str(row[2]) != expected["ddl_sha256"]
            ):
                raise StoreError("backup schema checksum mismatch")
    except StoreError:
        raise
    except sqlite3.Error as exc:
        raise StoreError("backup database unreadable") from exc
    finally:
        if verify_conn is not None:
            verify_conn.close()
    os.makedirs(target_dir, mode=0o700, exist_ok=True)
    with contextlib.suppress(OSError):
        os.chmod(target_dir, 0o700)
    live_db = os.path.join(target_dir, "xbot.sqlite3")
    with _open_lock(target_dir):
        if os.path.exists(live_db):
            live_conn = None
            try:
                live_conn = sqlite3.connect(live_db, timeout=1.0, isolation_level=None)
                live_conn.execute("PRAGMA busy_timeout=1000")
                live_conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            except Exception:
                pass
            finally:
                if live_conn is not None:
                    with contextlib.suppress(Exception):
                        live_conn.close()
        fd, tmp = tempfile.mkstemp(
            dir=target_dir, prefix=".xbot-restore-", suffix=".tmp"
        )
        try:
            with os.fdopen(fd, "wb") as dst, open(backup_db, "rb") as src:
                shutil.copyfileobj(src, dst)
                dst.flush()
                os.fsync(dst.fileno())
            with contextlib.suppress(OSError):
                os.chmod(tmp, 0o600)
            for suffix in ("-wal", "-shm"):
                with contextlib.suppress(FileNotFoundError):
                    os.remove(live_db + suffix)
            os.replace(tmp, live_db)
            with contextlib.suppress(OSError):
                os.chmod(live_db, 0o600)
            with contextlib.suppress(OSError):
                dir_fd = os.open(target_dir, os.O_RDONLY)
                try:
                    os.fsync(dir_fd)
                finally:
                    os.close(dir_fd)
        finally:
            if os.path.exists(tmp):
                with contextlib.suppress(OSError):
                    os.remove(tmp)
    return {
        "restored": True,
        "backup_dir": backup_dir,
        "sha256": str(entry["sha256"]),
        "state_dir": target_dir,
        "profile_key": target_key,
        "now": int(now if now is not None else time.time()),
    }


def open_store(
    *,
    profile_home=None,
    state_dir=None,
    settings=None,
    now=None,
    busy_timeout_ms=None,
):
    """Open the authoritative profile-scoped store (migrates/imports on first open)."""
    resolved = _resolve_state_dir(
        profile_home=profile_home, state_dir=state_dir, settings=settings
    )
    if callable(now):
        now_fn = now
    elif now is not None:
        stamp = int(now)
        now_fn = lambda: stamp
    else:
        now_fn = time.time
    return SqliteStore(
        resolved, profile_home, now_fn, busy_timeout_ms=busy_timeout_ms
    )


# ── CLI ──────────────────────────────────────────────────────────────────────
def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="xbot_store.py")
    parser.add_argument("--profile-home", default=None)
    parser.add_argument("--state-dir", default=None)
    parser.add_argument("--json", action="store_true", dest="as_json")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("status")
    sub.add_parser("verify")
    sub.add_parser("migrate")
    p_export = sub.add_parser("export-legacy")
    p_export.add_argument("--out", required=True)
    p_backup = sub.add_parser("backup")
    p_backup.add_argument("--out", required=True)
    p_restore = sub.add_parser("restore")
    p_restore.add_argument("--backup-dir", required=True)
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    if args.command == "restore":
        try:
            out = restore_backup(
                args.backup_dir,
                profile_home=args.profile_home,
                state_dir=args.state_dir,
            )
        except StoreError as exc:
            print(
                json.dumps({"ok": False, "error": str(exc)}, sort_keys=True),
                file=sys.stderr,
            )
            return 1
        print(json.dumps(out, indent=2, sort_keys=True, default=str))
        return 0
    store = open_store(profile_home=args.profile_home, state_dir=args.state_dir)
    if args.command == "status":
        out = store.status()
    elif args.command == "verify":
        out = store.verify()
    elif args.command == "migrate":
        out = store.migrate()
    elif args.command == "export-legacy":
        out = store.export_legacy(args.out)
    else:
        out = store.backup(args.out)
    print(json.dumps(out, indent=2, sort_keys=True, default=str))
    if args.command == "verify" and not out.get("ok"):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
