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
import errno
import fcntl
import hashlib
import json
import logging
import os
import re
import secrets
import shutil
import sqlite3
import sys
import tempfile
import time
import urllib.parse
from abc import ABC, abstractmethod
from typing import Any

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
    def transaction(self): ...

    @abstractmethod
    def read(self): ...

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
        max_user_day=None, now=None, send_started=False, lease_queue_id=None,
        lease_owner="", lease_fencing_token=None,
    ) -> ClaimResult: ...

    @abstractmethod
    def mark_send_started(self, tweet_id, now=None) -> ClaimResult: ...

    @abstractmethod
    def fail_mention(self, tweet_id, now=None, error="") -> bool: ...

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
    def record_abstain(
        self, tweet_id, *, author="", event_uuid="", now=None
    ) -> bool: ...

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
        allow_send_started=False,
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
    def release_operator_reply(self, tweet_id, now=None) -> bool: ...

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
    def has_event(self, event_uuid, *, dry_run=False) -> bool: ...

    @abstractmethod
    def remember_event(self, event_uuid, now=None, *, dry_run=False) -> None: ...

    @abstractmethod
    def check_original_limits(self, now, daily_cap, min_interval) -> str: ...

    @abstractmethod
    def reserve_original(
        self, text, now, daily_cap, min_interval, duplicate_check=None
    ): ...

    @abstractmethod
    def complete_original(self, seq, tweet_id, now=None) -> bool: ...

    @abstractmethod
    def release_original(self, seq, previous=None, now=None) -> bool: ...

    @abstractmethod
    def original_recent_texts(self, limit=None) -> list[str]: ...

    @abstractmethod
    def remember_provenance(self, tweet_id, provenance, now=None): ...

    @abstractmethod
    def lookup_provenance(self, tweet_ids, limit=None) -> list: ...

    @abstractmethod
    def audit(self, action, detail="", now=None) -> None: ...

    # Store-primitive helpers exposed so broker/reaction layers never reach
    # into private SqliteStore methods or rely on a SQLite-specific backend.
    @abstractmethod
    def next_seq(self, conn, name): ...

    @abstractmethod
    def set_seq_at_least(self, conn, name, value): ...

    @abstractmethod
    def usage_count_tx(self, conn, scope, day, subject="") -> int: ...

    @abstractmethod
    def increment_usage_tx(self, conn, scope, day, subject, delta): ...

    @abstractmethod
    def set_cooldown_tx(self, conn, scope, subject, last_at): ...

    @abstractmethod
    def get_cooldown_tx(self, conn, scope, subject) -> int: ...

    @abstractmethod
    def run_count_tx(self, conn, run_key, now) -> int: ...

    @abstractmethod
    def bump_run_usage_tx(self, conn, run_key, now) -> int: ...

    @abstractmethod
    def prune_usage_counters(self, conn, today): ...

    @abstractmethod
    def prune_reaction_claims(self, conn, limit=None): ...

    @abstractmethod
    def prune_reaction_optouts(self, conn, limit=None): ...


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
REPLY_NOTICE_ACTIVE_MAX = 200
REPLY_NOTICE_HISTORY_MAX = 5000
REPLY_NOTICE_TTL = 3600
REPLY_NOTICE_HISTORY_TTL = 30 * 86400
REPLY_NOTICE_STATES = ("pending", "sending", "sent", "failed", "expired")
_REPLY_NOTICE_ID = re.compile(r"[1-9][0-9]{0,18}")
_REPLY_NOTICE_REF = re.compile(r"ref-[0-9a-f]{16}")
_REPLY_NOTICE_REASONS = (
    "no_target", "queue_full", "ttl_expired", "stale_sending_recovered",
    "delivery_failed", "delivery_timeout", "invalid_payload",
)
MAX_USAGE_DAYS = 31
MAX_REACTION_CLAIMS = 5000
MAX_REACTION_OPTOUTS = 5000
STORE_AUDIT_MAX = 1000
DEFAULT_APPROVAL_AUDIT_MAX = 1000
DEFAULT_REACTION_AUDIT_MAX = 1000
RUN_USAGE_TTL_SECONDS = 24 * 3600
STORE_BUSY_TIMEOUT_MS = 5000
STORE_LOCK_TIMEOUT = STORE_BUSY_TIMEOUT_MS / 1000.0
SQLITE_HEADER = b"SQLite format 3\x00"
_SCHEMA_MIGRATIONS_DDL = (
    "CREATE TABLE IF NOT EXISTS schema_migrations ("
    "version INTEGER PRIMARY KEY, name TEXT NOT NULL,"
    " ddl_sha256 TEXT NOT NULL, applied_at INTEGER NOT NULL DEFAULT 0)"
)
PENDING_STATUSES = ("pending_delivery", "delivering", "pending")
TERMINAL_STATUSES = (
    "dispatched",
    "denied",
    "expired",
    "delivery_failed",
    "gate_rejected",
    "post_failed",
    "dispatch_failed",
    "unknown",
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
    """CREATE TABLE dry_run_events (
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
        delivery_attempts INTEGER NOT NULL DEFAULT 0,
        delivery_next_attempt_at INTEGER NOT NULL DEFAULT 0,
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
        request_id TEXT NOT NULL DEFAULT '',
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
    """CREATE TABLE original_provenance (
        profile_id TEXT NOT NULL,
        tweet_id TEXT NOT NULL,
        entry_json TEXT NOT NULL DEFAULT '{}',
        saved_at REAL NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (profile_id, tweet_id)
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
    "CREATE INDEX idx_approval_requests_kind_tweet_status ON approval_requests(profile_id, kind, tweet_id, status)",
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

_OUTBOUND_DDL = (
    """CREATE TABLE outbound_actions (
        profile_id TEXT NOT NULL,
        action_id TEXT NOT NULL,
        request_id TEXT,
        action_source TEXT NOT NULL,
        action_kind TEXT NOT NULL,
        account_id TEXT NOT NULL DEFAULT '',
        claim_key TEXT NOT NULL,
        target_tweet_id TEXT NOT NULL DEFAULT '',
        author_id TEXT NOT NULL DEFAULT '',
        author_username TEXT NOT NULL DEFAULT '',
        conversation_id TEXT NOT NULL DEFAULT '',
        override_scope_json TEXT NOT NULL DEFAULT '{}',
        scope_json TEXT NOT NULL DEFAULT '{}',
        scope_sha256 TEXT NOT NULL DEFAULT '',
        args_json TEXT NOT NULL DEFAULT '{}',
        args_sha256 TEXT NOT NULL DEFAULT '',
        state TEXT NOT NULL DEFAULT 'approved',
        version INTEGER NOT NULL DEFAULT 0,
        created_at INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL DEFAULT 0,
        terminal_at INTEGER,
        dispatch_claimed_at INTEGER,
        lease_owner TEXT NOT NULL DEFAULT '',
        lease_fencing_token INTEGER,
        lease_expires_at INTEGER,
        write_started_at INTEGER,
        writer_fencing_token INTEGER,
        post_id TEXT NOT NULL DEFAULT '',
        x_request_id TEXT NOT NULL DEFAULT '',
        http_status INTEGER,
        error_class TEXT NOT NULL DEFAULT '',
        error_detail TEXT NOT NULL DEFAULT '',
        retry_after INTEGER,
        reconcile_owner TEXT NOT NULL DEFAULT '',
        reconcile_fencing_token INTEGER,
        reconcile_expires_at INTEGER,
        reconcile_attempts INTEGER NOT NULL DEFAULT 0,
        last_reconcile_at INTEGER,
        next_reconcile_at INTEGER NOT NULL DEFAULT 0,
        reconcile_evidence_json TEXT NOT NULL DEFAULT '{}',
        resolution_source TEXT NOT NULL DEFAULT '',
        resolution_detail TEXT NOT NULL DEFAULT '',
        PRIMARY KEY (profile_id, action_id),
        UNIQUE (profile_id, request_id)
    )""",
    """CREATE UNIQUE INDEX ux_outbound_active_claim
        ON outbound_actions(profile_id, claim_key)
        WHERE state IN ('approved','dispatching','posted','unknown')""",
    """CREATE INDEX idx_outbound_state
        ON outbound_actions(profile_id, state, updated_at)""",
    """CREATE INDEX idx_outbound_target
        ON outbound_actions(profile_id, target_tweet_id)""",
    """CREATE TABLE outbound_action_events (
        profile_id TEXT NOT NULL,
        id INTEGER NOT NULL,
        action_id TEXT NOT NULL,
        ts INTEGER NOT NULL DEFAULT 0,
        event TEXT NOT NULL DEFAULT '',
        state TEXT NOT NULL DEFAULT '',
        request_id TEXT NOT NULL DEFAULT '',
        post_id TEXT NOT NULL DEFAULT '',
        error_class TEXT NOT NULL DEFAULT '',
        http_status INTEGER,
        x_request_id TEXT NOT NULL DEFAULT '',
        retry_after INTEGER,
        detail TEXT NOT NULL DEFAULT '',
        PRIMARY KEY (profile_id, id)
    )""",
    """CREATE INDEX idx_outbound_events_action
        ON outbound_action_events(profile_id, action_id, id)""",
    """INSERT OR IGNORE INTO meta(profile_id, key, value)
        SELECT profile_id, 'outbound_migration_backfill', '1'
        FROM meta WHERE key='profile_key'""",
)

_ALLOWLIST_DDL = (
    """CREATE TABLE allowlist_state (
        profile_id TEXT NOT NULL,
        generation INTEGER NOT NULL DEFAULT 0,
        ids_json TEXT NOT NULL DEFAULT '[]',
        handles_json TEXT NOT NULL DEFAULT '[]',
        entries_json TEXT NOT NULL DEFAULT '[]',
        fingerprint TEXT NOT NULL DEFAULT '',
        updated_at INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (profile_id)
    )""",
    """CREATE TABLE allowlist_resolutions (
        profile_id TEXT NOT NULL,
        handle TEXT NOT NULL,
        user_id TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL DEFAULT '',
        source TEXT NOT NULL DEFAULT '',
        added_by TEXT NOT NULL DEFAULT '',
        resolved_at INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL DEFAULT 0,
        attempts INTEGER NOT NULL DEFAULT 0,
        error TEXT NOT NULL DEFAULT '',
        PRIMARY KEY (profile_id, handle)
    )""",
    """CREATE TABLE allowlist_revocations (
        profile_id TEXT NOT NULL,
        user_id TEXT NOT NULL,
        revoked_at INTEGER NOT NULL DEFAULT 0,
        source TEXT NOT NULL DEFAULT '',
        PRIMARY KEY (profile_id, user_id)
    )""",
    "ALTER TABLE reply_claims ADD COLUMN allowlist_generation INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE approval_requests ADD COLUMN allowlist_generation INTEGER NOT NULL DEFAULT 0",
)

_PRESEND_RETRY_DDL = (
    "ALTER TABLE approval_requests ADD COLUMN presend_attempts INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE approval_requests ADD COLUMN presend_next_attempt_at INTEGER NOT NULL DEFAULT 0",
)

_APPROVAL_INBOX_DDL = (
    "ALTER TABLE approval_requests ADD COLUMN priority TEXT NOT NULL DEFAULT ''",
    "ALTER TABLE approval_requests ADD COLUMN risk TEXT NOT NULL DEFAULT ''",
    "ALTER TABLE approval_requests ADD COLUMN approval_reason TEXT NOT NULL DEFAULT ''",
    "ALTER TABLE approval_requests ADD COLUMN scope_kind TEXT NOT NULL DEFAULT ''",
    """CREATE TABLE approval_inbox_messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        profile_id TEXT NOT NULL,
        platform TEXT NOT NULL,
        chat_id TEXT NOT NULL,
        message_id TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL DEFAULT 'creating',
        last_request_id TEXT NOT NULL DEFAULT '',
        created_at INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL DEFAULT 0,
        error TEXT NOT NULL DEFAULT ''
    )""",
    """CREATE INDEX idx_approval_inbox_messages_chat
        ON approval_inbox_messages(profile_id, platform, chat_id, status)""",
    """CREATE INDEX idx_approval_inbox_messages_message
        ON approval_inbox_messages(profile_id, platform, chat_id, message_id)""",
    """CREATE TABLE approval_inbox_deliveries (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        profile_id TEXT NOT NULL,
        request_id TEXT NOT NULL,
        inbox_message_id INTEGER NOT NULL DEFAULT 0,
        platform TEXT NOT NULL DEFAULT '',
        chat_id TEXT NOT NULL DEFAULT '',
        message_id TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL DEFAULT '',
        error TEXT NOT NULL DEFAULT '',
        created_at INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL DEFAULT 0
    )""",
    """CREATE INDEX idx_approval_inbox_deliveries_message
        ON approval_inbox_deliveries(profile_id, inbox_message_id, status)""",
    """CREATE INDEX idx_approval_inbox_deliveries_lookup
        ON approval_inbox_deliveries(profile_id, platform, chat_id, message_id, status)""",
    """CREATE INDEX idx_approval_inbox_deliveries_request
        ON approval_inbox_deliveries(profile_id, request_id, status)""",
)

_REPLY_NOTICE_DDL = (
    "ALTER TABLE reply_claims ADD COLUMN outcome_notice_queued INTEGER NOT NULL DEFAULT 0",
    """CREATE TABLE reply_outcome_notices (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        profile_id TEXT NOT NULL,
        outcome TEXT NOT NULL DEFAULT 'posted' CHECK (outcome='posted'),
        source_tweet_id TEXT NOT NULL,
        reply_id TEXT NOT NULL,
        request_ref TEXT NOT NULL DEFAULT '',
        turn_ref TEXT NOT NULL DEFAULT '',
        session_ref TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL CHECK (status IN ('pending','sending','sent','failed','expired')),
        platform TEXT NOT NULL DEFAULT '',
        reason TEXT NOT NULL DEFAULT '',
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        sending_until INTEGER NOT NULL DEFAULT 0,
        UNIQUE (profile_id, outcome, source_tweet_id, reply_id)
    )""",
    """CREATE INDEX idx_reply_outcome_notice_status
        ON reply_outcome_notices(profile_id, status, id)""",
    """CREATE INDEX idx_reply_outcome_notice_terminal
        ON reply_outcome_notices(profile_id, updated_at DESC, id DESC)
        WHERE status IN ('sent','failed','expired')""",
    """CREATE INDEX idx_reply_outcome_notice_reply
        ON reply_outcome_notices(profile_id, reply_id, id)""",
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
    {"version": 5, "name": "outbound_actions", "statements": _OUTBOUND_DDL},
    {"version": 6, "name": "allowlist_identity", "statements": _ALLOWLIST_DDL},
    {
        "version": 7,
        "name": "approval_inbox_and_delivery_recovery",
        "statements": _APPROVAL_INBOX_DDL,
    },
    {
        "version": 8,
        "name": "presend_retry_state",
        "statements": _PRESEND_RETRY_DDL,
    },
    {"version": 9, "name": "reply_outcome_notices", "statements": _REPLY_NOTICE_DDL},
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


def utc_day(ts) -> str:
    return time.strftime("%Y-%m-%d", time.gmtime(int(ts)))


_utc_day = utc_day


def _sha256_file(path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _normalize_author(value) -> str:
    return str(value or "").strip().lower().lstrip("@")
def approval_metadata(kind, trigger="", summary=None, meta=None) -> dict:
    """Deterministic priority/risk/scope/reason metadata for an approval request."""
    s = summary if isinstance(summary, dict) else {}
    m = meta if isinstance(meta, dict) else {}
    kind_l = str(kind or "reply").strip().lower()
    trigger_l = str(trigger or "").strip()
    override_scope = s.get("override_scope")
    if not isinstance(override_scope, dict) or not override_scope:
        override_scope = m.get("override_scope")
    has_override = isinstance(override_scope, dict) and bool(override_scope)
    direct = bool(s.get("direct_reply") is True or m.get("direct_reply") is True)
    reason = str(s.get("approval_reason") or m.get("approval_reason") or "").strip()
    if kind_l == "tool":
        priority, risk, scope_kind = "urgent", "high", "tool"
        fallback = "tool_call"
    elif kind_l == "like":
        priority, risk, scope_kind = "medium", "low", "like"
        fallback = "like_proposal"
    else:
        if has_override:
            priority, risk, scope_kind = "high", "high", "override"
            fallback = "third_party_thread_override"
        elif direct:
            priority, risk, scope_kind = "high", "medium", "direct_reply"
            fallback = "operator_reply"
        else:
            priority, risk, scope_kind = "medium", "medium", "reply"
            fallback = trigger_l or "approval_required"
    if not reason:
        reason = fallback
    return {
        "priority": priority,
        "risk": risk,
        "scope_kind": scope_kind,
        "approval_reason": str(reason)[:120],
    }




def _normalize_user_id(value) -> str:
    text = str(value or "").strip()
    if not text or not text.isascii() or not text.isdigit():
        return ""
    return text


def _claim_cap_subject(row=None, author_id="", author="") -> str:
    """Per-user cap identity: immutable numeric author ID, else legacy handle."""
    if row is not None:
        try:
            row_id = _normalize_user_id(row["author_id"])
        except (IndexError, KeyError):
            row_id = ""
        if row_id:
            return row_id
        try:
            return _normalize_author(row["author"])
        except (IndexError, KeyError):
            return ""
    return _normalize_user_id(author_id) or _normalize_author(author)


def _dedupe_limited(items, limit):
    """Return up to ``limit`` unique items preserving latest-occurrence order."""
    seen = set()
    unique = []
    for item in reversed(list(items)):
        if item in seen:
            continue
        seen.add(item)
        unique.append(item)
    unique.reverse()
    if limit is not None:
        unique = unique[-int(limit):]
    return unique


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
def _open_lock(state_dir, *, exclusive=True, timeout=None, timeout_ms=None):
    """Cross-process/thread store lock: exclusive for open/restore, shared for IO.

    Acquisition is non-blocking with a bounded deadline derived from the
    SQLite busy timeout (or an explicit timeout in seconds/milliseconds) so a
    hung lock holder cannot block every caller forever; exceeding the deadline
    fails closed with StoreError.
    """
    path = os.path.join(state_dir, ".xbot_store.open.lock")
    fd = None
    try:
        fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
        with contextlib.suppress(OSError):
            os.chmod(path, 0o600)
        flags = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
        if timeout_ms is not None:
            wait_seconds = max(0, int(timeout_ms)) / 1000.0
        elif timeout is not None:
            wait_seconds = max(0.0, float(timeout))
        else:
            wait_seconds = STORE_LOCK_TIMEOUT
        deadline = time.monotonic() + wait_seconds
        while True:
            try:
                fcntl.flock(fd, flags | fcntl.LOCK_NB)
                break
            except OSError as exc:
                if exc.errno not in (errno.EACCES, errno.EAGAIN):
                    raise StoreError("store lock failed") from exc
                if time.monotonic() >= deadline:
                    raise StoreError("store lock timeout") from exc
                time.sleep(0.01)
        yield
    finally:
        if fd is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)


def _validate_db_file(path: str, *, allow_empty=False) -> None:
    """Fail closed on an existing empty or non-SQLite database file."""
    if not os.path.exists(path):
        return
    if not os.path.isfile(path):
        raise StoreError("store database is corrupt")
    try:
        size = os.path.getsize(path)
    except OSError as exc:
        raise StoreError("store database unreadable") from exc
    if size == 0:
        if allow_empty:
            return
        raise StoreError("store database is empty or corrupt")
    if size < len(SQLITE_HEADER):
        raise StoreError("store database header invalid")
    try:
        with open(path, "rb") as fh:
            header = fh.read(len(SQLITE_HEADER))
    except OSError as exc:
        raise StoreError("store database unreadable") from exc
    if header != SQLITE_HEADER:
        raise StoreError("store database header invalid")


def _normalize_sql(sql) -> str:
    return " ".join(str(sql or "").split())


_EXPECTED_SCHEMA_CACHE = None


def _expected_schema_objects():
    """Build the exact expected schema object map from embedded migrations."""
    global _EXPECTED_SCHEMA_CACHE
    if _EXPECTED_SCHEMA_CACHE is not None:
        return _EXPECTED_SCHEMA_CACHE
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute(_SCHEMA_MIGRATIONS_DDL)
        for migration in MIGRATIONS:
            for statement in migration["statements"]:
                conn.execute(statement)
        rows = conn.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master"
            " WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
        ).fetchall()
        _EXPECTED_SCHEMA_CACHE = {
            (str(r[0]), str(r[1]), str(r[2])): _normalize_sql(r[3])
            for r in rows
            if r[3] is not None
        }
    finally:
        conn.close()
    return _EXPECTED_SCHEMA_CACHE


def _secure_store_files(db_path: str) -> None:
    for suffix in ("", "-wal", "-shm"):
        with contextlib.suppress(OSError):
            if os.path.exists(db_path + suffix):
                os.chmod(db_path + suffix, 0o600)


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
        self._busy_timeout_explicit = busy_timeout_ms is not None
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

    def _effective_timeout_ms(self, timeout_ms=None) -> int:
        if timeout_ms is not None:
            return max(1, int(timeout_ms))
        if self._busy_timeout_explicit:
            return self.busy_timeout_ms
        return max(1, int(float(STORE_LOCK_TIMEOUT) * 1000))

    def _connect(
        self,
        *,
        wal: bool = False,
        allow_empty: bool = False,
        busy_timeout_ms: int | None = None,
    ) -> sqlite3.Connection:
        _validate_db_file(self.db_path, allow_empty=allow_empty)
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
        _secure_store_files(self.db_path)
        return conn

    @contextlib.contextmanager
    def transaction(self, *, timeout_ms=None):
        effective_ms = self._effective_timeout_ms(timeout_ms)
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
        effective_ms = self._effective_timeout_ms(timeout_ms)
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
        with _open_lock(self.state_dir, timeout_ms=self._effective_timeout_ms(None)):
            conn = None
            created_placeholder = False
            try:
                if not os.path.exists(self.db_path):
                    fd = os.open(
                        self.db_path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600
                    )
                    os.close(fd)
                    created_placeholder = True
                conn = self._connect(wal=True, allow_empty=created_placeholder)
                self._apply_migrations(conn)
                self._bind_profile(conn)
                with contextlib.suppress(OSError):
                    os.chmod(self.db_path, 0o600)
                self._check_and_import_legacy(conn)
            except StoreError:
                if (
                    created_placeholder
                    and conn is None
                    and os.path.exists(self.db_path)
                    and os.path.getsize(self.db_path) == 0
                ):
                    with contextlib.suppress(OSError):
                        os.remove(self.db_path)
                raise
            except sqlite3.DatabaseError as exc:
                raise StoreError("store database error") from exc
            finally:
                if conn is not None:
                    conn.close()
            _secure_store_files(self.db_path)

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
        if pending:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute(_SCHEMA_MIGRATIONS_DDL)
                for migration in pending:
                    for statement in migration["statements"]:
                        conn.execute(statement)
                    if str(migration["name"]) == "approval_inbox_and_delivery_recovery":
                        self._backfill_approval_inbox_tx(conn)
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
        drift = self._schema_errors(conn)
        if drift:
            raise StoreError("store schema invalid: " + "; ".join(drift))

    def _schema_errors(self, conn) -> list:
        errors = []
        try:
            rows = conn.execute(
                "SELECT type, name, tbl_name, sql FROM sqlite_master"
                " WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
            ).fetchall()
        except sqlite3.Error:
            return ["schema unreadable"]
        actual = {
            (str(r[0]), str(r[1]), str(r[2])): _normalize_sql(r[3])
            for r in rows
            if r[3] is not None
        }
        expected = _expected_schema_objects()
        if actual != expected:
            missing = sorted(set(expected) - set(actual))
            extra = sorted(set(actual) - set(expected))
            altered = sorted(
                key
                for key in set(expected) & set(actual)
                if expected[key] != actual[key]
            )
            if missing:
                errors.append("missing schema objects: " + ", ".join(k[1] for k in missing[:5]))
            if extra:
                errors.append("unexpected schema objects: " + ", ".join(k[1] for k in extra[:5]))
            if altered:
                errors.append("altered schema objects: " + ", ".join(k[1] for k in altered[:5]))
            if not (missing or extra or altered):
                errors.append("schema drift")
        return errors

    @staticmethod
    def _backfill_approval_inbox_tx(conn) -> None:
        rows = conn.execute(
            "SELECT profile_id, request_id, kind, trigger, summary_json, meta_json,"
            " priority, risk, approval_reason, scope_kind FROM approval_requests"
        ).fetchall()
        for row in rows:
            if (
                row["priority"]
                and row["risk"]
                and row["approval_reason"]
                and row["scope_kind"]
            ):
                continue
            try:
                summary = json.loads(row["summary_json"] or "{}")
            except ValueError:
                summary = {}
            try:
                meta = json.loads(row["meta_json"] or "{}")
            except ValueError:
                meta = {}
            md = approval_metadata(row["kind"], row["trigger"], summary, meta)
            conn.execute(
                "UPDATE approval_requests SET priority=?, risk=?, approval_reason=?,"
                " scope_kind=? WHERE profile_id=? AND request_id=?",
                (
                    md["priority"],
                    md["risk"],
                    md["approval_reason"],
                    md["scope_kind"],
                    row["profile_id"],
                    row["request_id"],
                ),
            )
        dedupe_rows = conn.execute(
            "SELECT profile_id, kind, value, request_id FROM approval_dedupe"
            " WHERE request_id=''"
        ).fetchall()
        for row in dedupe_rows:
            req_id = SqliteStore._dedupe_request_id_tx(
                conn, row["profile_id"], row["kind"], row["value"]
            )
            if req_id:
                conn.execute(
                    "UPDATE approval_dedupe SET request_id=?"
                    " WHERE profile_id=? AND kind=? AND value=?",
                    (req_id, row["profile_id"], row["kind"], row["value"]),
                )

    @staticmethod
    def _dedupe_request_id_tx(conn, profile_id, dedupe_kind, value):
        kind_s = str(dedupe_kind or "")
        value_s = str(value or "")
        row = None
        if kind_s.endswith(":tweet"):
            kind = kind_s.split(":", 1)[0]
            row = conn.execute(
                "SELECT request_id FROM approval_requests"
                " WHERE profile_id=? AND kind=? AND tweet_id=?"
                " ORDER BY id DESC LIMIT 1",
                (profile_id, kind, value_s),
            ).fetchone()
        elif kind_s == "reply:event":
            row = conn.execute(
                "SELECT request_id FROM approval_requests"
                " WHERE profile_id=? AND kind='reply' AND event_uuid=?"
                " ORDER BY id DESC LIMIT 1",
                (profile_id, value_s),
            ).fetchone()
        elif kind_s == "tool:scope":
            scope = value_s.split(":", 1)[1] if ":" in value_s else value_s
            row = conn.execute(
                "SELECT request_id FROM approval_requests"
                " WHERE profile_id=? AND kind='tool' AND event_uuid=?"
                " ORDER BY id DESC LIMIT 1",
                (profile_id, scope),
            ).fetchone()
        return str(row["request_id"]) if row is not None else ""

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
    def next_seq(self, conn, name: str) -> int:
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

    def set_seq_at_least(self, conn, name: str, value: int) -> None:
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

    def increment_usage_tx(self, conn, scope, day, subject, delta) -> None:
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
            day = utc_day(self.now())
        with self.read() as conn:
            row = conn.execute(
                "SELECT count FROM usage_counters"
                " WHERE profile_id=? AND scope=? AND day=? AND subject=?",
                (self.profile_id, str(scope), str(day), str(subject or "")),
            ).fetchone()
            return int(row["count"]) if row is not None else 0

    def set_cooldown_tx(self, conn, scope, subject, last_at) -> None:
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

    def get_cooldown_tx(self, conn, scope, subject) -> int:
        row = conn.execute(
            "SELECT last_at FROM cooldown_state"
            " WHERE profile_id=? AND scope=? AND subject=?",
            (self.profile_id, str(scope), str(subject or "")),
        ).fetchone()
        return int(row["last_at"]) if row is not None else 0

    def prune_event_dedupe(self, conn) -> None:
        conn.execute(
            "DELETE FROM event_dedupe WHERE profile_id=? AND seq NOT IN ("
            "SELECT seq FROM event_dedupe WHERE profile_id=?"
            " ORDER BY seq DESC LIMIT ?)",
            (self.profile_id, self.profile_id, MAX_EVENT_DEDUPE),
        )

    def _prune_dry_run_events(self, conn) -> None:
        conn.execute(
            "DELETE FROM dry_run_events WHERE profile_id=? AND seq NOT IN ("
            "SELECT seq FROM dry_run_events WHERE profile_id=?"
            " ORDER BY seq DESC LIMIT ?)",
            (self.profile_id, self.profile_id, MAX_EVENT_DEDUPE),
        )

    def prune_original_recent(self, conn) -> None:
        conn.execute(
            "DELETE FROM original_recent WHERE profile_id=? AND seq NOT IN ("
            "SELECT seq FROM original_recent WHERE profile_id=?"
            " ORDER BY seq DESC LIMIT ?)",
            (self.profile_id, self.profile_id, MAX_ORIGINAL_RECENT),
        )

    def prune_reply_claims(self, conn) -> None:
        """Bound terminal/replied claims while never pruning active claims."""
        conn.execute(
            "DELETE FROM reply_claims WHERE profile_id=?"
            " AND status IN ('replied','direct_replied','failed')"
            " AND seq NOT IN (SELECT seq FROM reply_claims WHERE profile_id=?"
            " AND status IN ('replied','direct_replied','failed')"
            " ORDER BY seq DESC LIMIT ?)",
            (self.profile_id, self.profile_id, MAX_REPLY_IDS),
        )

    def prune_reaction_claims(self, conn, limit=None) -> None:
        limit = max(1, int(MAX_REACTION_CLAIMS if limit is None else limit))
        conn.execute(
            "DELETE FROM reaction_claims WHERE profile_id=?"
            " AND status IN ('posted','failed','undone')"
            " AND tweet_id NOT IN (SELECT tweet_id FROM reaction_claims"
            " WHERE profile_id=? ORDER BY claimed_at DESC, tweet_id DESC LIMIT ?)",
            (self.profile_id, self.profile_id, limit),
        )

    def prune_reaction_optouts(self, conn, limit=None) -> None:
        limit = max(1, int(MAX_REACTION_OPTOUTS if limit is None else limit))
        conn.execute(
            "DELETE FROM reaction_optouts WHERE profile_id=? AND seq NOT IN ("
            "SELECT seq FROM reaction_optouts WHERE profile_id=?"
            " ORDER BY seq DESC LIMIT ?)",
            (self.profile_id, self.profile_id, limit),
        )

    def prune_usage_counters(self, conn, today: str) -> None:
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

    def run_count_tx(self, conn, run_key, now: int) -> int:
        conn.execute(
            "DELETE FROM run_usage WHERE profile_id=? AND updated_at < ?",
            (self.profile_id, now - RUN_USAGE_TTL_SECONDS),
        )
        row = conn.execute(
            "SELECT count FROM run_usage WHERE profile_id=? AND run_key=?",
            (self.profile_id, str(run_key)),
        ).fetchone()
        return int(row["count"]) if row is not None else 0

    def bump_run_usage_tx(self, conn, run_key, now: int) -> int:
        count = self.run_count_tx(conn, run_key, now)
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

    def has_event(self, event_uuid, *, dry_run=False) -> bool:
        eid = str(event_uuid or "")
        if not eid:
            return False
        table = "dry_run_events" if dry_run else "event_dedupe"
        with self.read() as conn:
            return (
                conn.execute(
                    f"SELECT 1 FROM {table} WHERE profile_id=? AND event_uuid=?",
                    (self.profile_id, eid),
                ).fetchone()
                is not None
            )

    def remember_event(self, event_uuid, now=None, *, dry_run=False) -> None:
        eid = str(event_uuid or "")
        if not eid:
            return
        now = self.now() if now is None else int(now)
        table = "dry_run_events" if dry_run else "event_dedupe"
        seq_name = "dry_run_event" if dry_run else "event_dedupe"
        prune = self._prune_dry_run_events if dry_run else self.prune_event_dedupe
        with self.transaction() as conn:
            if conn.execute(
                f"SELECT 1 FROM {table} WHERE profile_id=? AND event_uuid=?",
                (self.profile_id, eid),
            ).fetchone():
                return
            conn.execute(
                f"INSERT INTO {table}(profile_id, event_uuid, created_at, seq)"
                " VALUES(?,?,?,?)",
                (self.profile_id, eid, now, self.next_seq(conn, seq_name)),
            )
            prune(conn)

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
        if str(row.get("status") or "") in ("replied", "direct_replied", "abstained"):
            return "already_replied"
        return "already_claimed"

    def is_replied(self, tweet_id) -> bool:
        return self.reply_status(tweet_id) == "already_replied"

    def is_claimed(self, tweet_id) -> bool:
        row = self.get_reply_claim(tweet_id)
        return row is not None and str(row.get("status") or "") not in (
            "replied",
            "direct_replied",
            "abstained",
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
        allow_any_lease=False,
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
        if allow_any_lease:
            pass
        elif allow_expired:
            sql += " AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?"
            params.append(int(now))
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
        author_id="",
        event_uuid="",
        max_day=None,
        max_user_day=None,
        now=None,
        send_started=False,
        lease_queue_id=None,
        lease_owner="",
        lease_fencing_token=None,
        allowlist_generation=None,
        approval_request_id="",
        conversation_id="",
    ) -> ClaimResult:
        tid = str(tweet_id or "").strip()
        if not tid:
            return ClaimResult(False, "missing_tweet_id")
        author_n = _normalize_author(author)
        author_id_n = _normalize_user_id(author_id)
        cap_subject = author_id_n or author_n
        generation = max(0, int(allowlist_generation or 0))
        eid = str(event_uuid or "")
        now = self.now() if now is None else int(now)
        day = utc_day(now)
        lease_requested = bool(
            lease_queue_id not in (None, "", 0, "0")
            or str(lease_owner or "").strip()
            or lease_fencing_token not in (None, "", 0, "0")
        )
        with self.transaction() as conn:
            guard = self._allowlist_claim_guard_tx(
                conn,
                self.profile_id,
                author_id_n,
                generation,
                tweet_id=tid,
                approval_request_id=approval_request_id,
                conversation_id=conversation_id,
            )
            if guard:
                return ClaimResult(False, guard)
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
                global_count = self.usage_count_tx(conn, "reply", day, "")
                if int(max_day) <= 0 or global_count >= int(max_day):
                    return ClaimResult(False, "daily_reply_cap")
            if max_user_day is not None and cap_subject:
                user_count = self.usage_count_tx(conn, "reply", day, cap_subject)
                if int(max_user_day) <= 0 or user_count >= int(max_user_day):
                    return ClaimResult(False, "per_user_reply_cap")
            conn.execute(
                "INSERT INTO reply_claims(profile_id, tweet_id, kind, status, author,"
                " author_id, event_uuid, request_id, day, counted, send_started,"
                " reply_id, direct, claimed_at, created_at, updated_at, seq,"
                " lease_queue_id, lease_owner, lease_fencing_token,"
                " allowlist_generation)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    self.profile_id,
                    tid,
                    "mention",
                    "claimed",
                    author_n,
                    author_id_n,
                    eid,
                    str(approval_request_id or "")[:128],
                    day,
                    1,
                    1 if send_started else 0,
                    "",
                    0,
                    now,
                    now,
                    now,
                    self.next_seq(conn, "reply_claim"),
                    lqid,
                    lowner,
                    ltoken,
                    generation,
                ),
            )
            if eid:
                conn.execute(
                    "INSERT INTO event_dedupe(profile_id, event_uuid, created_at, seq)"
                    " VALUES(?,?,?,?)",
                    (self.profile_id, eid, now, self.next_seq(conn, "event_dedupe")),
                )
                self.prune_event_dedupe(conn)
            self.increment_usage_tx(conn, "reply", day, "", 1)
            if cap_subject:
                self.increment_usage_tx(conn, "reply", day, cap_subject, 1)
            self.prune_usage_counters(conn, day)
        return ClaimResult(True, "")

    def usage_count_tx(self, conn, scope, day, subject) -> int:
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
        *,
        author_id="",
        allowlist_generation=None,
        approval_request_id="",
        conversation_id="",
    ):
        tid = str(tweet_id or "").strip()
        if not tid:
            return False, "missing tweet id"
        author_n = _normalize_author(author)
        author_id_n = _normalize_user_id(author_id)
        cap_subject = author_id_n or author_n
        generation = (
            None if allowlist_generation is None else max(0, int(allowlist_generation))
        )
        eid = str(event_uuid or "")
        now = self.now() if now is None else int(now)
        day = utc_day(now)
        with self.transaction() as conn:
            guard = self._allowlist_claim_guard_tx(
                conn,
                self.profile_id,
                author_id_n,
                generation,
                tweet_id=tid,
                approval_request_id=approval_request_id,
                conversation_id=conversation_id,
            )
            if guard:
                return False, guard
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
                row_generation = int(row["allowlist_generation"] or 0)
                if row_generation != (0 if generation is None else generation):
                    return False, "allowlist_changed"
                conn.execute(
                    "UPDATE reply_claims SET send_started=1, updated_at=?,"
                    " author_id=CASE WHEN ?!='' AND author_id='' THEN ? ELSE author_id END,"
                    " request_id=CASE WHEN request_id='' AND ?!='' THEN ? ELSE request_id END"
                    " WHERE profile_id=? AND tweet_id=?",
                    (
                        now,
                        author_id_n,
                        author_id_n,
                        str(approval_request_id or "")[:128],
                        str(approval_request_id or "")[:128],
                        self.profile_id,
                        tid,
                    ),
                )
                if eid and not conn.execute(
                    "SELECT 1 FROM event_dedupe WHERE profile_id=? AND event_uuid=?",
                    (self.profile_id, eid),
                ).fetchone():
                    conn.execute(
                        "INSERT INTO event_dedupe(profile_id, event_uuid, created_at, seq)"
                        " VALUES(?,?,?,?)",
                        (self.profile_id, eid, now, self.next_seq(conn, "event_dedupe")),
                    )
                    self.prune_event_dedupe(conn)
                self.prune_usage_counters(conn, day)
                return True, ""
            if eid and self._event_uuid_conflict_tx(conn, eid, tid):
                return False, "duplicate_event"
            if max_day is not None:
                global_count = self.usage_count_tx(conn, "reply", day, "")
                if int(max_day) <= 0 or global_count >= int(max_day):
                    return False, "daily reply cap reached"
            if max_user_day is not None and cap_subject:
                user_count = self.usage_count_tx(conn, "reply", day, cap_subject)
                if int(max_user_day) <= 0 or user_count >= int(max_user_day):
                    return False, "per-user daily cap reached"
            conn.execute(
                "INSERT INTO reply_claims(profile_id, tweet_id, kind, status, author,"
                " author_id, event_uuid, request_id, day, counted, send_started,"
                " reply_id, direct, claimed_at, created_at, updated_at, seq,"
                " allowlist_generation)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    self.profile_id,
                    tid,
                    "mention",
                    "claimed",
                    author_n,
                    author_id_n,
                    eid,
                    str(approval_request_id or "")[:128],
                    day,
                    1,
                    1,
                    "",
                    0,
                    now,
                    now,
                    now,
                    self.next_seq(conn, "reply_claim"),
                    generation or 0,
                ),
            )
            if eid and not conn.execute(
                "SELECT 1 FROM event_dedupe WHERE profile_id=? AND event_uuid=?",
                (self.profile_id, eid),
            ).fetchone():
                conn.execute(
                    "INSERT INTO event_dedupe(profile_id, event_uuid, created_at, seq)"
                    " VALUES(?,?,?,?)",
                    (self.profile_id, eid, now, self.next_seq(conn, "event_dedupe")),
                )
                self.prune_event_dedupe(conn)
            self.increment_usage_tx(conn, "reply", day, "", 1)
            if cap_subject:
                self.increment_usage_tx(conn, "reply", day, cap_subject, 1)
            self.prune_usage_counters(conn, day)
            return True, ""

    def mark_send_started(self, tweet_id, now=None) -> ClaimResult:
        """Atomically mark an unsent mention claim as post-attempted (send_started=1)."""
        tid = str(tweet_id or "").strip()
        if not tid:
            return ClaimResult(False, "missing_tweet_id")
        now = self.now() if now is None else int(now)
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM reply_claims WHERE profile_id=? AND tweet_id=?",
                (self.profile_id, tid),
            ).fetchone()
            if row is None:
                return ClaimResult(False, "missing_claim")
            if str(row["kind"] or "mention") != "mention":
                return ClaimResult(False, "claimed_by_another_path")
            if str(row["status"] or "") not in ("claimed", "reserved"):
                return ClaimResult(False, "claim_not_active", str(row["status"] or ""))
            if int(row["send_started"] or 0):
                return ClaimResult(True, "already_send_started")
            cur = conn.execute(
                "UPDATE reply_claims SET send_started=1, updated_at=?"
                " WHERE profile_id=? AND tweet_id=? AND status IN ('claimed','reserved')"
                " AND send_started=0",
                (now, self.profile_id, tid),
            )
            if cur.rowcount != 1:
                return ClaimResult(False, "send_claim_race")
            self.prune_usage_counters(conn, utc_day(now))
            return ClaimResult(True, "")

    def fail_mention(self, tweet_id, now=None, error="") -> bool:
        """Leave a terminal, non-releasable tombstone after a post attempt fails.

        Counters and event dedupe are intentionally kept: the X post outcome is
        ambiguous and replaying it could duplicate a public reply.
        """
        tid = str(tweet_id or "").strip()
        if not tid:
            return False
        now = self.now() if now is None else int(now)
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM reply_claims WHERE profile_id=? AND tweet_id=?",
                (self.profile_id, tid),
            ).fetchone()
            if row is None:
                return False
            if str(row["kind"] or "mention") != "mention":
                return False
            if str(row["status"] or "") in ("replied", "direct_replied"):
                return False
            conn.execute(
                "UPDATE reply_claims SET status='failed', send_started=1,"
                " failed_at=COALESCE(failed_at, ?), updated_at=?"
                " WHERE profile_id=? AND tweet_id=?",
                (now, now, self.profile_id, tid),
            )
            self.prune_reply_claims(conn)
            return True

    def record_reply(self, tweet_id, *, author="", author_id="", reply_id="", now=None):
        tid = str(tweet_id or "").strip()
        if not tid:
            return {"ok": False, "reason": "missing_tweet_id"}
        author_n = _normalize_author(author)
        author_id_n = _normalize_user_id(author_id)
        rid = str(reply_id or "")[:64]
        now = self.now() if now is None else int(now)
        day = utc_day(now)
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
                        self.prune_reply_claims(conn)
                        self.prune_usage_counters(conn, day)
                    return {"ok": True, "idempotent": True}
                was_counted = bool(int(row["counted"] or 0))
                conn.execute(
                    "UPDATE reply_claims SET status='replied', send_started=1,"
                    " reply_id=CASE WHEN ?!='' THEN ? ELSE reply_id END,"
                    " author_id=CASE WHEN ?!='' AND author_id='' THEN ? ELSE author_id END,"
                    " updated_at=?, claimed_at=CASE WHEN claimed_at=0 THEN ? ELSE claimed_at END"
                    " WHERE profile_id=? AND tweet_id=?",
                    (
                        rid,
                        rid,
                        author_id_n,
                        author_id_n,
                        now,
                        now,
                        self.profile_id,
                        tid,
                    ),
                )
                if not was_counted and str(row["kind"] or "mention") == "mention":
                    conn.execute(
                        "UPDATE reply_claims SET counted=1 WHERE profile_id=? AND tweet_id=?",
                        (self.profile_id, tid),
                    )
                    claim_day = str(row["day"] or "") or day
                    self.increment_usage_tx(conn, "reply", claim_day, "", 1)
                    claim_author = _claim_cap_subject(
                        row, author_id=author_id_n, author=author_n
                    )
                    if claim_author:
                        self.increment_usage_tx(conn, "reply", claim_day, claim_author, 1)
                self.prune_reply_claims(conn)
                self.prune_usage_counters(conn, day)
                return {"ok": True, "idempotent": False}
            conn.execute(
                "INSERT INTO reply_claims(profile_id, tweet_id, kind, status, author,"
                " author_id, event_uuid, request_id, day, counted, send_started,"
                " reply_id, direct, claimed_at, created_at, updated_at, seq)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    self.profile_id,
                    tid,
                    "mention",
                    "replied",
                    author_n,
                    author_id_n,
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
                    self.next_seq(conn, "reply_claim"),
                ),
            )
            self.increment_usage_tx(conn, "reply", day, "", 1)
            cap_subject = author_id_n or author_n
            if cap_subject:
                self.increment_usage_tx(conn, "reply", day, cap_subject, 1)
            self.prune_reply_claims(conn)
            self.prune_usage_counters(conn, day)
            return {"ok": True, "idempotent": False}

    def _transition_reply_notices(
        self, conn, *, status, now, predicate, args, reason="", platform=None, sending_until=0,
    ):
        # The caller holds the write transaction across selection and update.
        where = f" WHERE profile_id=? AND {predicate}"
        params = (self.profile_id, *args)
        rows = conn.execute("SELECT * FROM reply_outcome_notices" + where, params).fetchall()
        if rows:
            conn.execute(
                "UPDATE reply_outcome_notices SET status=?, reason=?, updated_at=?,"
                " platform=COALESCE(?, platform), sending_until=?" + where,
                (status, reason, now, platform, sending_until, *params),
            )
        return [dict(row) | {
            "status": status, "reason": reason, "updated_at": now,
            "platform": row["platform"] if platform is None else platform,
            "sending_until": sending_until,
        } for row in rows]

    def _maintain_reply_notices(self, conn, now):
        return self._transition_reply_notices(
            conn, status="failed", reason="stale_sending_recovered", now=now,
            predicate="status='sending' AND sending_until<=?", args=(now,),
        ) + self._transition_reply_notices(
            conn, status="expired", reason="ttl_expired", now=now,
            predicate="status='pending' AND created_at<=?", args=(now - REPLY_NOTICE_TTL,),
        )

    def _prune_reply_notices(self, conn, now):
        conn.execute(
            "DELETE FROM reply_outcome_notices WHERE profile_id=?"
            " AND status IN ('sent','failed','expired') AND (updated_at<=? OR id IN ("
            "SELECT id FROM reply_outcome_notices WHERE profile_id=?"
            " AND status IN ('sent','failed','expired') ORDER BY updated_at DESC, id DESC LIMIT -1 OFFSET ?))",
            (self.profile_id, now - REPLY_NOTICE_HISTORY_TTL, self.profile_id, REPLY_NOTICE_HISTORY_MAX),
        )

    def enqueue_reply_notice(self, tweet_id, reply_id, platform, *, refs=("", "", "")):
        if not reply_notice_id(tweet_id) or not reply_notice_id(reply_id):
            return None
        if platform not in ("", "matrix", "telegram"):
            return None
        request_ref, turn_ref, session_ref = map(reply_notice_ref, refs)
        with self.transaction(timeout_ms=500) as conn:
            now = self.now()
            # Keep the dedupe bit until the claim itself ages out, even if notice history is pruned.
            claim = conn.execute(
                "UPDATE reply_claims SET outcome_notice_queued=1 WHERE profile_id=?"
                " AND tweet_id=? AND reply_id=? AND status='replied' AND kind='mention'"
                " AND direct=0 AND outcome_notice_queued=0",
                (self.profile_id, tweet_id, reply_id),
            )
            if claim.rowcount != 1:
                return None
            recovered = self._maintain_reply_notices(conn, now)
            active = conn.execute(
                "SELECT COUNT(*) FROM reply_outcome_notices WHERE profile_id=?"
                " AND status IN ('pending','sending')", (self.profile_id,),
            ).fetchone()[0]
            reason = ""
            if not platform:
                reason = "no_target"
            elif active >= REPLY_NOTICE_ACTIVE_MAX:
                reason = "queue_full"
            inserted = conn.execute(
                "INSERT INTO reply_outcome_notices(profile_id, source_tweet_id, reply_id,"
                " request_ref, turn_ref, session_ref, platform, status, reason, created_at, updated_at)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(profile_id, outcome, source_tweet_id, reply_id)"
                " DO NOTHING",
                (self.profile_id, tweet_id, reply_id, request_ref, turn_ref, session_ref,
                 platform, "failed" if reason else "pending", reason, now, now),
            )
            row = conn.execute(
                "SELECT * FROM reply_outcome_notices WHERE profile_id=? AND id=?",
                (self.profile_id, inserted.lastrowid),
            ).fetchone() if inserted.rowcount else None
            self._prune_reply_notices(conn, now)
        for item in recovered:
            _log_reply_notice(item)
        if row is not None:
            _log_reply_notice(row)
            return dict(row)
        return None

    def claim_reply_notice(self, platform, lease_seconds, *, sweep=False):
        with self.transaction(timeout_ms=500) as conn:
            now = self.now()
            recovered = self._maintain_reply_notices(conn, now)
            pending = conn.execute(
                "SELECT id FROM reply_outcome_notices WHERE profile_id=? AND status='pending'"
                " ORDER BY id LIMIT 1", (self.profile_id,),
            ).fetchone()
            rows = self._transition_reply_notices(
                conn, status="sending", now=now, platform=platform,
                sending_until=now + lease_seconds, predicate="id=? AND status='pending'",
                args=(pending["id"],),
            ) if pending is not None else []
            if sweep or recovered:
                self._prune_reply_notices(conn, now)
        for item in recovered + rows:
            _log_reply_notice(item)
        return rows[0] if rows else None

    def finish_reply_notice(self, notice_id, *, reason=""):
        if reason and reason not in _REPLY_NOTICE_REASONS:
            reason = "delivery_failed"
        with self.transaction(timeout_ms=500) as conn:
            now = self.now()
            rows = self._transition_reply_notices(
                conn, status="failed" if reason else "sent", reason=reason, now=now,
                predicate="id=? AND status='sending' AND sending_until>?", args=(notice_id, now),
            )
            if rows:
                self._prune_reply_notices(conn, now)
        for row in rows:
            _log_reply_notice(row)
        return bool(rows)

    def record_abstain(
        self, tweet_id, *, author="", author_id="", event_uuid="", now=None
    ) -> bool:
        """Mark a mention terminal without consuming reply caps or posting."""
        tid = str(tweet_id or "").strip()
        if not tid:
            return False
        author_n = _normalize_author(author)
        author_id_n = _normalize_user_id(author_id)
        eid = str(event_uuid or "")
        now = self.now() if now is None else int(now)
        day = utc_day(now)
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM reply_claims WHERE profile_id=? AND tweet_id=?",
                (self.profile_id, tid),
            ).fetchone()
            if row is not None:
                status = str(row["status"] or "")
                if status in ("replied", "direct_replied"):
                    return True
                if str(row["kind"] or "mention") != "mention":
                    return False
                if status == "abstained":
                    return True
                if (
                    status not in ("claimed", "reserved")
                    or int(row["send_started"] or 0)
                    or row["failed_at"] is not None
                ):
                    return False
                was_counted = bool(int(row["counted"] or 0))
                owned_eid = str(row["event_uuid"] or "")
                claim_day = _valid_day(row["day"]) or day
                claim_author = _claim_cap_subject(
                    row, author_id=author_id_n, author=author_n
                )
                cur = conn.execute(
                    "UPDATE reply_claims SET status='abstained', counted=0,"
                    " send_started=0, updated_at=?, failed_at=COALESCE(failed_at, ?),"
                    " author_id=CASE WHEN ?!='' AND author_id='' THEN ? ELSE author_id END"
                    " WHERE profile_id=? AND tweet_id=? AND kind='mention'"
                    " AND status IN ('claimed','reserved') AND send_started=0"
                    " AND failed_at IS NULL",
                    (now, now, author_id_n, author_id_n, self.profile_id, tid),
                )
                if cur.rowcount != 1:
                    return False
                if was_counted:
                    self.increment_usage_tx(conn, "reply", claim_day, "", -1)
                    if claim_author:
                        self.increment_usage_tx(conn, "reply", claim_day, claim_author, -1)
                if owned_eid:
                    eid = eid or owned_eid
            else:
                conn.execute(
                    "INSERT INTO reply_claims(profile_id, tweet_id, kind, status, author,"
                    " author_id, event_uuid, request_id, day, counted, send_started,"
                    " reply_id, direct, claimed_at, created_at, updated_at, seq,"
                    " lease_queue_id, lease_owner, lease_fencing_token)"
                    " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        self.profile_id,
                        tid,
                        "mention",
                        "abstained",
                        author_n,
                        author_id_n,
                        eid,
                        "",
                        day,
                        0,
                        0,
                        "",
                        0,
                        now,
                        now,
                        now,
                        self.next_seq(conn, "reply_claim"),
                        0,
                        "",
                        0,
                    ),
                )
            if eid and not conn.execute(
                "SELECT 1 FROM event_dedupe WHERE profile_id=? AND event_uuid=?",
                (self.profile_id, eid),
            ).fetchone():
                conn.execute(
                    "INSERT INTO event_dedupe(profile_id, event_uuid, created_at, seq)"
                    " VALUES(?,?,?,?)",
                    (self.profile_id, eid, now, self.next_seq(conn, "event_dedupe")),
                )
                self.prune_event_dedupe(conn)
            self.prune_reply_claims(conn)
            self.prune_usage_counters(conn, day)
            return True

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
        allow_send_started=False,
        allow_any_lease=False,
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
        if int(row["send_started"] or 0) and not allow_send_started:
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
                allow_any_lease=allow_any_lease,
            ):
                return False
        elif row_bound:
            # Queue-bound pre-dispatch claims may only be released by the
            # owning lease/fence (or fenced recovery with allow_expired=True).
            return False
        send_clause = "" if allow_send_started else " AND send_started=0"
        cur = conn.execute(
            "DELETE FROM reply_claims"
            " WHERE profile_id=? AND tweet_id=? AND kind='mention'"
            " AND status IN ('claimed','reserved')" + send_clause +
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
            self.increment_usage_tx(conn, "reply", claim_day, "", -1)
            claim_author = _claim_cap_subject(row)
            if claim_author:
                self.increment_usage_tx(conn, "reply", claim_day, claim_author, -1)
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
        self.prune_usage_counters(conn, _utc_day(now))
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
        allow_send_started=False,
    ) -> bool:
        """Release only an in-flight mention claim.

        Replied/direct/failed terminal tombstones are never deleted or
        decremented. Post-attempt claims (send_started=1) are refused unless
        the caller explicitly proved the post was never attempted
        (allow_send_started=True). Queue-bound claims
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
                allow_send_started=allow_send_started,
            )

    def operator_reply_gate_reason(
        self,
        author,
        *,
        author_id="",
        max_day=None,
        max_user_day=None,
        cooldown_seconds=0,
        now=None,
    ) -> str:
        author_n = _normalize_user_id(author_id) or _normalize_author(author)
        now = self.now() if now is None else int(now)
        day = utc_day(now)
        with self.read() as conn:
            if max_day is not None:
                count = self.usage_count_tx(conn, "reply", day, "")
                if int(max_day) <= 0 or count >= int(max_day):
                    return "daily_reply_cap"
            if max_user_day is not None and author_n:
                count = self.usage_count_tx(conn, "reply", day, author_n)
                if int(max_user_day) <= 0 or count >= int(max_user_day):
                    return "per_user_reply_cap"
            if int(cooldown_seconds or 0) > 0:
                last = self.get_cooldown_tx(conn, "operator_reply", "")
                if last and now - last < int(cooldown_seconds):
                    return "operator_reply_cooldown"
            return ""

    def claim_operator_reply(
        self,
        tweet_id,
        *,
        author="",
        author_id="",
        request_id="",
        max_day=None,
        max_user_day=None,
        cooldown_seconds=0,
        now=None,
        allowlist_generation=None,
    ) -> str:
        tid = str(tweet_id or "").strip()
        if not tid:
            return "missing_tweet_id"
        author_n = _normalize_author(author)
        author_id_n = _normalize_user_id(author_id)
        cap_subject = author_id_n or author_n
        generation = max(0, int(allowlist_generation or 0))
        now = self.now() if now is None else int(now)
        day = utc_day(now)
        with self.transaction() as conn:
            guard = self._allowlist_claim_guard_tx(
                conn, self.profile_id, author_id_n, generation
            )
            if guard:
                return guard
            if conn.execute(
                "SELECT 1 FROM reply_claims WHERE profile_id=? AND tweet_id=?",
                (self.profile_id, tid),
            ).fetchone():
                return "already_claimed"
            if max_day is not None:
                count = self.usage_count_tx(conn, "reply", day, "")
                if int(max_day) <= 0 or count >= int(max_day):
                    return "daily_reply_cap"
            if max_user_day is not None and cap_subject:
                count = self.usage_count_tx(conn, "reply", day, cap_subject)
                if int(max_user_day) <= 0 or count >= int(max_user_day):
                    return "per_user_reply_cap"
            if int(cooldown_seconds or 0) > 0:
                last = self.get_cooldown_tx(conn, "operator_reply", "")
                if last and now - last < int(cooldown_seconds):
                    return "operator_reply_cooldown"
            conn.execute(
                "INSERT INTO reply_claims(profile_id, tweet_id, kind, status, author,"
                " author_id, event_uuid, request_id, day, counted, send_started,"
                " reply_id, direct, claimed_at, created_at, updated_at, seq,"
                " allowlist_generation)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    self.profile_id,
                    tid,
                    "operator_reply",
                    "reserved",
                    author_n,
                    author_id_n,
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
                    self.next_seq(conn, "reply_claim"),
                    generation,
                ),
            )
            self.increment_usage_tx(conn, "reply", day, "", 1)
            if cap_subject:
                self.increment_usage_tx(conn, "reply", day, cap_subject, 1)
            self.set_cooldown_tx(conn, "operator_reply", "", now)
            self.prune_usage_counters(conn, day)
            return ""

    def complete_operator_reply(
        self,
        tweet_id,
        reply_id="",
        *,
        author="",
        author_id="",
        request_id="",
        now=None,
    ):
        tid = str(tweet_id or "").strip()
        if not tid:
            return {"ok": False, "reason": "missing_tweet_id"}
        author_n = _normalize_author(author)
        author_id_n = _normalize_user_id(author_id)
        rid = str(reply_id or "")[:64]
        now = self.now() if now is None else int(now)
        day = utc_day(now)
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
                    " author_id=CASE WHEN ?!='' AND author_id='' THEN ? ELSE author_id END,"
                    " direct=1, updated_at=?"
                    " WHERE profile_id=? AND tweet_id=?",
                    (
                        rid,
                        rid,
                        author_id_n,
                        author_id_n,
                        now,
                        self.profile_id,
                        tid,
                    ),
                )
                if not int(row["counted"] or 0):
                    conn.execute(
                        "UPDATE reply_claims SET counted=1 WHERE profile_id=? AND tweet_id=?",
                        (self.profile_id, tid),
                    )
                    claim_day = str(row["day"] or "") or day
                    self.increment_usage_tx(conn, "reply", claim_day, "", 1)
                    claim_author = _claim_cap_subject(
                        row, author_id=author_id_n, author=author_n
                    )
                    if claim_author:
                        self.increment_usage_tx(conn, "reply", claim_day, claim_author, 1)
                last = self.get_cooldown_tx(conn, "operator_reply", "")
                if now > last:
                    self.set_cooldown_tx(conn, "operator_reply", "", now)
                self.prune_reply_claims(conn)
                self.prune_usage_counters(conn, day)
                return {"ok": True, "idempotent": False}
            conn.execute(
                "INSERT INTO reply_claims(profile_id, tweet_id, kind, status, author,"
                " author_id, event_uuid, request_id, day, counted, send_started,"
                " reply_id, direct, claimed_at, created_at, updated_at, seq)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    self.profile_id,
                    tid,
                    "operator_reply",
                    "replied",
                    author_n,
                    author_id_n,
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
                    self.next_seq(conn, "reply_claim"),
                ),
            )
            self.increment_usage_tx(conn, "reply", day, "", 1)
            cap_subject = author_id_n or author_n
            if cap_subject:
                self.increment_usage_tx(conn, "reply", day, cap_subject, 1)
            self.set_cooldown_tx(conn, "operator_reply", "", now)
            self.prune_reply_claims(conn)
            self.prune_usage_counters(conn, day)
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
                claim_day = str(row["day"] or "") or utc_day(now)
                self.increment_usage_tx(conn, "reply", claim_day, "", -1)
                claim_author = _claim_cap_subject(row)
                if claim_author:
                    self.increment_usage_tx(conn, "reply", claim_day, claim_author, -1)
            latest_row = conn.execute(
                "SELECT MAX(claimed_at) AS last FROM reply_claims"
                " WHERE profile_id=? AND kind IN ('operator_reply','direct_reply')"
                " AND status!='failed'",
                (self.profile_id,),
            ).fetchone()
            latest = int((latest_row["last"] if latest_row is not None else 0) or 0)
            self.set_cooldown_tx(conn, "operator_reply", "", latest)
            self.prune_reply_claims(conn)
            self.prune_usage_counters(conn, utc_day(now))
            return True

    def release_operator_reply(self, tweet_id, now=None) -> bool:
        """Release an unsent operator-reply claim before any HTTP attempt."""
        tid = str(tweet_id or "").strip()
        if not tid:
            return False
        now = self.now() if now is None else int(now)
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM reply_claims WHERE profile_id=? AND tweet_id=?",
                (self.profile_id, tid),
            ).fetchone()
            if row is None:
                return False
            if str(row["kind"] or "") != "operator_reply":
                return False
            if str(row["status"] or "") not in ("reserved", "claimed"):
                return False
            if int(row["send_started"] or 0):
                return False
            if int(row["direct"] or 0):
                return False
            if str(row["reply_id"] or "") or row["failed_at"] is not None:
                return False
            cur = conn.execute(
                "DELETE FROM reply_claims"
                " WHERE profile_id=? AND tweet_id=? AND kind='operator_reply'"
                " AND status IN ('reserved','claimed') AND send_started=0"
                " AND direct=0 AND reply_id='' AND failed_at IS NULL",
                (self.profile_id, tid),
            )
            if cur.rowcount != 1:
                return False
            if int(row["counted"] or 0):
                claim_day = str(row["day"] or "") or _utc_day(now)
                self.increment_usage_tx(conn, "reply", claim_day, "", -1)
                claim_author = _claim_cap_subject(row)
                if claim_author:
                    self.increment_usage_tx(conn, "reply", claim_day, claim_author, -1)
            latest_row = conn.execute(
                "SELECT MAX(claimed_at) AS last FROM reply_claims"
                " WHERE profile_id=? AND kind IN ('operator_reply','direct_reply')"
                " AND status!='failed'",
                (self.profile_id,),
            ).fetchone()
            latest = int((latest_row["last"] if latest_row is not None else 0) or 0)
            self.set_cooldown_tx(conn, "operator_reply", "", latest)
            self.prune_usage_counters(conn, _utc_day(now))
            return True

    # ── allowlist identity, generation fence, resolution cache ────────────
    @staticmethod
    def _allowlist_row(row) -> dict:
        if row is None:
            return {
                "generation": 0,
                "ids": [],
                "handles": [],
                "entries": [],
                "fingerprint": "",
                "updated_at": 0,
            }
        try:
            ids = json.loads(str(row["ids_json"] or "[]"))
            handles = json.loads(str(row["handles_json"] or "[]"))
            entries = json.loads(str(row["entries_json"] or "[]"))
        except (TypeError, ValueError) as exc:
            raise StoreError("allowlist snapshot corrupt") from exc
        if (
            not isinstance(ids, list)
            or not isinstance(handles, list)
            or not isinstance(entries, list)
        ):
            raise StoreError("allowlist snapshot corrupt")
        return {
            "generation": int(row["generation"] or 0),
            "ids": [str(item) for item in ids if str(item).isdigit()],
            "handles": [str(item) for item in handles if str(item)],
            "entries": entries,
            "fingerprint": str(row["fingerprint"] or ""),
            "updated_at": int(row["updated_at"] or 0),
        }

    @staticmethod
    def _dispatching_reply_approval_tx(
        conn,
        profile_id,
        *,
        request_id,
        tweet_id,
        author_id,
        generation=None,
        conversation_id="",
    ) -> str:
        """Verify an active operator-approved reply dispatch binding in TX."""
        rid = str(request_id or "").strip()
        tid = str(tweet_id or "").strip()
        uid = _normalize_user_id(author_id)
        if not rid or not tid or not uid:
            return "missing"
        row = conn.execute(
            "SELECT * FROM approval_requests"
            " WHERE profile_id=? AND request_id=?",
            (profile_id, rid),
        ).fetchone()
        if row is None:
            return "missing"
        try:
            row_d = dict(row)
        except (TypeError, ValueError):
            return "missing"
        if str(row_d.get("kind") or "") != "reply":
            return "missing"
        if str(row_d.get("status") or "") not in ("approved", "dispatching"):
            return "missing"
        if str(row_d.get("tweet_id") or "") != tid:
            return "missing"
        if _normalize_user_id(row_d.get("author_id")) != uid:
            return "missing"
        row_conv = str(row_d.get("conversation_id") or "")
        if conversation_id and row_conv != str(conversation_id):
            return "missing"
        try:
            req_gen = int(row_d.get("allowlist_generation") or 0)
        except (TypeError, ValueError):
            return "missing"
        if generation is not None:
            try:
                want_gen = int(generation)
            except (TypeError, ValueError):
                return "missing"
            if req_gen != want_gen:
                return "changed"
        try:
            summary = json.loads(str(row_d.get("summary_json") or "{}"))
            meta = json.loads(str(row_d.get("meta_json") or "{}"))
        except (TypeError, ValueError):
            return "missing"
        if not isinstance(summary, dict) or not isinstance(meta, dict):
            return "missing"
        scope_present = "override_scope" in summary or "override_scope" in meta
        if scope_present:
            s_scope = summary.get("override_scope")
            m_scope = meta.get("override_scope")
            if (
                not isinstance(s_scope, dict)
                or not isinstance(m_scope, dict)
                or s_scope != m_scope
            ):
                return "missing"
            if str(s_scope.get("gate") or "") != "owner_thread":
                return "missing"
            if not isinstance(s_scope.get("author_allowlisted"), bool):
                return "missing"
            if str(s_scope.get("tweet_id") or "") != str(row_d.get("tweet_id") or ""):
                return "missing"
            if _normalize_user_id(s_scope.get("author_id")) != uid:
                return "missing"
            if str(s_scope.get("conversation_id") or "") != row_conv:
                return "missing"
        for container in (summary, meta):
            if (
                str(container.get("approval_reason") or "")
                == "third_party_thread_override"
                and not scope_present
            ):
                return "missing"
        return "ok"

    def verify_dispatching_reply_approval(
        self,
        request_id,
        tweet_id,
        author_id,
        *,
        generation=None,
        conversation_id="",
    ) -> bool:
        with self.transaction() as conn:
            return (
                self._dispatching_reply_approval_tx(
                    conn,
                    self.profile_id,
                    request_id=request_id,
                    tweet_id=tweet_id,
                    author_id=author_id,
                    generation=generation,
                    conversation_id=conversation_id,
                )
                == "ok"
            )

    @staticmethod
    def _allowlist_claim_guard_tx(
        conn,
        profile_id,
        author_id,
        generation,
        *,
        tweet_id="",
        approval_request_id="",
        conversation_id="",
    ) -> str:
        """Enforce the live snapshot generation and author membership in TX."""
        row = conn.execute(
            "SELECT * FROM allowlist_state WHERE profile_id=?",
            (profile_id,),
        ).fetchone()
        if row is None:
            # Legacy stores/tests without a published snapshot retain historical
            # direct-claim behavior; real config loads always publish one.
            return ""
        snapshot = SqliteStore._allowlist_row(row)
        current = int(snapshot.get("generation") or 0)
        try:
            supplied = 0 if generation is None else int(generation)
        except (TypeError, ValueError):
            return "allowlist_changed"
        if supplied != current:
            return "allowlist_changed"
        author_id_n = _normalize_user_id(author_id)
        if not author_id_n:
            return "author_not_allowlisted"
        if author_id_n in set(snapshot.get("ids") or []):
            return ""
        if approval_request_id:
            approval_state = SqliteStore._dispatching_reply_approval_tx(
                conn,
                profile_id,
                request_id=approval_request_id,
                tweet_id=tweet_id,
                author_id=author_id_n,
                generation=current,
                conversation_id=conversation_id,
            )
            if approval_state == "ok":
                return ""
            if approval_state == "changed":
                return "allowlist_changed"
        return "author_not_allowlisted"

    @staticmethod
    def _allowlist_fingerprint(ids) -> str:
        canonical = ",".join(
            sorted({str(item) for item in ids if str(item).isdigit()})
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    @staticmethod
    def _store_audit_tx(conn, profile_id, action, detail, now) -> None:
        try:
            from xbot_approval import safe_error as _safe_error

            safe_detail = _safe_error(detail, 300)
        except Exception:
            safe_detail = str(detail or "")[:300]
        row = conn.execute(
            "SELECT COALESCE(MAX(id), 0) + 1 AS next_id FROM store_audit"
            " WHERE profile_id=?",
            (profile_id,),
        ).fetchone()
        audit_id = int(row["next_id"] or 1)
        conn.execute(
            "INSERT INTO store_audit(profile_id, id, ts, action, detail)"
            " VALUES(?,?,?,?,?)",
            (profile_id, audit_id, int(now), str(action or "")[:64], safe_detail),
        )
        conn.execute(
            "DELETE FROM store_audit WHERE profile_id=? AND id NOT IN ("
            "SELECT id FROM store_audit WHERE profile_id=?"
            " ORDER BY id DESC LIMIT ?)",
            (profile_id, profile_id, STORE_AUDIT_MAX),
        )

    def get_allowlist_snapshot(self) -> dict:
        """Read one complete published allowlist snapshot (never a partial view)."""
        with self.read() as conn:
            row = conn.execute(
                "SELECT * FROM allowlist_state WHERE profile_id=?",
                (self.profile_id,),
            ).fetchone()
            return self._allowlist_row(row)

    def get_allowlist_generation(self) -> int:
        return int(self.get_allowlist_snapshot().get("generation") or 0)

    def publish_allowlist_snapshot(
        self,
        ids,
        handles=(),
        entries=(),
        *,
        source="config",
        now=None,
    ) -> dict:
        """Atomically publish the resolved ID-authoritative allowlist snapshot.

        The generation increments monotonically only when the authoritative ID
        set changes; display handles/status metadata can refresh in place.
        Concurrent readers see either the complete old snapshot or the complete
        new snapshot, never a blank intermediate state.
        """
        clean_ids = sorted(
            {
                str(item).strip()
                for item in (ids or ())
                if str(item).strip().isascii() and str(item).strip().isdigit()
            }
        )
        clean_handles = sorted(
            {
                str(item).strip().lower().lstrip("@")
                for item in (handles or ())
                if str(item).strip()
            }
        )
        clean_entries = list(entries or [])[:200]
        now_i = self.now() if now is None else int(now)
        with self.transaction() as conn:
            revoked_rows = conn.execute(
                "SELECT user_id FROM allowlist_revocations WHERE profile_id=?",
                (self.profile_id,),
            ).fetchall()
            revoked = {
                str(item["user_id"] or "")
                for item in revoked_rows
                if str(item["user_id"] or "").isdigit()
            }
            if revoked:
                clean_ids = [item for item in clean_ids if item not in revoked]
                revoked_handles = set()
                filtered_entries = []
                for entry in clean_entries:
                    if (
                        isinstance(entry, dict)
                        and str(entry.get("user_id") or "") in revoked
                    ):
                        handle = (
                            str(entry.get("handle") or "")
                            .strip()
                            .lower()
                            .lstrip("@")
                        )
                        if handle:
                            revoked_handles.add(handle)
                        updated = dict(entry)
                        updated["status"] = "unresolved"
                        updated["reason"] = "revoked"
                        filtered_entries.append(updated)
                    else:
                        filtered_entries.append(entry)
                clean_entries = filtered_entries[:200]
                resolution_rows = conn.execute(
                    "SELECT handle, user_id FROM allowlist_resolutions"
                    " WHERE profile_id=?",
                    (self.profile_id,),
                ).fetchall()
                for item in resolution_rows:
                    if str(item["user_id"] or "") in revoked:
                        handle = (
                            str(item["handle"] or "")
                            .strip()
                            .lower()
                            .lstrip("@")
                        )
                        if handle:
                            revoked_handles.add(handle)
                if revoked_handles:
                    clean_handles = [
                        item for item in clean_handles if item not in revoked_handles
                    ]
            fingerprint = self._allowlist_fingerprint(clean_ids)
            ids_json = _canonical_json(clean_ids)
            handles_json = _canonical_json(clean_handles)
            entries_json = _canonical_json(clean_entries)
            row = conn.execute(
                "SELECT * FROM allowlist_state WHERE profile_id=?",
                (self.profile_id,),
            ).fetchone()
            current = self._allowlist_row(row)
            changed = (
                row is None
                or current["fingerprint"] != fingerprint
                or current["ids"] != clean_ids
            )
            if changed:
                generation = self.next_seq(conn, "allowlist_generation")
                prev = int(current["generation"] or 0)
                if generation <= prev:
                    generation = prev + 1
                    self.set_seq_at_least(conn, "allowlist_generation", generation)
                if row is None:
                    conn.execute(
                        "INSERT INTO allowlist_state(profile_id, generation, ids_json,"
                        " handles_json, entries_json, fingerprint, updated_at)"
                        " VALUES(?,?,?,?,?,?,?)",
                        (
                            self.profile_id,
                            generation,
                            ids_json,
                            handles_json,
                            entries_json,
                            fingerprint,
                            now_i,
                        ),
                    )
                else:
                    conn.execute(
                        "UPDATE allowlist_state SET generation=?, ids_json=?,"
                        " handles_json=?, entries_json=?, fingerprint=?, updated_at=?"
                        " WHERE profile_id=?",
                        (
                            generation,
                            ids_json,
                            handles_json,
                            entries_json,
                            fingerprint,
                            now_i,
                            self.profile_id,
                        ),
                    )
                self._store_audit_tx(
                    conn,
                    self.profile_id,
                    "allowlist_published",
                    (
                        f"generation={generation} ids={len(clean_ids)} "
                        f"handles={len(clean_handles)} source={str(source or 'config')[:32]}"
                    ),
                    now_i,
                )
            else:
                generation = int(current["generation"] or 0)
                if (
                    current["handles"] != clean_handles
                    or current["entries"] != clean_entries
                ):
                    conn.execute(
                        "UPDATE allowlist_state SET handles_json=?, entries_json=?,"
                        " updated_at=? WHERE profile_id=?",
                        (handles_json, entries_json, now_i, self.profile_id),
                    )
            out = conn.execute(
                "SELECT * FROM allowlist_state WHERE profile_id=?",
                (self.profile_id,),
            ).fetchone()
            result = self._allowlist_row(out)
            result["changed"] = bool(changed)
            return result

    def revoke_allowlist_ids(self, ids, *, source="revoke", now=None) -> dict:
        """Revoke numeric author IDs and bump the generation in one transaction."""
        revoke = {
            str(item).strip()
            for item in (ids or ())
            if str(item).strip().isascii() and str(item).strip().isdigit()
        }
        now_i = self.now() if now is None else int(now)
        with self.transaction() as conn:
            added_tombstones = 0
            for user_id in sorted(revoke):
                cur = conn.execute(
                    "INSERT OR IGNORE INTO allowlist_revocations(profile_id,"
                    " user_id, revoked_at, source) VALUES(?,?,?,?)",
                    (
                        self.profile_id,
                        user_id,
                        now_i,
                        str(source or "revoke")[:32],
                    ),
                )
                added_tombstones += int(cur.rowcount or 0)
            row = conn.execute(
                "SELECT * FROM allowlist_state WHERE profile_id=?",
                (self.profile_id,),
            ).fetchone()
            current = self._allowlist_row(row)
            remaining = [item for item in current["ids"] if item not in revoke]
            if (
                len(remaining) == len(current["ids"])
                and row is not None
                and added_tombstones == 0
            ):
                return current
            generation = self.next_seq(conn, "allowlist_generation")
            prev = int(current["generation"] or 0)
            if generation <= prev:
                generation = prev + 1
                self.set_seq_at_least(conn, "allowlist_generation", generation)
            fingerprint = self._allowlist_fingerprint(remaining)
            ids_json = _canonical_json(sorted(remaining))
            revoked_handles = set()
            filtered_entries = []
            for entry in current["entries"] or []:
                if (
                    isinstance(entry, dict)
                    and str(entry.get("user_id") or "") in revoke
                ):
                    handle = (
                        str(entry.get("handle") or "")
                        .strip()
                        .lower()
                        .lstrip("@")
                    )
                    if handle:
                        revoked_handles.add(handle)
                    updated = dict(entry)
                    updated["status"] = "unresolved"
                    updated["reason"] = "revoked"
                    filtered_entries.append(updated)
                else:
                    filtered_entries.append(entry)
            resolution_rows = conn.execute(
                "SELECT handle, user_id FROM allowlist_resolutions"
                " WHERE profile_id=?",
                (self.profile_id,),
            ).fetchall()
            for item in resolution_rows:
                if str(item["user_id"] or "") in revoke:
                    handle = (
                        str(item["handle"] or "").strip().lower().lstrip("@")
                    )
                    if handle:
                        revoked_handles.add(handle)
            filtered_handles = [
                item for item in current["handles"] if item not in revoked_handles
            ]
            handles_json = _canonical_json(filtered_handles)
            entries_json = _canonical_json(filtered_entries[:200])
            if row is None:
                conn.execute(
                    "INSERT INTO allowlist_state(profile_id, generation, ids_json,"
                    " handles_json, entries_json, fingerprint, updated_at)"
                    " VALUES(?,?,?,?,?,?,?)",
                    (
                        self.profile_id,
                        generation,
                        ids_json,
                        handles_json,
                        entries_json,
                        fingerprint,
                        now_i,
                    ),
                )
            else:
                conn.execute(
                    "UPDATE allowlist_state SET generation=?, ids_json=?,"
                    " handles_json=?, entries_json=?, fingerprint=?, updated_at=?"
                    " WHERE profile_id=?",
                    (
                        generation,
                        ids_json,
                        handles_json,
                        entries_json,
                        fingerprint,
                        now_i,
                        self.profile_id,
                    ),
                )
            self._store_audit_tx(
                conn,
                self.profile_id,
                "allowlist_revoked",
                (
                    f"generation={generation} revoked={len(current['ids']) - len(remaining)} "
                    f"tombstones={added_tombstones} "
                    f"source={str(source or 'revoke')[:32]}"
                ),
                now_i,
            )
            out = conn.execute(
                "SELECT * FROM allowlist_state WHERE profile_id=?",
                (self.profile_id,),
            ).fetchone()
            result = self._allowlist_row(out)
            result["changed"] = True
            return result

    def revoke_allowlist_id(self, user_id, *, source="revoke", now=None) -> dict:
        return self.revoke_allowlist_ids([user_id], source=source, now=now)

    def list_allowlist_revocations(self) -> list[str]:
        with self.read() as conn:
            rows = conn.execute(
                "SELECT user_id FROM allowlist_revocations WHERE profile_id=?"
                " ORDER BY user_id ASC LIMIT 500",
                (self.profile_id,),
            ).fetchall()
            return [str(row["user_id"]) for row in rows]

    def clear_allowlist_revocations(self, ids=None, *, now=None) -> int:
        """Explicitly clear persisted revocation tombstones (all when ids is None)."""
        now_i = self.now() if now is None else int(now)
        params: list[Any] = [self.profile_id]
        sql = "DELETE FROM allowlist_revocations WHERE profile_id=?"
        if ids is not None:
            clean = [
                _normalize_user_id(item)
                for item in ids
                if _normalize_user_id(item)
            ]
            if not clean:
                return 0
            sql += " AND user_id IN (" + ",".join("?" for _ in clean) + ")"
            params.extend(clean)
        with self.transaction() as conn:
            cur = conn.execute(sql, tuple(params))
            cleared = int(cur.rowcount or 0)
            if cleared:
                self._store_audit_tx(
                    conn,
                    self.profile_id,
                    "allowlist_revocations_cleared",
                    f"cleared={cleared}",
                    now_i,
                )
            return cleared

    def bump_allowlist_generation(self, *, source="bump", now=None) -> dict:
        """Monotonically invalidate in-flight admission snapshots without widening."""
        now_i = self.now() if now is None else int(now)
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM allowlist_state WHERE profile_id=?",
                (self.profile_id,),
            ).fetchone()
            current = self._allowlist_row(row)
            generation = self.next_seq(conn, "allowlist_generation")
            prev = int(current["generation"] or 0)
            if generation <= prev:
                generation = prev + 1
                self.set_seq_at_least(conn, "allowlist_generation", generation)
            if row is None:
                conn.execute(
                    "INSERT INTO allowlist_state(profile_id, generation, ids_json,"
                    " handles_json, entries_json, fingerprint, updated_at)"
                    " VALUES(?,?,?,?,?,?,?)",
                    (
                        self.profile_id,
                        generation,
                        "[]",
                        "[]",
                        "[]",
                        self._allowlist_fingerprint([]),
                        now_i,
                    ),
                )
            else:
                conn.execute(
                    "UPDATE allowlist_state SET generation=?, updated_at=?"
                    " WHERE profile_id=?",
                    (generation, now_i, self.profile_id),
                )
            self._store_audit_tx(
                conn,
                self.profile_id,
                "allowlist_generation_bumped",
                f"generation={generation} source={str(source or 'bump')[:32]}",
                now_i,
            )
            out = conn.execute(
                "SELECT * FROM allowlist_state WHERE profile_id=?",
                (self.profile_id,),
            ).fetchone()
            result = self._allowlist_row(out)
            result["changed"] = True
            return result

    def get_allowlist_resolution(self, handle):
        key = str(handle or "").strip().lower().lstrip("@")
        if not key:
            return None
        with self.read() as conn:
            row = conn.execute(
                "SELECT * FROM allowlist_resolutions"
                " WHERE profile_id=? AND handle=?",
                (self.profile_id, key),
            ).fetchone()
            return dict(row) if row is not None else None

    def record_allowlist_resolution(
        self,
        handle,
        user_id="",
        *,
        status="resolved",
        source="",
        added_by="",
        error="",
        now=None,
    ) -> dict:
        key = str(handle or "").strip().lower().lstrip("@")
        if not key:
            raise StoreError("allowlist resolution handle required")
        user_s = str(user_id or "").strip()
        status_s = str(status or "").strip().lower()
        if status_s not in ("resolved", "failed", "invalidated"):
            status_s = "failed"
        if status_s == "resolved" and not (
            user_s.isascii() and user_s.isdigit()
        ):
            status_s = "failed"
            user_s = ""
            error = error or "invalid_user_id"
        error_s = str(error or "")[:160]
        source_s = str(source or "")[:80]
        added_s = str(added_by or "")[:80]
        now_i = self.now() if now is None else int(now)
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM allowlist_resolutions"
                " WHERE profile_id=? AND handle=?",
                (self.profile_id, key),
            ).fetchone()
            attempts = int(row["attempts"] or 0) if row is not None else 0
            if status_s in ("resolved", "failed"):
                attempts += 1
            resolved_at = now_i if status_s == "resolved" else 0
            if status_s != "resolved" and row is not None:
                existing_id = _normalize_user_id(row["user_id"])
                if existing_id:
                    user_s = existing_id
            if row is None:
                conn.execute(
                    "INSERT INTO allowlist_resolutions(profile_id, handle, user_id,"
                    " status, source, added_by, resolved_at, updated_at, attempts, error)"
                    " VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (
                        self.profile_id,
                        key,
                        user_s,
                        status_s,
                        source_s,
                        added_s,
                        resolved_at,
                        now_i,
                        attempts,
                        error_s,
                    ),
                )
            else:
                conn.execute(
                    "UPDATE allowlist_resolutions SET user_id=?, status=?, source=?,"
                    " added_by=?, resolved_at=?, updated_at=?, attempts=?, error=?"
                    " WHERE profile_id=? AND handle=?",
                    (
                        user_s,
                        status_s,
                        source_s or str(row["source"] or ""),
                        added_s or str(row["added_by"] or ""),
                        resolved_at,
                        now_i,
                        attempts,
                        error_s,
                        self.profile_id,
                        key,
                    ),
                )
            out = conn.execute(
                "SELECT * FROM allowlist_resolutions"
                " WHERE profile_id=? AND handle=?",
                (self.profile_id, key),
            ).fetchone()
            return dict(out) if out is not None else {}

    def invalidate_allowlist_resolutions_for_author(
        self,
        user_id,
        observed_handle,
        *,
        reason="observed_handle_drift",
        now=None,
    ) -> int:
        """Invalidate cached handles for an author whose observed handle changed."""
        uid = _normalize_user_id(user_id)
        handle = _normalize_author(observed_handle)
        if not uid or not handle:
            return 0
        now_i = self.now() if now is None else int(now)
        with self.transaction() as conn:
            cur = conn.execute(
                "UPDATE allowlist_resolutions SET status='invalidated',"
                " source='invalidation', error=?, resolved_at=0, updated_at=?"
                " WHERE profile_id=? AND user_id=? AND status='resolved'"
                " AND handle<>?",
                (str(reason or "observed_handle_drift")[:80], now_i, self.profile_id, uid, handle),
            )
            return int(cur.rowcount or 0)

    def clear_allowlist_resolution(self, handle, *, now=None) -> bool:
        """Explicit operator action to clear a bound handle resolution cache."""
        key = str(handle or "").strip().lower().lstrip("@")
        if not key:
            return False
        with self.transaction() as conn:
            cur = conn.execute(
                "DELETE FROM allowlist_resolutions"
                " WHERE profile_id=? AND handle=?",
                (self.profile_id, key),
            )
            return int(cur.rowcount or 0) > 0

    def invalidate_allowlist_resolution(
        self, handle, *, reason="identity_changed", now=None
    ) -> bool:
        row = self.record_allowlist_resolution(
            handle,
            "",
            status="invalidated",
            source="invalidation",
            error=reason,
            now=now,
        )
        return bool(row)

    def list_allowlist_resolutions(self):
        with self.read() as conn:
            rows = conn.execute(
                "SELECT * FROM allowlist_resolutions WHERE profile_id=?"
                " ORDER BY handle ASC LIMIT 500",
                (self.profile_id,),
            ).fetchall()
            return [dict(row) for row in rows]

    # ── leases ──────────────────────────────────────────────────────────────
    def acquire_lease(self, lease_name, owner, ttl, now=None):
        name = str(lease_name or "")[:128]
        owner_s = str(owner or "")[:256]
        if not name or not owner_s:
            return None
        try:
            ttl_i = int(ttl)
        except (TypeError, ValueError):
            return None
        if ttl_i <= 0:
            return None
        now = self.now() if now is None else int(now)
        expires = now + ttl_i
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM leases WHERE profile_id=? AND lease_name=?",
                (self.profile_id, name),
            ).fetchone()
            if row is not None and int(row["expires_at"]) > now:
                return None
            token = self.next_seq(conn, "lease_fencing")
            if row is not None:
                prev = int(row["fencing_token"])
                if token <= prev:
                    token = prev + 1
                    self.set_seq_at_least(conn, "lease_fencing", token)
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
            ttl_i = int(ttl)
        except (TypeError, ValueError):
            return None
        if ttl_i <= 0:
            return None
        now = self.now() if now is None else int(now)
        expires = now + ttl_i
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
        today = utc_day(now_f)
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
        today = utc_day(now_f)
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
            seq = self.next_seq(conn, "original_recent")
            conn.execute(
                "INSERT INTO original_recent(profile_id, seq, tweet_id, text, at)"
                " VALUES(?,?,?,?,?)",
                (self.profile_id, seq, "", str(text or ""), int(now_f)),
            )
            self.prune_original_recent(conn)
            return {
                "ok": True,
                "error": "",
                "seq": seq,
                "previous": {
                    "exists": row is not None,
                    "last_post_at": float(row["last_post_at"] or 0)
                    if row is not None
                    else 0.0,
                    "day": str(row["day"] or "") if row is not None else "",
                    "day_count": int(row["day_count"] or 0)
                    if row is not None
                    else 0,
                },
            }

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

    def release_original(self, seq, previous=None, now=None) -> bool:
        """Roll back an unposted original reservation before any HTTP attempt."""
        now = self.now() if now is None else int(now)
        try:
            seq_i = int(seq)
        except (TypeError, ValueError):
            return False
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT at FROM original_recent"
                " WHERE profile_id=? AND seq=? AND tweet_id=''",
                (self.profile_id, seq_i),
            ).fetchone()
            if row is None:
                return False
            cur = conn.execute(
                "DELETE FROM original_recent"
                " WHERE profile_id=? AND seq=? AND tweet_id=''",
                (self.profile_id, seq_i),
            )
            if cur.rowcount != 1:
                return False
            if isinstance(previous, dict):
                if previous.get("exists"):
                    conn.execute(
                        "UPDATE original_state SET last_post_at=?, day=?,"
                        " day_count=?, updated_at=? WHERE profile_id=?",
                        (
                            float(previous.get("last_post_at") or 0.0),
                            str(previous.get("day") or ""),
                            int(previous.get("day_count") or 0),
                            now,
                            self.profile_id,
                        ),
                    )
                else:
                    conn.execute(
                        "DELETE FROM original_state WHERE profile_id=?",
                        (self.profile_id,),
                    )
            else:
                remaining = conn.execute(
                    "SELECT at FROM original_recent WHERE profile_id=?",
                    (self.profile_id,),
                ).fetchall()
                ats = [int(r["at"] or 0) for r in remaining]
                day = _utc_day(row["at"] or now)
                day_count = sum(1 for at in ats if _utc_day(at) == day)
                last = float(max(ats)) if ats else 0.0
                conn.execute(
                    "UPDATE original_state SET last_post_at=?, day=?,"
                    " day_count=?, updated_at=? WHERE profile_id=?",
                    (last, day, day_count, now, self.profile_id),
                )
            return True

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

    # ── original-post provenance ────────────────────────────────────────────
    def remember_provenance(self, tweet_id, provenance, now=None):
        try:
            import xbot_provenance
        except Exception as exc:  # noqa: BLE001 - provenance is optional context
            return None, "provenance module unavailable"
        temp = {}
        entry, error = xbot_provenance.remember_provenance(
            temp, tweet_id, provenance, now=now
        )
        if error or not isinstance(entry, dict):
            return None, error or "provenance is invalid"
        tid = str(entry.get("tweet_id") or "")
        saved_at = float(entry.get("saved_at") or 0.0)
        stamp = self.now() if now is None else int(float(now))
        with self.transaction() as conn:
            existing = conn.execute(
                "SELECT 1 FROM original_provenance"
                " WHERE profile_id=? AND tweet_id=?",
                (self.profile_id, tid),
            ).fetchone()
            payload = _canonical_json(entry)
            if existing is None:
                conn.execute(
                    "INSERT INTO original_provenance(profile_id, tweet_id,"
                    " entry_json, saved_at, updated_at) VALUES(?,?,?,?,?)",
                    (self.profile_id, tid, payload, saved_at, stamp),
                )
            else:
                conn.execute(
                    "UPDATE original_provenance SET entry_json=?, saved_at=?,"
                    " updated_at=? WHERE profile_id=? AND tweet_id=?",
                    (payload, saved_at, stamp, self.profile_id, tid),
                )
            rows = conn.execute(
                "SELECT tweet_id, saved_at FROM original_provenance"
                " WHERE profile_id=? ORDER BY saved_at ASC, tweet_id ASC",
                (self.profile_id,),
            ).fetchall()
            max_entries = int(getattr(xbot_provenance, "MAX_ENTRIES", 200))
            overflow = len(rows) - max_entries
            if overflow > 0:
                for old in rows[:overflow]:
                    conn.execute(
                        "DELETE FROM original_provenance"
                        " WHERE profile_id=? AND tweet_id=?",
                        (self.profile_id, str(old["tweet_id"])),
                    )
        return dict(entry), None

    def lookup_provenance(self, tweet_ids, limit=None) -> list:
        try:
            import xbot_provenance
        except Exception:  # noqa: BLE001
            return []
        with self.read() as conn:
            rows = conn.execute(
                "SELECT tweet_id, entry_json FROM original_provenance"
                " WHERE profile_id=?",
                (self.profile_id,),
            ).fetchall()
        stored = {}
        for row in rows:
            try:
                value = json.loads(str(row["entry_json"] or "{}"))
            except ValueError:
                continue
            if isinstance(value, dict):
                stored[str(row["tweet_id"])] = value
        if limit is None:
            return xbot_provenance.lookup_provenance(
                {"original_provenance": stored}, tweet_ids
            )
        return xbot_provenance.lookup_provenance(
            {"original_provenance": stored}, tweet_ids, limit=limit
        )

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
                    "dry_run_events",
                    "usage_counters",
                    "run_usage",
                    "original_recent",
                    "original_provenance",
                    "approval_requests",
                    "approval_deliveries",
                    "approval_audit",
                    "approval_inbox_messages",
                    "approval_inbox_deliveries",
                    "reaction_claims",
                    "reaction_optouts",
                    "reaction_audit",
                    "leases",
                    "x_rate_buckets",
                    "x_rate_reservations",
                    "x_rate_audit",
                    "outbound_actions",
                    "outbound_action_events",
                    "reply_outcome_notices",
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
                schema_errors = self._schema_errors(conn)
                if schema_errors:
                    errors.append("schema drift: " + "; ".join(schema_errors))
                tables = {
                    str(r[0])
                    for r in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    ).fetchall()
                }
                required_tables = {
                    "original_provenance",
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
                    "approval_inbox_messages",
                    "approval_inbox_deliveries",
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
                    "outbound_actions",
                    "outbound_action_events",
                    "reply_outcome_notices",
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
        with self.transaction() as conn:
            # Share the MAX(id)+1 allocator with the other store_audit writers
            # (allowlist/reaction rows) so audit() cannot collide with a row
            # written through _store_audit_tx in the same profile.
            self._store_audit_tx(conn, self.profile_id, action, detail, now)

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
            "outbound_actions",
            "outbound_action_events",
            "reply_outcome_notices",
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
        today = utc_day(now)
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
            "original_provenance": {},
        }
        since = data.get("since_id")
        if since is not None and str(since) != "":
            payload["since_id"] = str(since)[:64]
        seen = data.get("seen_event_uuids")
        if isinstance(seen, list):
            payload["event_uuids"] = _dedupe_limited(
                [str(item)[:200] for item in seen if str(item)], MAX_EVENT_DEDUPE
            )
        replied = data.get("replied_ids")
        if isinstance(replied, list):
            payload["replied_ids"] = _dedupe_limited(
                [str(item)[:64] for item in replied if str(item)], MAX_REPLY_IDS
            )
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
        raw_prov = data.get("original_provenance")
        if isinstance(raw_prov, dict):
            try:
                import xbot_provenance
            except Exception:
                xbot_provenance = None
            entries = {}
            if xbot_provenance is not None:
                for tid_raw, entry_raw in raw_prov.items():
                    tid = xbot_provenance.normalize_tweet_id(tid_raw)
                    if not tid:
                        continue
                    entry = xbot_provenance._normalize_stored_entry(entry_raw, tid)
                    if entry is not None:
                        entries[tid] = entry
                max_entries = int(
                    getattr(xbot_provenance, "MAX_ENTRIES", 200)
                )
                if len(entries) > max_entries:
                    ordered = sorted(
                        entries.items(),
                        key=lambda item: (
                            xbot_provenance._entry_sort_key(item[1], item[0])
                        ),
                    )
                    entries = dict(ordered[-max_entries:])
            payload["original_provenance"] = entries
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
            + len(payload.get("original_provenance") or {})
        )
        return {"payload": payload, "counts": {"total": total}}

    def _import_legacy_state_tx(self, conn, data: dict, now: int) -> dict:
        payload = data["payload"]
        today = utc_day(now)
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
            event_added += 1
            cur = conn.execute(
                "INSERT OR IGNORE INTO event_dedupe(profile_id, event_uuid, created_at, seq)"
                " VALUES(?,?,?,?)",
                (self.profile_id, eid, now, self.next_seq(conn, "event_dedupe")),
            )
        self.prune_event_dedupe(conn)
        counts["event_uuids"] = event_added
        reply_added = 0
        seq_default = 0
        for tid in payload.get("replied_ids") or []:
            reply_added += 1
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
                    self.next_seq(conn, "reply_claim"),
                ),
            )
        counts["replied_ids"] = reply_added
        direct_added = 0
        for tid, entry in (payload.get("direct_replies") or {}).items():
            at = int(entry.get("at") or now)
            day = utc_day(at) if at else today
            existing = conn.execute(
                "SELECT 1 FROM reply_claims WHERE profile_id=? AND tweet_id=?",
                (self.profile_id, tid),
            ).fetchone()
            if existing:
                if at > 0:
                    conn.execute(
                        "UPDATE reply_claims SET kind='direct_reply', status='replied',"
                        " reply_id=?, direct=1, send_started=1, claimed_at=?, day=?,"
                        " updated_at=? WHERE profile_id=? AND tweet_id=?",
                        (
                            entry.get("reply_id") or "",
                            at,
                            day,
                            now,
                            self.profile_id,
                            tid,
                        ),
                    )
                else:
                    conn.execute(
                        "UPDATE reply_claims SET kind='direct_reply', status='replied',"
                        " reply_id=?, direct=1, send_started=1,"
                        " claimed_at=CASE WHEN claimed_at=0 THEN ? ELSE claimed_at END"
                        " WHERE profile_id=? AND tweet_id=?",
                        (entry.get("reply_id") or "", now, self.profile_id, tid),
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
                        self.next_seq(conn, "reply_claim"),
                    ),
                )
            direct_added += 1
        counts["direct_replies"] = direct_added
        claims_added = 0
        for tid, entry in (payload.get("claims") or {}).items():
            claims_added += 1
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
                    self.next_seq(conn, "reply_claim"),
                ),
            )
        counts["claims"] = claims_added
        cooldown_at = int(payload.get("operator_cooldown_at") or 0)
        if cooldown_at:
            self.set_cooldown_tx(conn, "operator_reply", "", cooldown_at)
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
                seq = self.next_seq(conn, "original_recent")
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
            self.prune_original_recent(conn)
        counts["originals"] = original_added
        provenance_added = 0
        for tid, entry in (payload.get("original_provenance") or {}).items():
            provenance_added += 1
            saved_at = float(entry.get("saved_at") or 0.0)
            conn.execute(
                "INSERT INTO original_provenance(profile_id, tweet_id, entry_json,"
                " saved_at, updated_at) VALUES(?,?,?,?,?)",
                (
                    self.profile_id,
                    str(tid),
                    _canonical_json(entry),
                    saved_at,
                    int(saved_at) if saved_at else now,
                ),
            )
        counts["original_provenance"] = provenance_added
        self.prune_reply_claims(conn)
        self.prune_usage_counters(conn, today)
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
                req_id_int = self.next_seq(conn, "approval_request_id")
            max_request_id = max(max_request_id, req_id_int)
            status = str(row.get("status") or "")
            decided_at = row.get("decided_at")
            terminal_at = (
                int(decided_at)
                if status in TERMINAL_STATUSES and decided_at is not None
                else None
            )
            try:
                legacy_summary = json.loads(str(row.get("summary_json") or "{}"))
            except ValueError:
                legacy_summary = {}
            try:
                legacy_meta = json.loads(str(row.get("meta_json") or "{}"))
            except ValueError:
                legacy_meta = {}
            legacy_md = approval_metadata(
                str(row.get("kind") or ""),
                str(row.get("trigger") or ""),
                legacy_summary,
                legacy_meta,
            )
            conn.execute(
                "INSERT INTO approval_requests(profile_id, id, request_id, kind, status,"
                " tweet_id, event_uuid, author_id, author_username, conversation_id,"
                " trigger, summary_json, meta_json, rubric_version, created_at,"
                " expires_at, decided_at, decided_action, decided_by_platform,"
                " decided_by_user_id, decided_by_chat_id, delivery_owner,"
                " dispatch_claimed_at, dispatch_owner, dispatch_result, error,"
                " tool_gate_resolved, delivery_attempts, delivery_next_attempt_at,"
                " dispatch_fencing_token, version, terminal_at, priority, risk,"
                " approval_reason, scope_kind)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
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
                    int(row.get("delivery_attempts") or 0),
                    int(row.get("delivery_next_attempt_at") or 0),
                    0,
                    0,
                    terminal_at,
                    legacy_md["priority"],
                    legacy_md["risk"],
                    legacy_md["approval_reason"],
                    legacy_md["scope_kind"],
                ),
            )
        self.set_seq_at_least(conn, "approval_request_id", max_request_id)
        max_delivery_id = 0
        for row in data["deliveries"]:
            delivery_id = int(row.get("id") or 0)
            if delivery_id <= 0:
                delivery_id = self.next_seq(conn, "approval_delivery")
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
        self.set_seq_at_least(conn, "approval_delivery", max_delivery_id)
        for row in sorted(
            data["dedupe"],
            key=lambda r: (int(r.get("created_at") or 0), str(r.get("kind") or ""), str(r.get("value") or "")),
        ):
            dedupe_kind = str(row.get("kind") or "")
            dedupe_value = str(row.get("value") or "")
            dedupe_request_id = self._dedupe_request_id_tx(
                conn, self.profile_id, dedupe_kind, dedupe_value
            )
            conn.execute(
                "INSERT INTO approval_dedupe"
                "(profile_id, kind, value, created_at, seq, request_id)"
                " VALUES(?,?,?,?,?,?)",
                (
                    self.profile_id,
                    dedupe_kind,
                    dedupe_value,
                    int(row.get("created_at") or now),
                    self.next_seq(conn, "approval_dedupe"),
                    dedupe_request_id,
                ),
            )
        max_audit_id = 0
        for row in data["audit"]:
            audit_id = int(row.get("id") or 0)
            if audit_id <= 0:
                audit_id = self.next_seq(conn, "approval_audit")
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
        self.set_seq_at_least(conn, "approval_audit", max_audit_id)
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
            day = str(row.get("day") or utc_day(now))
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
            self.set_cooldown_tx(conn, "like", "", max_last)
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
                    self.next_seq(conn, "reaction_optout"),
                ),
            )
        max_audit_id = 0
        for row in data["audit"]:
            audit_id = int(row.get("id") or 0)
            if audit_id <= 0:
                audit_id = self.next_seq(conn, "reaction_audit")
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
        self.set_seq_at_least(conn, "reaction_audit", max_audit_id)
        counts = dict(data["counts"])
        if (
            self._count_tx(conn, "reaction_claims") < counts["like_claims"]
            or self._count_tx(conn, "reaction_optouts") < counts["like_optout"]
            or self._count_tx(conn, "reaction_audit") < counts["like_audit"]
        ):
            raise StoreError("legacy reactions row count mismatch")
        self.prune_reaction_claims(conn)
        self.prune_reaction_optouts(conn)
        self.prune_usage_counters(conn, utc_day(now))
        return counts

    # ── legacy export ───────────────────────────────────────────────────────
    def export_legacy(self, out_dir, now=None) -> dict:
        out_dir = os.path.abspath(os.path.expanduser(str(out_dir)))
        state_abs = os.path.abspath(self.state_dir)
        state_real = os.path.realpath(self.state_dir)
        out_real = os.path.realpath(out_dir)
        if (
            out_dir == state_abs
            or out_dir.startswith(state_abs + os.sep)
            or out_real == state_real
            or out_real.startswith(state_real + os.sep)
        ):
            raise StoreError("export destination must be outside state_dir")
        os.makedirs(out_dir, mode=0o700, exist_ok=True)
        with contextlib.suppress(OSError):
            os.chmod(out_dir, 0o700)
        now = self.now() if now is None else int(now)
        today = utc_day(now)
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
        replies_global = self.usage_count_tx(conn, "reply", today, "")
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
        provenance = {}
        for row in conn.execute(
            "SELECT tweet_id, entry_json FROM original_provenance"
            " WHERE profile_id=? ORDER BY tweet_id ASC",
            (self.profile_id,),
        ).fetchall():
            try:
                entry = json.loads(str(row["entry_json"] or "{}"))
            except ValueError:
                continue
            if isinstance(entry, dict):
                provenance[str(row["tweet_id"])] = entry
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
            "original_provenance": provenance,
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
                    tool_gate_resolved INTEGER NOT NULL DEFAULT 0,
                    delivery_attempts INTEGER NOT NULL DEFAULT 0,
                    delivery_next_attempt_at INTEGER NOT NULL DEFAULT 0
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
                    request_id TEXT NOT NULL DEFAULT '',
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
                    " tool_gate_resolved, delivery_attempts, delivery_next_attempt_at)"
                    " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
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
                        int(row.get("delivery_attempts") or 0),
                        int(row.get("delivery_next_attempt_at") or 0),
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
                    "INSERT OR REPLACE INTO dedupe(kind, value, created_at, request_id)"
                    " VALUES(?,?,?,?)",
                    (
                        str(row.get("kind") or ""),
                        str(row.get("value") or ""),
                        int(row.get("created_at") or 0),
                        str(row.get("request_id") or ""),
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
        try:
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
            verify_conn = None
            try:
                verify_conn = sqlite3.connect(
                    f"file:{urllib.parse.quote(backup_db, safe='/')}?mode=ro",
                    uri=True,
                    timeout=5.0,
                )
                integrity = verify_conn.execute("PRAGMA integrity_check").fetchone()
                if integrity is None or str(integrity[0]).lower() != "ok":
                    raise StoreError("store backup integrity check failed")
                drift = self._schema_errors(verify_conn)
                if drift:
                    raise StoreError(
                        "store backup schema invalid: " + "; ".join(drift)
                    )
                row = verify_conn.execute(
                    "SELECT value FROM meta WHERE key='profile_key' LIMIT 1"
                ).fetchone()
                if row is None or str(row[0]) != self.profile_key:
                    raise StoreError("store backup profile key mismatch")
            except StoreError:
                raise
            except sqlite3.Error as exc:
                raise StoreError("store backup unreadable") from exc
            finally:
                if verify_conn is not None:
                    verify_conn.close()
        except BaseException:
            with contextlib.suppress(Exception):
                shutil.rmtree(backup_dir)
            raise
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


def reply_notice_id(value):
    return isinstance(value, str) and _REPLY_NOTICE_ID.fullmatch(value) is not None


def reply_notice_ref(value):
    return value if isinstance(value, str) and _REPLY_NOTICE_REF.fullmatch(value) else ""


def _log_reply_notice(row):
    level = logging.WARNING if row["status"] in ("failed", "expired") else logging.INFO
    logging.getLogger(__name__).log(
        level, "xbot reply outcome notice id=%d status=%s outcome=posted tweet=%s reply=%s platform=%s reason=%s",
        row["id"], row["status"], row["source_tweet_id"], row["reply_id"],
        row["platform"] or "none", row["reason"] or "none",
    )


def _notice_snapshot_signature(db_path):
    signature = {}
    for suffix in ("-wal", "", "-journal"):
        try:
            st = os.stat(db_path + suffix)
        except FileNotFoundError:
            continue
        signature[suffix] = (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)
    return signature


@contextlib.contextmanager
def _open_reply_notice_snapshot(db_path):
    # SQLite can recover WAL or rollback journal state on the private copy
    # without creating or modifying sidecars in the live state directory.
    for _ in range(3):
        with tempfile.TemporaryDirectory(prefix="xbot-notice-read-") as temp_dir:
            snapshot = os.path.join(temp_dir, "xbot.sqlite3")
            before = _notice_snapshot_signature(db_path)
            if "" not in before:
                break
            try:
                for suffix in before:
                    shutil.copyfile(db_path + suffix, snapshot + suffix)
            except FileNotFoundError:
                continue
            if before != _notice_snapshot_signature(db_path):
                continue
            _validate_db_file(snapshot)
            with contextlib.closing(sqlite3.connect(snapshot, timeout=0.5)) as conn:
                yield conn
            return
    raise StoreError("reply notice store changed during snapshot")


def reply_notice_status(state_dir, reply_id=""):
    """Read persisted notice status without opening or migrating the live store."""
    state_dir = os.path.realpath(state_dir)
    db_path = os.path.join(state_dir, "xbot.sqlite3")
    result = {"counts": dict.fromkeys(REPLY_NOTICE_STATES, 0)}
    if reply_id:
        result["lookup"] = {"status": "not_found"}
    try:
        os.stat(db_path)
    except FileNotFoundError:
        return result
    profile_id = hashlib.sha256(state_dir.encode("utf-8")).hexdigest()
    with _open_reply_notice_snapshot(db_path) as conn:
        conn.row_factory = sqlite3.Row
        if not conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='reply_outcome_notices'"
        ).fetchone():
            return result
        result["counts"].update(conn.execute(
            "SELECT status, COUNT(*) FROM reply_outcome_notices WHERE profile_id=? GROUP BY status",
            (profile_id,),
        ).fetchall())
        if reply_id:
            row = conn.execute(
                "SELECT id, status, outcome, source_tweet_id, reply_id, platform, reason, created_at, updated_at"
                " FROM reply_outcome_notices WHERE profile_id=? AND reply_id=? ORDER BY id DESC LIMIT 1",
                (profile_id, reply_id),
            ).fetchone()
            if row is not None:
                result["lookup"] = dict(row)
    return result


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
        wal_path = live_db + "-wal"
        journal_path = live_db + "-journal"
        if os.path.exists(live_db) and os.path.exists(wal_path):
            live_conn = None
            checkpoint_ok = False
            try:
                live_conn = sqlite3.connect(live_db, timeout=1.0, isolation_level=None)
                live_conn.execute("PRAGMA busy_timeout=1000")
                row = live_conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
                checkpoint_ok = row is not None and int(row[0]) == 0
            except Exception:
                checkpoint_ok = False
            finally:
                if live_conn is not None:
                    with contextlib.suppress(Exception):
                        live_conn.close()
            if not checkpoint_ok:
                raise StoreError("store checkpoint failed before restore")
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
            # Replace the live database while holding the exclusive lock,
            # then remove sidecars. A rollback journal is stale after the
            # replacement; WAL is only removed after a successful checkpoint.
            os.replace(tmp, live_db)
            with contextlib.suppress(OSError):
                os.chmod(live_db, 0o600)
            for suffix in ("-wal", "-shm", "-journal"):
                sidecar = live_db + suffix
                with contextlib.suppress(FileNotFoundError):
                    os.remove(sidecar)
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


def store_available(*, profile_home=None, state_dir=None, settings=None) -> bool:
    """Return True when the profile SQLite store verifies and can commit a write.

    Runs full store verification (integrity/schema/profile/legacy checks), then
    commits a unique harmless probe row, reads it back through a new
    connection, and deletes it. Readonly/full/corrupt stores, WAL commit
    failures, and verification failures all return False. Raises nothing:
    callers fail closed when the store is unavailable.
    """
    probe_key = f"store_probe:{os.getpid()}:{secrets.token_hex(8)}"
    inserted = False
    try:
        resolved = _resolve_state_dir(
            profile_home=profile_home, state_dir=state_dir, settings=settings
        )
        if os.path.exists(resolved):
            if not os.path.isdir(resolved):
                return False
            if not os.access(resolved, os.W_OK | os.X_OK):
                return False
            for suffix in ("", "-wal", "-shm"):
                path = os.path.join(resolved, "xbot.sqlite3" + suffix)
                if os.path.exists(path) and not os.access(
                    path, os.R_OK | os.W_OK
                ):
                    return False
        store = open_store(
            profile_home=profile_home,
            state_dir=state_dir,
            settings=settings,
        )
        verification = store.verify()
        if not isinstance(verification, dict) or not verification.get("ok"):
            return False
        with store.transaction() as conn:
            conn.execute(
                "INSERT INTO meta(profile_id, key, value) VALUES(?, ?, ?)",
                (store.profile_id, probe_key, "ok"),
            )
        inserted = True
        with store.read() as conn:
            row = conn.execute(
                "SELECT value FROM meta WHERE profile_id=? AND key=?",
                (store.profile_id, probe_key),
            ).fetchone()
        if row is None or str(row["value"]) != "ok":
            return False
        with store.transaction() as conn:
            cur = conn.execute(
                "DELETE FROM meta WHERE profile_id=? AND key=?",
                (store.profile_id, probe_key),
            )
            if cur.rowcount != 1:
                return False
        inserted = False
        return True
    except Exception:  # noqa: BLE001 - availability probe is fail-closed
        return False
    finally:
        if inserted:
            try:
                store = open_store(
                    profile_home=profile_home,
                    state_dir=state_dir,
                    settings=settings,
                )
                with store.transaction() as conn:
                    conn.execute(
                        "DELETE FROM meta WHERE profile_id=? AND key=?",
                        (store.profile_id, probe_key),
                    )
            except Exception:  # noqa: BLE001 - best-effort probe cleanup
                pass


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
