"""xbot_ingress: durable profile-scoped ingress queue over the shared store.

One profile owns one queue inside the #30 ``<state_dir>/xbot.sqlite3`` ledger.
Producers (adapter Activity stream, adapter reconciliation poll, standalone
``xbot_stream.py`` and the #33 webhook receiver) enqueue bounded events with
canonical dedupe keys in one atomic transaction. One consumer claims queued
rows with a fencing lease, runs the #27 admission seam, and may only dispatch a
public-X turn after ``mark_dispatch_started`` succeeds. Post-dispatch crashes or
lease expiry become terminal ``dispatch_outcome_unknown`` dead letters and are
never replayed; #31 reconciles unknown outcomes.

SQLite access always goes through ``xbot_store`` transactions (no separate
queue database and no ``sqlite3.connect`` here). Payloads store bounded raw or
normalized input only; audit rows and logs are bounded and secret-redacted and
never contain raw tweet text.
"""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
import hashlib
import json
import os
import re
import sqlite3
import sys
import time
from typing import Any

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in __import__("sys").path:
    __import__("sys").path.insert(0, _HERE)

import xbot_approval
import xbot_events
import xbot_settings
import xbot_store

StoreError = xbot_store.StoreError

# ``open_store`` is exposed at module scope so callers/tests can inject a
# failing store wrapper without patching xbot_store globally.
open_store = xbot_store.open_store

MAX_PAYLOAD_HARD_CAP = 1_048_576
MAX_EVENT_UUID_CHARS = 128
MAX_SOURCE_CHARS = 32
MAX_AUTHOR_ID_CHARS = 32
MAX_AUTHOR_NAME_CHARS = 64
MAX_CONVERSATION_ID_CHARS = 32
MAX_AUDIT_DETAIL_CHARS = 1000
MAX_REASON_CHARS = 128
CANONICAL_ACTION_PREFIX = "mention_reply"
STREAM_LEASE_PREFIX = "stream_leader:"
STREAM_FENCE_REJECT_REASONS = frozenset(
    ("missing_stream_lease", "stale_lease_fence", "lease_name_mismatch")
)
VALIDATION_REJECT_REASONS = frozenset(
    (
        "invalid_envelope",
        "missing_event_type",
        "unsupported_event_type",
        "missing_payload",
        "malformed_payload",
        "malformed_tweet_id",
        "malformed_event_uuid",
        "event_uuid_too_long",
        "malformed_author",
        "author_id_too_long",
        "author_username_too_long",
        "invalid_json",
        "invalid_unicode",
        "payload_too_large",
    )
)
_TWEET_ID_RE = re.compile(r"^[0-9]{1,20}$")
_MAX_UINT64 = 2**64 - 1


def is_stream_fence_reject_reason(reason) -> bool:
    """True for leader-lease fence rejections that must stop the stream."""
    return str(reason or "") in STREAM_FENCE_REJECT_REASONS


def is_validation_reject_reason(reason) -> bool:
    """True for already-audited per-event validation rejections."""
    return str(reason or "") in VALIDATION_REJECT_REASONS


POLL_CURSOR_KEY = "ingress:mentions:since_id"
POLL_BOT_ID_KEY = "ingress:mentions:bot_user_id"
POLL_CONTINUATION_KEY = "ingress:mentions:continuation"
POLL_LAST_RESULT_KEY = "ingress:mentions:last_poll"
MAX_POLL_TOKEN_CHARS = 512


class QueueFullError(RuntimeError):
    """The ingress queue has reached its configured pending/leased cap."""


class PollIdentityError(RuntimeError):
    """Rebinding the poll queue to a new bot identity failed closed."""

    def __init__(self, reason="identity_change_refused"):
        super().__init__(reason)
        self.reason = str(reason or "identity_change_refused")


class QueueUnavailableError(StoreError):
    """The profile store/queue is unavailable (open/schema/lock failure)."""


@dataclasses.dataclass(frozen=True)
class LeaseFence:
    """Leader lease identity required to enqueue stream events."""

    lease_name: str
    owner: str
    fencing_token: int


def _utc_ts(value=None) -> int:
    if value is None:
        return int(time.time())
    if callable(value):
        return int(value())
    return int(value)


def _valid_tweet_id(value) -> str:
    if isinstance(value, bool) or value is None:
        return ""
    if isinstance(value, int):
        text = str(value)
    elif isinstance(value, str):
        text = value.strip()
    else:
        return ""
    if not _TWEET_ID_RE.fullmatch(text):
        return ""
    try:
        if int(text) > _MAX_UINT64:
            return ""
    except (TypeError, ValueError):
        return ""
    return text


def _safe_source(source) -> str:
    text = str(source or "").strip().lower()
    if not text:
        text = "unknown"
    return re.sub(r"[^a-z0-9_.:-]", "_", text)[:MAX_SOURCE_CHARS]


def _clip_field(value, limit: int) -> str:
    text = str(value or "")
    if len(text) > limit:
        return ""
    return text


def stream_lease_name(account_id=None) -> str:
    """Canonical stream leader lease name shared by adapter and standalone."""
    if account_id is None:
        account_id = (
            os.environ.get("XBOT_USER_ID", "").strip()
            or os.environ.get("XBOT_BOT_USERNAME", "").strip().lower().lstrip("@")
            or "default"
        )
    account = str(account_id or "").strip() or "default"
    return f"{STREAM_LEASE_PREFIX}{account}"


def _safe_reason(value, default="") -> str:
    text = "" if value is None else str(value)
    safe = xbot_approval.safe_error(text or default, MAX_REASON_CHARS)
    return safe or str(default or "")[:MAX_REASON_CHARS]


def _safe_detail(value, limit=MAX_AUDIT_DETAIL_CHARS) -> str:
    return xbot_approval.safe_error(
        "" if value is None else str(value), limit
    )


def _clamp_queue_timeout(queue_timeout_ms):
    if queue_timeout_ms is None:
        return None
    try:
        value = int(queue_timeout_ms)
    except (TypeError, ValueError):
        return 1000
    return max(1, min(value, 30000))


def _canonical_json(value) -> str:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )


def _note_tweet_valid(record):
    if not isinstance(record, dict) or "note_tweet" not in record:
        return True
    note_tweet = record.get("note_tweet")
    if note_tweet is None:
        return True
    if not isinstance(note_tweet, dict):
        return False
    note_text = note_tweet.get("text")
    if note_text is not None and not isinstance(note_text, str):
        return False
    note_entities = note_tweet.get("entities")
    if note_entities is not None and not isinstance(note_entities, dict):
        return False
    return True


def _extract_activity(event, *, source):
    """Validate/convert an Activity event into queue metadata."""
    if not isinstance(event, dict):
        return None, "invalid_envelope"
    data = event.get("data")
    inner = data if isinstance(data, dict) else event
    if not isinstance(inner, dict):
        return None, "invalid_envelope"
    event_type = inner.get("event_type")
    if not isinstance(event_type, str) or not event_type.strip():
        return None, "missing_event_type"
    event_type = event_type.strip()
    if event_type not in xbot_events.ACTIONABLE_TYPES:
        return None, "unsupported_event_type"
    payload = inner.get("payload")
    if not isinstance(payload, dict):
        return None, "missing_payload"
    if payload.get("text") is not None and not isinstance(payload.get("text"), str):
        return None, "malformed_payload"
    if not _note_tweet_valid(payload):
        return None, "malformed_payload"
    tweet_id = _valid_tweet_id(payload.get("id"))
    if not tweet_id:
        return None, "malformed_tweet_id"
    raw_uuid = inner.get("event_uuid")
    if raw_uuid is None:
        event_uuid = ""
    elif isinstance(raw_uuid, (str, int)) and not isinstance(raw_uuid, bool):
        event_uuid = str(raw_uuid).strip()
    else:
        return None, "malformed_event_uuid"
    if len(event_uuid) > MAX_EVENT_UUID_CHARS:
        return None, "event_uuid_too_long"
    if event_uuid and any(ord(ch) < 32 for ch in event_uuid):
        return None, "malformed_event_uuid"
    includes = inner.get("includes")
    includes = includes if isinstance(includes, dict) else {}
    users = includes.get("users") if isinstance(includes.get("users"), list) else []
    users_by_id = {}
    for entry in users:
        record = entry.get("data") if isinstance(entry, dict) and isinstance(entry.get("data"), dict) else entry
        if isinstance(record, dict) and record.get("id") is not None:
            users_by_id[str(record["id"])] = record
    author_id_raw = payload.get("author_id")
    if author_id_raw is None:
        author_id = ""
    elif isinstance(author_id_raw, (str, int)) and not isinstance(author_id_raw, bool):
        author_id = str(author_id_raw).strip()
    else:
        return None, "malformed_author"
    if len(author_id) > MAX_AUTHOR_ID_CHARS:
        return None, "author_id_too_long"
    author = users_by_id.get(author_id) or {}
    author_username = str(author.get("username") or "").strip().lower().lstrip("@")
    if len(author_username) > MAX_AUTHOR_NAME_CHARS:
        return None, "author_username_too_long"
    conv_raw = payload.get("conversation_id")
    if conv_raw is None or conv_raw == "":
        conversation_id = tweet_id
    elif isinstance(conv_raw, (str, int)) and not isinstance(conv_raw, bool):
        conversation_id = str(conv_raw).strip()
        if not conversation_id.isdigit() or len(conversation_id) > MAX_CONVERSATION_ID_CHARS:
            conversation_id = tweet_id
    else:
        conversation_id = tweet_id
    action_key = f"{CANONICAL_ACTION_PREFIX}:{tweet_id}"
    return {
        "event_uuid": event_uuid,
        "event_type": event_type,
        "tweet_id": tweet_id,
        "author_id": author_id,
        "author_username": author_username,
        "conversation_id": conversation_id,
        "action_key": action_key,
        "payload_kind": "activity_event",
        "payload": event,
        "source": _safe_source(source),
    }, ""


def _extract_poll_mention(mention, includes, *, source):
    if not isinstance(mention, dict):
        return None, "malformed_mention"
    if mention.get("text") is not None and not isinstance(mention.get("text"), str):
        return None, "malformed_mention"
    if not _note_tweet_valid(mention):
        return None, "malformed_mention"
    tweet_id = _valid_tweet_id(mention.get("id"))
    if not tweet_id:
        return None, "malformed_mention"
    include_map = includes if isinstance(includes, dict) else {}
    users = include_map.get("users") if isinstance(include_map.get("users"), list) else []
    users_by_id = {}
    for entry in users:
        record = entry.get("data") if isinstance(entry, dict) and isinstance(entry.get("data"), dict) else entry
        if isinstance(record, dict) and record.get("id") is not None:
            users_by_id[str(record["id"])] = record
    author_raw = mention.get("author_id")
    if author_raw is None:
        author_id = ""
    elif isinstance(author_raw, (str, int)) and not isinstance(author_raw, bool):
        author_id = str(author_raw).strip()
    else:
        return None, "malformed_mention"
    if len(author_id) > MAX_AUTHOR_ID_CHARS:
        return None, "malformed_mention"
    author_username = (
        str((users_by_id.get(author_id) or {}).get("username") or "")
        .strip()
        .lower()
        .lstrip("@")
    )
    if len(author_username) > MAX_AUTHOR_NAME_CHARS:
        return None, "malformed_mention"
    conv_raw = mention.get("conversation_id")
    if isinstance(conv_raw, (str, int)) and not isinstance(conv_raw, bool):
        conversation_id = str(conv_raw).strip()
    else:
        conversation_id = tweet_id
    if not conversation_id.isdigit() or len(conversation_id) > MAX_CONVERSATION_ID_CHARS:
        conversation_id = tweet_id
    try:
        # Validate serializability before storing anything.
        json.loads(json.dumps(mention, ensure_ascii=False))
    except (TypeError, ValueError):
        return None, "malformed_mention"
    envelope = {
        "data": {
            "event_type": "post.mention.create",
            "event_uuid": "",
            "payload": dict(mention),
            "includes": include_map,
        }
    }
    return {
        "event_uuid": "",
        "event_type": "post.mention.create",
        "tweet_id": tweet_id,
        "author_id": author_id,
        "author_username": author_username,
        "conversation_id": conversation_id,
        "action_key": f"{CANONICAL_ACTION_PREFIX}:{tweet_id}",
        "payload_kind": "poll_mention",
        "payload": envelope,
        "source": _safe_source(source or "poll"),
    }, ""


def _row_dict(row) -> dict:
    return {key: row[key] for key in row.keys()} if row is not None else {}


class IngressQueue:
    """Durable ingress queue operations for one profile store."""

    def __init__(
        self,
        profile_home=None,
        store=None,
        now=None,
        settings=None,
        queue_timeout_ms=None,
    ):
        self.profile_home = (
            profile_home or xbot_settings.default_profile_home()
        )
        self._now_arg = now
        self.queue_timeout_ms = _clamp_queue_timeout(queue_timeout_ms)
        self.settings = dict(
            settings
            if isinstance(settings, dict)
            else xbot_settings.load_profile_config_settings(self.profile_home)
        )
        self.cfg = xbot_settings.PluginConfig(
            settings=self.settings, profile_home=self.profile_home
        ).ingress_cfg()
        if store is None:
            try:
                try:
                    self.store = open_store(
                        profile_home=self.profile_home,
                        settings=self.settings,
                        now=now,
                        busy_timeout_ms=self.queue_timeout_ms,
                    )
                except TypeError:
                    self.store = open_store(
                        profile_home=self.profile_home,
                        settings=self.settings,
                        now=now,
                    )
            except QueueUnavailableError:
                raise
            except StoreError as exc:
                raise
            except (OSError, sqlite3.Error) as exc:
                raise QueueUnavailableError(
                    "ingress store unavailable"
                ) from exc
        else:
            self.store = store
        self.profile_id = self.store.profile_id

    # ── clock/config helpers ────────────────────────────────────────────────
    def _now(self) -> int:
        if self._now_arg is not None:
            return _utc_ts(self._now_arg)
        return int(self.store.now())

    def _max_payload_bytes(self) -> int:
        try:
            configured = int(
                xbot_settings.PluginConfig(
                    settings=self.settings, profile_home=self.profile_home
                ).ingress_cfg()["max_payload_bytes"]
            )
        except Exception:  # noqa: BLE001 - fail closed to default
            configured = int(self.cfg.get("max_payload_bytes", 262144))
        return max(1024, min(configured, MAX_PAYLOAD_HARD_CAP))

    def _lease_seconds(self, lease_seconds=None) -> int:
        if lease_seconds is None:
            try:
                return int(
                    xbot_settings.PluginConfig(
                        settings=self.settings, profile_home=self.profile_home
                    ).ingress_cfg()["claim_lease_seconds"]
                )
            except Exception:  # noqa: BLE001
                return int(self.cfg.get("claim_lease_seconds", 120))
        try:
            return max(1, int(lease_seconds))
        except (TypeError, ValueError):
            return int(self.cfg.get("claim_lease_seconds", 120))

    def _audit_max(self) -> int:
        try:
            return int(
                xbot_settings.PluginConfig(
                    settings=self.settings, profile_home=self.profile_home
                ).ingress_cfg()["audit_max"]
            )
        except Exception:  # noqa: BLE001
            return int(self.cfg.get("audit_max", 5000))

    # ── transaction helpers ────────────────────────────────────────────────
    def _transaction(self, *, timeout_ms=None):
        ms = self.queue_timeout_ms if timeout_ms is None else timeout_ms
        if ms is None:
            return self.store.transaction()
        try:
            return self.store.transaction(timeout_ms=ms)
        except TypeError:
            return self.store.transaction()

    def _read(self, *, timeout_ms=None):
        ms = self.queue_timeout_ms if timeout_ms is None else timeout_ms
        if ms is None:
            return self.store.read()
        try:
            return self.store.read(timeout_ms=ms)
        except TypeError:
            return self.store.read()

    @contextlib.contextmanager
    def _accounting_transaction(
        self,
        *,
        source,
        payload_bytes=0,
        detail="ingress queue capacity exceeded",
    ):
        try:
            with self._transaction() as conn:
                yield conn
        except QueueFullError as exc:
            # The failed transaction is already rolled back; record the audit
            # and overflow/error metric in a fresh transaction outside it.
            recorded = False
            with contextlib.suppress(Exception):
                self.record_error(
                    source=source,
                    reason_code="queue_full",
                    detail=detail,
                    payload_bytes=payload_bytes,
                )
                recorded = True
            with contextlib.suppress(Exception):
                exc.audited = recorded
            raise

    def _next_sequence_tx(self, conn, name: str) -> int:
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

    def _kv_get_tx(self, conn, key: str, default: str = "") -> str:
        row = conn.execute(
            "SELECT value FROM state_kv WHERE profile_id=? AND key=?",
            (self.profile_id, key),
        ).fetchone()
        return str(row["value"]) if row is not None else default

    def _kv_set_tx(self, conn, key: str, value, now: int) -> None:
        text = str(value)
        row = conn.execute(
            "SELECT 1 FROM state_kv WHERE profile_id=? AND key=?",
            (self.profile_id, key),
        ).fetchone()
        if row is None:
            conn.execute(
                "INSERT INTO state_kv(profile_id, key, value, updated_at)"
                " VALUES(?,?,?,?)",
                (self.profile_id, key, text, now),
            )
        else:
            conn.execute(
                "UPDATE state_kv SET value=?, updated_at=?"
                " WHERE profile_id=? AND key=?",
                (text, now, self.profile_id, key),
            )

    def _kv_incr_tx(self, conn, key: str, now: int, delta: int = 1) -> int:
        try:
            current = int(self._kv_get_tx(conn, key, "0"))
        except (TypeError, ValueError):
            current = 0
        value = current + int(delta)
        self._kv_set_tx(conn, key, value, now)
        return value

    def _stat_int(self, conn, key: str, default: int = 0) -> int:
        try:
            return int(self._kv_get_tx(conn, key, str(default)))
        except (TypeError, ValueError):
            return default

    def _audit_insert_tx(
        self,
        conn,
        *,
        now: int,
        action: str,
        source: str = "",
        queue_id=None,
        event_uuid: str = "",
        event_type: str = "",
        tweet_id: str = "",
        reason_code: str = "",
        detail: str = "",
        payload_bytes: int = 0,
    ) -> int:
        audit_id = self._next_sequence_tx(conn, "ingress_audit")
        safe_detail = _safe_detail(detail, MAX_AUDIT_DETAIL_CHARS)
        try:
            size = max(0, int(payload_bytes or 0))
        except (TypeError, ValueError):
            size = 0
        conn.execute(
            "INSERT INTO ingress_audit(profile_id, audit_id, ts, action, source,"
            " queue_id, event_uuid, event_type, tweet_id, reason_code, detail,"
            " payload_bytes) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                self.profile_id,
                audit_id,
                int(now),
                _safe_reason(action, "audit")[:64],
                _safe_source(source) if source else "",
                queue_id,
                _safe_detail(event_uuid, MAX_EVENT_UUID_CHARS),
                _safe_detail(event_type, 64),
                _safe_detail(tweet_id, 32),
                _safe_reason(reason_code, "")[:MAX_REASON_CHARS],
                safe_detail,
                size,
            ),
        )
        limit = self._audit_max()
        conn.execute(
            "DELETE FROM ingress_audit WHERE profile_id=? AND audit_id NOT IN ("
            "SELECT audit_id FROM ingress_audit WHERE profile_id=?"
            " ORDER BY audit_id DESC LIMIT ?)",
            (self.profile_id, self.profile_id, limit),
        )
        return audit_id

    def _queue_full(self, conn) -> bool:
        row = conn.execute(
            "SELECT COUNT(*) AS n FROM ingress_events"
            " WHERE profile_id=? AND status IN ('pending','leased')",
            (self.profile_id,),
        ).fetchone()
        return int(row["n"] if row is not None else 0) >= int(
            self.cfg.get("max_pending", 10000)
        )

    def _dedupe_lookup_tx(self, conn, meta: dict) -> tuple[int | None, str]:
        keys = [
            ("event", meta.get("event_uuid") or ""),
            ("tweet", meta.get("tweet_id") or ""),
            ("action", meta.get("action_key") or ""),
        ]
        for kind, value in keys:
            if not value:
                continue
            row = conn.execute(
                "SELECT queue_id FROM ingress_dedupe"
                " WHERE profile_id=? AND kind=? AND value=?",
                (self.profile_id, kind, value),
            ).fetchone()
            if row is not None:
                return int(row["queue_id"]), f"duplicate_{kind}"
        for column, kind in (
            ("event_uuid", "event"),
            ("tweet_id", "tweet"),
            ("action_key", "action"),
        ):
            value = meta.get(column) or ""
            if not value:
                continue
            row = conn.execute(
                f"SELECT queue_id FROM ingress_events"
                f" WHERE profile_id=? AND {column}=? LIMIT 1",
                (self.profile_id, value),
            ).fetchone()
            if row is not None:
                return int(row["queue_id"]), f"duplicate_{kind}"
        if meta.get("event_uuid"):
            row = conn.execute(
                "SELECT 1 FROM event_dedupe WHERE profile_id=? AND event_uuid=?",
                (self.profile_id, meta["event_uuid"]),
            ).fetchone()
            if row is not None:
                return None, "duplicate_event"
        return None, ""

    def _remember_aliases_tx(self, conn, meta: dict, queue_id: int, now: int) -> None:
        for kind, value in (
            ("event", meta.get("event_uuid") or ""),
            ("tweet", meta.get("tweet_id") or ""),
            ("action", meta.get("action_key") or ""),
        ):
            if not value:
                continue
            conn.execute(
                "INSERT OR IGNORE INTO ingress_dedupe"
                "(profile_id, kind, value, queue_id, created_at)"
                " VALUES(?,?,?,?,?)",
                (self.profile_id, kind, str(value), int(queue_id), int(now)),
            )

    def _remember_event_alias_tx(self, conn, meta: dict, queue_id: int, now: int) -> None:
        value = meta.get("event_uuid") or ""
        if not value:
            return
        conn.execute(
            "INSERT OR IGNORE INTO ingress_dedupe"
            "(profile_id, kind, value, queue_id, created_at)"
            " VALUES(?,?,?,?,?)",
            (self.profile_id, "event", str(value), int(queue_id), int(now)),
        )

    def _default_stream_lease_name(self) -> str:
        return stream_lease_name()

    def _fence_fields(self, fence):
        if isinstance(fence, dict):
            return (
                str(fence.get("lease_name") or ""),
                str(fence.get("owner") or ""),
                fence.get("fencing_token"),
            )
        return (
            str(getattr(fence, "lease_name", "") or ""),
            str(getattr(fence, "owner", "") or ""),
            getattr(fence, "fencing_token", None),
        )

    def _validate_stream_fence_tx(self, conn, fence, now: int) -> tuple[bool, str]:
        if fence is None:
            return False, "missing_stream_lease"
        lease_name, owner, token_raw = self._fence_fields(fence)
        if not lease_name or not owner:
            return False, "missing_stream_lease"
        canonical = stream_lease_name()
        if lease_name[:128] != canonical:
            return False, "lease_name_mismatch"
        try:
            token = int(token_raw)
        except (TypeError, ValueError):
            return False, "stale_lease_fence"
        row = conn.execute(
            "SELECT owner, fencing_token, expires_at FROM leases"
            " WHERE profile_id=? AND lease_name=?",
            (self.profile_id, canonical),
        ).fetchone()
        if row is None:
            return False, "stale_lease_fence"
        if (
            str(row["owner"]) != owner[:256]
            or int(row["fencing_token"]) != token
            or int(row["expires_at"]) <= int(now)
        ):
            return False, "stale_lease_fence"
        return True, ""

    def _reject_response(self, reason: str, *, source: str, audited: bool = True) -> dict:
        return {
            "status": "rejected",
            "queue_id": None,
            "reason": reason,
            "audited": bool(audited),
        }

    def audit_enqueue_tx(
        self,
        conn,
        *,
        action: str,
        source: str = "",
        queue_id=None,
        event_uuid: str = "",
        event_type: str = "",
        tweet_id: str = "",
        reason_code: str = "",
        detail: str = "",
        payload_bytes: int = 0,
        request_id: str = "",
        now=None,
    ) -> int:
        """Insert a bounded audit row inside the caller's ingress transaction.

        Producer/transport helpers pass this through ``enqueue(..., audit=...)``
        so success/duplicate request audits commit atomically with the enqueue or
        dedupe transaction; an exception here rolls the transaction back.
        """
        detail_text = detail or ""
        if request_id:
            detail_text = f"request_id={request_id} {detail_text}".strip()
        return self._audit_insert_tx(
            conn,
            now=self._now() if now is None else int(now),
            action=action,
            source=_safe_source(source) if source else "",
            queue_id=queue_id,
            event_uuid=event_uuid,
            event_type=event_type,
            tweet_id=tweet_id,
            reason_code=reason_code,
            detail=detail_text,
            payload_bytes=payload_bytes,
        )

    # ── producers ──────────────────────────────────────────────────────────
    def enqueue(self, event, source="stream", lease_fence=None, audit=None) -> dict:
        now = self._now()
        source_s = _safe_source(source)
        meta, error = _extract_activity(event, source=source_s)
        if meta is None:
            self.record_reject(
                source=source_s,
                reason_code=error or "invalid_event",
                detail=f"enqueue rejected: {error or 'invalid_event'}",
                payload_bytes=0,
            )
            return self._reject_response(error or "invalid_event", source=source_s)
        try:
            payload_json = _canonical_json(meta["payload"])
            payload_utf8 = payload_json.encode("utf-8")
        except UnicodeError:
            self.record_reject(
                source=source_s,
                reason_code="invalid_unicode",
                event_uuid=meta.get("event_uuid", ""),
                event_type=meta.get("event_type", ""),
                tweet_id=meta.get("tweet_id", ""),
                detail="enqueue rejected: payload is not valid UTF-8",
            )
            return self._reject_response("invalid_unicode", source=source_s)
        except (TypeError, ValueError):
            self.record_reject(
                source=source_s,
                reason_code="invalid_json",
                event_uuid=meta.get("event_uuid", ""),
                event_type=meta.get("event_type", ""),
                tweet_id=meta.get("tweet_id", ""),
                detail="enqueue rejected: payload is not JSON serializable",
            )
            return self._reject_response("invalid_json", source=source_s)
        payload_bytes = len(payload_utf8)
        max_bytes = self._max_payload_bytes()
        if payload_bytes > max_bytes:
            self.record_reject(
                source=source_s,
                reason_code="payload_too_large",
                event_uuid=meta.get("event_uuid", ""),
                event_type=meta.get("event_type", ""),
                tweet_id=meta.get("tweet_id", ""),
                detail=f"enqueue rejected: payload bytes {payload_bytes} exceeds limit",
                payload_bytes=payload_bytes,
            )
            return self._reject_response("payload_too_large", source=source_s)
        payload_sha256 = hashlib.sha256(payload_utf8).hexdigest()
        meta["payload_json"] = payload_json
        meta["payload_bytes"] = payload_bytes
        meta["payload_sha256"] = payload_sha256
        meta["max_attempts"] = int(self.cfg.get("max_attempts", 5))

        with self._accounting_transaction(
            source=source_s,
            payload_bytes=payload_bytes,
            detail="ingress queue capacity exceeded during enqueue",
        ) as conn:
            if source_s == "stream":
                ok, fence_reason = self._validate_stream_fence_tx(
                    conn, lease_fence, now
                )
                if not ok:
                    self._kv_incr_tx(conn, "ingress:stat:stale_lease", now)
                    self._audit_insert_tx(
                        conn,
                        now=now,
                        action="stale_lease",
                        source=source_s,
                        event_uuid=meta.get("event_uuid", ""),
                        event_type=meta.get("event_type", ""),
                        tweet_id=meta.get("tweet_id", ""),
                        reason_code=fence_reason,
                        detail="stale or missing stream leader lease fence rejected",
                        payload_bytes=payload_bytes,
                    )
                    return self._reject_response(fence_reason, source=source_s)
            existing_qid, dup_reason = self._dedupe_lookup_tx(conn, meta)
            if dup_reason:
                if existing_qid is not None:
                    self._remember_event_alias_tx(conn, meta, existing_qid, now)
                reason = dup_reason
                self._kv_incr_tx(conn, "ingress:stat:duplicates", now)
                result = {
                    "status": "duplicate",
                    "queue_id": existing_qid,
                    "reason": reason,
                }
                if audit is not None:
                    audit(self, conn, result, meta)
                return result
            if self._queue_full(conn):
                raise QueueFullError("ingress queue full")
            queue_id = self._next_sequence_tx(conn, "ingress_queue")
            conn.execute(
                "INSERT INTO ingress_events(profile_id, queue_id, event_uuid,"
                " event_type, tweet_id, author_id, author_username,"
                " conversation_id, action_key, source, payload_kind, payload_json,"
                " payload_bytes, payload_sha256, schema_version, status, attempts,"
                " max_attempts, available_at, lease_owner, fencing_token,"
                " claimed_at, lease_expires_at, dispatch_started,"
                " dispatch_started_at, completed_at, terminal_reason, last_error,"
                " created_at, updated_at)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    self.profile_id,
                    queue_id,
                    meta.get("event_uuid", ""),
                    meta["event_type"],
                    meta["tweet_id"],
                    meta.get("author_id", ""),
                    meta.get("author_username", ""),
                    meta.get("conversation_id", ""),
                    meta["action_key"],
                    source_s,
                    meta["payload_kind"],
                    meta["payload_json"],
                    payload_bytes,
                    payload_sha256,
                    1,
                    "pending",
                    0,
                    meta["max_attempts"],
                    now,
                    "",
                    0,
                    None,
                    None,
                    0,
                    None,
                    None,
                    "",
                    "",
                    now,
                    now,
                ),
            )
            self._remember_aliases_tx(conn, meta, queue_id, now)
            self._kv_set_tx(conn, "ingress:stat:last_enqueue", now, now)
            result = {"status": "enqueued", "queue_id": queue_id, "reason": ""}
            if audit is not None:
                audit(self, conn, result, meta)
            return result

    def ingest_poll_page(self, page, source="poll", *, advance_cursor=True) -> dict:
        now = self._now()
        source_s = _safe_source(source or "poll")
        if not isinstance(page, dict):
            self.record_reject(
                source=source_s,
                reason_code="malformed_poll_page",
                detail="poll page is not an object",
            )
            return {"status": "rejected", "enqueued": 0, "duplicate": 0, "rejected": 1}
        mentions = page.get("data")
        if mentions is None:
            mentions = []
        if not isinstance(mentions, list):
            self.record_reject(
                source=source_s,
                reason_code="malformed_poll_page",
                detail="poll data is not a list",
            )
            return {"status": "rejected", "enqueued": 0, "duplicate": 0, "rejected": 1}
        includes = page.get("includes")
        includes = includes if isinstance(includes, dict) else {}
        enqueued = 0
        duplicates = 0
        rejected = 0
        max_id = None
        max_bytes = self._max_payload_bytes()
        max_attempts = int(self.cfg.get("max_attempts", 5))

        with self._accounting_transaction(
            source=source_s,
            detail="ingress queue capacity exceeded during poll ingest",
        ) as conn:
            for mention in mentions:
                candidate_id = (
                    _valid_tweet_id(mention.get("id"))
                    if isinstance(mention, dict)
                    else ""
                )
                if candidate_id and (
                    max_id is None or int(candidate_id) > int(max_id)
                ):
                    max_id = candidate_id
                meta, error = _extract_poll_mention(
                    mention, includes, source=source_s
                )
                if meta is None:
                    rejected += 1
                    self._kv_incr_tx(conn, "ingress:stat:rejects", now)
                    self._audit_insert_tx(
                        conn,
                        now=now,
                        action="reject",
                        source=source_s,
                        tweet_id=candidate_id,
                        reason_code=error or "malformed_mention",
                        detail="poll mention rejected during validation",
                        payload_bytes=0,
                    )
                    continue
                tid = meta["tweet_id"]
                try:
                    payload_json = _canonical_json(meta["payload"])
                    payload_utf8 = payload_json.encode("utf-8")
                except UnicodeError:
                    rejected += 1
                    self._kv_incr_tx(conn, "ingress:stat:rejects", now)
                    self._audit_insert_tx(
                        conn,
                        now=now,
                        action="reject",
                        source=source_s,
                        event_type=meta.get("event_type", ""),
                        tweet_id=tid,
                        reason_code="invalid_unicode",
                        detail="poll mention rejected: payload is not valid UTF-8",
                        payload_bytes=0,
                    )
                    continue
                except (TypeError, ValueError):
                    rejected += 1
                    self._kv_incr_tx(conn, "ingress:stat:rejects", now)
                    self._audit_insert_tx(
                        conn,
                        now=now,
                        action="reject",
                        source=source_s,
                        event_type=meta.get("event_type", ""),
                        tweet_id=tid,
                        reason_code="invalid_json",
                        detail="poll mention rejected: payload is not JSON serializable",
                        payload_bytes=0,
                    )
                    continue
                payload_bytes = len(payload_utf8)
                if payload_bytes > max_bytes:
                    rejected += 1
                    self._kv_incr_tx(conn, "ingress:stat:rejects", now)
                    self._audit_insert_tx(
                        conn,
                        now=now,
                        action="reject",
                        source=source_s,
                        event_type=meta.get("event_type", ""),
                        tweet_id=tid,
                        reason_code="payload_too_large",
                        detail=f"poll mention rejected: payload bytes {payload_bytes} exceeds limit",
                        payload_bytes=payload_bytes,
                    )
                    continue
                meta["payload_json"] = payload_json
                meta["payload_bytes"] = payload_bytes
                meta["payload_sha256"] = hashlib.sha256(
                    payload_utf8
                ).hexdigest()
                existing_qid, dup_reason = self._dedupe_lookup_tx(conn, meta)
                if dup_reason:
                    duplicates += 1
                    if existing_qid is not None:
                        self._remember_event_alias_tx(
                            conn, meta, existing_qid, now
                        )
                    self._kv_incr_tx(conn, "ingress:stat:duplicates", now)
                    continue
                if self._queue_full(conn):
                    raise QueueFullError("ingress queue full")
                queue_id = self._next_sequence_tx(conn, "ingress_queue")
                conn.execute(
                    "INSERT INTO ingress_events(profile_id, queue_id, event_uuid,"
                    " event_type, tweet_id, author_id, author_username,"
                    " conversation_id, action_key, source, payload_kind,"
                    " payload_json, payload_bytes, payload_sha256, schema_version,"
                    " status, attempts, max_attempts, available_at, lease_owner,"
                    " fencing_token, claimed_at, lease_expires_at, dispatch_started,"
                    " dispatch_started_at, completed_at, terminal_reason, last_error,"
                    " created_at, updated_at)"
                    " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        self.profile_id,
                        queue_id,
                        "",
                        meta["event_type"],
                        tid,
                        meta.get("author_id", ""),
                        meta.get("author_username", ""),
                        meta.get("conversation_id", ""),
                        meta["action_key"],
                        source_s,
                        meta["payload_kind"],
                        payload_json,
                        payload_bytes,
                        meta["payload_sha256"],
                        1,
                        "pending",
                        0,
                        max_attempts,
                        now,
                        "",
                        0,
                        None,
                        None,
                        0,
                        None,
                        None,
                        "",
                        "",
                        now,
                        now,
                    ),
                )
                self._remember_aliases_tx(conn, meta, queue_id, now)
                enqueued += 1
            if advance_cursor and max_id is not None:
                self._set_poll_cursor_tx(conn, max_id, now)
            if enqueued:
                self._kv_set_tx(conn, "ingress:stat:last_enqueue", now, now)
            return {
                "status": "ok",
                "enqueued": enqueued,
                "duplicate": duplicates,
                "rejected": rejected,
                "cursor": max_id,
            }

    def _set_poll_cursor_tx(self, conn, max_id, now: int) -> None:
        new_value = str(max_id)
        for key in (POLL_CURSOR_KEY, "since_id"):
            old = self._kv_get_tx(conn, key, "")
            should_set = True
            if old:
                try:
                    if int(new_value) <= int(old):
                        should_set = False
                except (TypeError, ValueError):
                    pass
            if should_set:
                self._kv_set_tx(conn, key, new_value, now)

    def get_poll_cursor(self):
        with self._read() as conn:
            value = self._kv_get_tx(conn, POLL_CURSOR_KEY, "")
            if value:
                return value
            return None

    def get_poll_bot_id(self):
        with self._read() as conn:
            value = self._kv_get_tx(conn, POLL_BOT_ID_KEY, "")
            return value or None

    def get_poll_continuation(self):
        with self._read() as conn:
            raw = self._kv_get_tx(conn, POLL_CONTINUATION_KEY, "")
        if not raw:
            return None
        try:
            data = json.loads(raw)
        except (TypeError, ValueError):
            return None
        if not isinstance(data, dict):
            return None
        raw_token = data.get("pagination_token")
        if not isinstance(raw_token, str):
            return None
        token = raw_token
        if not token or len(token) > MAX_POLL_TOKEN_CHARS:
            return None
        return {
            "pagination_token": token,
            "since_id": str(data.get("since_id") or ""),
            "newest_id": str(data.get("newest_id") or ""),
            "bot_user_id": str(data.get("bot_user_id") or ""),
        }

    def get_poll_status(self) -> dict:
        with self._read() as conn:
            raw = self._kv_get_tx(conn, POLL_LAST_RESULT_KEY, "")
        if not raw:
            return {}
        try:
            data = json.loads(raw)
        except (TypeError, ValueError):
            return {}
        return data if isinstance(data, dict) else {}

    def _purge_pending_tx(self, conn) -> int:
        rows = conn.execute(
            "SELECT * FROM ingress_events"
            " WHERE profile_id=? AND status IN ('pending','leased')"
            " AND dispatch_started=0",
            (self.profile_id,),
        ).fetchall()
        queue_ids = [int(row["queue_id"]) for row in rows]
        if queue_ids:
            now = self._now()
            for row in rows:
                if str(row["status"] or "") == "leased":
                    self._release_pre_dispatch_claim_tx(
                        conn, row, now, allow_any_lease=True
                    )
            placeholders = ",".join("?" for _ in queue_ids)
            conn.execute(
                "DELETE FROM ingress_dedupe WHERE profile_id=?"
                f" AND queue_id IN ({placeholders})",
                (self.profile_id, *queue_ids),
            )
            conn.execute(
                "DELETE FROM ingress_events WHERE profile_id=?"
                f" AND queue_id IN ({placeholders})",
                (self.profile_id, *queue_ids),
            )
        return len(queue_ids)

    def purge(self) -> dict:
        """Purge pending/pre-dispatch rows and their dedupe aliases."""
        with self._transaction() as conn:
            purged = self._purge_pending_tx(conn)
        return {"status": "ok", "purged": purged}

    def _poll_state_present_tx(self, conn, *, include_bot_id: bool = True) -> bool:
        keys = [POLL_CURSOR_KEY, "since_id", POLL_CONTINUATION_KEY]
        if include_bot_id:
            keys.append(POLL_BOT_ID_KEY)
        for key in keys:
            if self._kv_get_tx(conn, key, ""):
                return True
        row = conn.execute(
            "SELECT 1 FROM ingress_events WHERE profile_id=?"
            " AND status IN ('pending','leased') LIMIT 1",
            (self.profile_id,),
        ).fetchone()
        return row is not None

    def has_poll_state(self, *, include_bot_id: bool = True) -> bool:
        """True when identity-bound cursor/continuation or pending queue state exists."""
        with self._read() as conn:
            return self._poll_state_present_tx(
                conn, include_bot_id=include_bot_id
            )

    def _reset_poll_state_tx(self, conn, bot_user_id: str, now: int) -> None:
        for key in (
            POLL_CURSOR_KEY,
            "since_id",
            POLL_CONTINUATION_KEY,
            POLL_LAST_RESULT_KEY,
        ):
            conn.execute(
                "DELETE FROM state_kv WHERE profile_id=? AND key=?",
                (self.profile_id, key),
            )
        self._kv_set_tx(conn, POLL_BOT_ID_KEY, bot_user_id, now)

    def ensure_poll_identity(self, bot_user_id, *, allow_mutation: bool = True) -> dict:
        """Bind cursor/queue to the configured bot id, purging on identity change.

        A changed identity or unbound legacy cursor/continuation/pending state
        purges pending rows and resets cursor/continuation only if the purge
        succeeds; otherwise fail closed with ``PollIdentityError`` so startup is
        refused. With ``allow_mutation=False`` (dry run), mismatched or
        unverified state is refused without touching stored rows or cursors.
        """
        bot = str(bot_user_id or "").strip()
        if (
            not bot
            or not bot.isascii()
            or not bot.isdigit()
            or len(bot) > 32
        ):
            raise PollIdentityError("invalid_bot_identity")
        now = self._now()
        try:
            with self._read() as conn:
                stored = self._kv_get_tx(conn, POLL_BOT_ID_KEY, "")
                legacy_present = False
                if not stored:
                    legacy_present = self._poll_state_present_tx(
                        conn, include_bot_id=False
                    )
        except Exception as exc:
            raise PollIdentityError("identity_store_unavailable") from exc
        if stored == bot:
            return {"status": "ok", "previous": stored, "purged": 0}
        if not allow_mutation:
            if stored:
                raise PollIdentityError("identity_change_refused_dry_run")
            if legacy_present:
                raise PollIdentityError("identity_state_unverified_dry_run")
            return {"status": "unbound", "previous": "", "purged": 0}
        if not stored and not legacy_present:
            try:
                with self._transaction() as conn:
                    self._kv_set_tx(conn, POLL_BOT_ID_KEY, bot, now)
            except Exception as exc:
                raise PollIdentityError("identity_store_unavailable") from exc
            return {"status": "bound", "previous": "", "purged": 0}
        try:
            purged = int(self.purge().get("purged", 0))
        except Exception as exc:
            raise PollIdentityError("identity_purge_unavailable") from exc
        try:
            with self._transaction() as conn:
                self._reset_poll_state_tx(conn, bot, now)
        except Exception as exc:
            raise PollIdentityError("identity_reset_failed") from exc
        return {"status": "reset", "previous": stored, "purged": purged}

    def advance_poll_cursor(self, max_id, *, bot_user_id=None) -> None:
        now = self._now()
        with self._transaction() as conn:
            if max_id is not None:
                self._set_poll_cursor_tx(conn, max_id, now)
            conn.execute(
                "DELETE FROM state_kv WHERE profile_id=? AND key=?",
                (self.profile_id, POLL_CONTINUATION_KEY),
            )
            if bot_user_id:
                self._kv_set_tx(conn, POLL_BOT_ID_KEY, str(bot_user_id), now)

    def set_poll_continuation(
        self,
        pagination_token,
        *,
        since_id=None,
        newest_id=None,
        bot_user_id=None,
    ) -> None:
        token = (
            pagination_token
            if isinstance(pagination_token, str)
            else (str(pagination_token) if pagination_token is not None else "")
        )
        if not token:
            return
        if len(token) > MAX_POLL_TOKEN_CHARS:
            raise ValueError("pagination_token_too_long")
        payload = json.dumps(
            {
                "pagination_token": token,
                "since_id": str(since_id or ""),
                "newest_id": str(newest_id or ""),
                "bot_user_id": str(bot_user_id or ""),
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        now = self._now()
        with self._transaction() as conn:
            self._kv_set_tx(conn, POLL_CONTINUATION_KEY, payload, now)

    def clear_poll_continuation(self) -> None:
        with self._transaction() as conn:
            conn.execute(
                "DELETE FROM state_kv WHERE profile_id=? AND key=?",
                (self.profile_id, POLL_CONTINUATION_KEY),
            )

    def record_poll_result(
        self,
        reason,
        *,
        pages=0,
        cursor_advanced=False,
        max_id=None,
        enqueued=0,
        duplicates=0,
        rejected=0,
    ) -> None:
        payload = json.dumps(
            {
                "reason": str(reason or "ok"),
                "pages": int(pages or 0),
                "cursor_advanced": bool(cursor_advanced),
                "max_id": str(max_id or ""),
                "enqueued": int(enqueued or 0),
                "duplicate": int(duplicates or 0),
                "rejected": int(rejected or 0),
                "at": int(self._now()),
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        now = self._now()
        with self._transaction() as conn:
            self._kv_set_tx(conn, POLL_LAST_RESULT_KEY, payload, now)

    def record_reject(
        self,
        source="",
        reason_code="",
        event_uuid="",
        event_type="",
        tweet_id="",
        detail="",
        payload_bytes=0,
        queue_id=None,
    ) -> dict:
        now = self._now()
        with self._transaction() as conn:
            self._kv_incr_tx(conn, "ingress:stat:rejects", now)
            audit_id = self._audit_insert_tx(
                conn,
                now=now,
                action="reject",
                source=_safe_source(source) if source else "",
                queue_id=queue_id,
                event_uuid=event_uuid,
                event_type=event_type,
                tweet_id=tweet_id,
                reason_code=reason_code,
                detail=detail,
                payload_bytes=payload_bytes,
            )
        return {"status": "recorded", "audit_id": audit_id}

    def record_error(
        self,
        *,
        source="",
        reason_code="",
        detail="",
        payload_bytes=0,
        queue_id=None,
    ) -> dict:
        """Audit/count a producer failure (queue full, store/lock/timeout)."""
        now = self._now()
        reason = _safe_reason(reason_code, "error")
        with self._transaction() as conn:
            self._kv_incr_tx(conn, "ingress:stat:errors", now)
            if reason == "queue_full":
                self._kv_incr_tx(conn, "ingress:stat:queue_full", now)
            audit_id = self._audit_insert_tx(
                conn,
                now=now,
                action="enqueue_overflow" if reason == "queue_full" else "enqueue_error",
                source=_safe_source(source) if source else "",
                queue_id=queue_id,
                reason_code=reason,
                detail=detail,
                payload_bytes=payload_bytes,
            )
        return {"status": "recorded", "audit_id": audit_id}

    # ── consumer lifecycle ────────────────────────────────────────────────
    def _release_pre_dispatch_claim_tx(
        self, conn, row, now: int, *, allow_any_lease: bool = False
    ) -> None:
        tid = ""
        qid = 0
        owner = ""
        token = 0
        with contextlib.suppress(Exception):
            if "tweet_id" in row.keys():
                tid = str(row["tweet_id"] or "").strip()
            if "queue_id" in row.keys():
                qid = int(row["queue_id"] or 0)
            if "lease_owner" in row.keys():
                owner = str(row["lease_owner"] or "")
            if "fencing_token" in row.keys():
                token = int(row["fencing_token"] or 0)
        if not tid or qid <= 0 or not owner or token <= 0:
            return
        fn = getattr(self.store, "release_claim_tx", None)
        if callable(fn):
            with contextlib.suppress(Exception):
                fn(
                    conn,
                    tid,
                    now=now,
                    lease_queue_id=qid,
                    lease_owner=owner,
                    lease_fencing_token=token,
                    allow_expired=True,
                    allow_any_lease=allow_any_lease,
                )

    def _dead_letter_expired_pre_dispatch_tx(self, conn, row, now: int) -> bool:
        qid = int(row["queue_id"])
        self._release_pre_dispatch_claim_tx(conn, row, now)
        reason = _safe_reason("max_attempts_exhausted")
        error = _safe_reason("lease expired at max attempts")
        cur = conn.execute(
            "UPDATE ingress_events SET status='dead_letter',"
            " terminal_reason=?, last_error=?, completed_at=?, updated_at=?"
            " WHERE profile_id=? AND queue_id=? AND status='leased'"
            " AND dispatch_started=0 AND lease_expires_at IS NOT NULL"
            " AND lease_expires_at <= ?",
            (reason, error, now, now, self.profile_id, qid, now),
        )
        if cur.rowcount != 1:
            return False
        self._audit_insert_tx(
            conn,
            now=now,
            action="dead_letter",
            source=row["source"] if "source" in row.keys() else "",
            queue_id=qid,
            event_uuid=row["event_uuid"] if "event_uuid" in row.keys() else "",
            event_type=row["event_type"] if "event_type" in row.keys() else "",
            tweet_id=row["tweet_id"] if "tweet_id" in row.keys() else "",
            reason_code=reason,
            detail="pre-dispatch lease expired at max attempts",
        )
        self._kv_set_tx(conn, "ingress:stat:last_completion", now, now)
        return True

    def _record_post_dispatch_unknown_tx(self, conn, row, now: int) -> bool:
        cur = conn.execute(
            "UPDATE ingress_events SET status='dead_letter',"
            " terminal_reason='dispatch_outcome_unknown', completed_at=?,"
            " updated_at=?, last_error=CASE WHEN last_error='' THEN"
            " 'lease expired after dispatch started' ELSE last_error END"
            " WHERE profile_id=? AND queue_id=? AND status='leased'"
            " AND dispatch_started=1 AND lease_expires_at IS NOT NULL"
            " AND lease_expires_at <= ?",
            (now, now, self.profile_id, int(row["queue_id"]), now),
        )
        if cur.rowcount != 1:
            return False
        self._audit_insert_tx(
            conn,
            now=now,
            action="dead_letter",
            source=row["source"] if "source" in row.keys() else "",
            queue_id=int(row["queue_id"]),
            event_uuid=row["event_uuid"] if "event_uuid" in row.keys() else "",
            event_type=row["event_type"] if "event_type" in row.keys() else "",
            tweet_id=row["tweet_id"] if "tweet_id" in row.keys() else "",
            reason_code="dispatch_outcome_unknown",
            detail="post-dispatch lease expired; terminal unknown outcome",
        )
        self._kv_set_tx(conn, "ingress:stat:last_completion", now, now)
        return True

    def claim_next(self, owner, lease_seconds=None) -> dict | None:
        owner_s = str(owner or "").strip()[:256]
        if not owner_s:
            return None
        now = self._now()
        ttl = self._lease_seconds(lease_seconds)
        expires = now + ttl
        with self._transaction() as conn:
            # Expired post-dispatch leases are terminal unknown, never replayed.
            expired_dispatched = conn.execute(
                "SELECT * FROM ingress_events WHERE profile_id=? AND status='leased'"
                " AND dispatch_started=1 AND lease_expires_at IS NOT NULL"
                " AND lease_expires_at <= ?",
                (self.profile_id, now),
            ).fetchall()
            for row in expired_dispatched:
                self._record_post_dispatch_unknown_tx(conn, row, now)
            expired_pre = conn.execute(
                "SELECT * FROM ingress_events WHERE profile_id=? AND status='leased'"
                " AND dispatch_started=0 AND lease_expires_at IS NOT NULL"
                " AND lease_expires_at <= ?",
                (self.profile_id, now),
            ).fetchall()
            for row in expired_pre:
                attempts = int(row["attempts"] or 0)
                max_attempts = max(1, int(row["max_attempts"] or 1))
                if attempts >= max_attempts:
                    self._dead_letter_expired_pre_dispatch_tx(conn, row, now)
                else:
                    self._release_pre_dispatch_claim_tx(conn, row, now)
            row = conn.execute(
                "SELECT * FROM ingress_events WHERE profile_id=? AND ("
                " (status='pending' AND available_at <= ?)"
                " OR (status='leased' AND dispatch_started=0"
                "     AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?"
                "     AND attempts < max_attempts)"
                ") ORDER BY available_at, queue_id LIMIT 1",
                (self.profile_id, now, now),
            ).fetchone()
            if row is None:
                return None
            prev_token = int(row["fencing_token"] or 0)
            new_token = prev_token + 1
            cur = conn.execute(
                "UPDATE ingress_events SET status='leased', lease_owner=?,"
                " fencing_token=?, attempts=attempts+1, claimed_at=?,"
                " lease_expires_at=?, available_at=?, dispatch_started=0,"
                " dispatch_started_at=NULL, terminal_reason='', updated_at=?"
                " WHERE profile_id=? AND queue_id=? AND status=? AND"
                " lease_owner=? AND fencing_token=?"
                " AND (status='pending' OR (dispatch_started=0 AND"
                " lease_expires_at IS NOT NULL AND lease_expires_at <= ?))",
                (
                    owner_s,
                    new_token,
                    now,
                    expires,
                    now,
                    now,
                    self.profile_id,
                    int(row["queue_id"]),
                    str(row["status"]),
                    str(row["lease_owner"] or ""),
                    prev_token,
                    now,
                ),
            )
            if cur.rowcount != 1:
                return None
            claimed = conn.execute(
                "SELECT * FROM ingress_events WHERE profile_id=? AND queue_id=?",
                (self.profile_id, int(row["queue_id"])),
            ).fetchone()
            return _row_dict(claimed)

    def _cas_lease_tx(
        self,
        conn,
        queue_id,
        owner,
        fencing_token,
        now: int,
        *,
        allow_dispatched: bool = True,
        require_unexpired: bool = True,
    ) -> dict | None:
        try:
            qid = int(queue_id)
        except (TypeError, ValueError):
            return None
        owner_s = str(owner or "").strip()[:256]
        try:
            token = int(fencing_token)
        except (TypeError, ValueError):
            return None
        conditions = [
            "profile_id=?",
            "queue_id=?",
            "status='leased'",
            "lease_owner=?",
            "fencing_token=?",
        ]
        params: list[Any] = [self.profile_id, qid, owner_s, token]
        if require_unexpired:
            conditions.append("lease_expires_at IS NOT NULL AND lease_expires_at > ?")
            params.append(now)
        if not allow_dispatched:
            conditions.append("dispatch_started=0")
        row = conn.execute(
            f"SELECT * FROM ingress_events WHERE {' AND '.join(conditions)}",
            tuple(params),
        ).fetchone()
        return _row_dict(row) if row is not None else None

    def renew(self, queue_id, owner, fencing_token, lease_seconds=None) -> bool:
        now = self._now()
        ttl = self._lease_seconds(lease_seconds)
        with self._transaction() as conn:
            row = self._cas_lease_tx(
                conn, queue_id, owner, fencing_token, now
            )
            if row is None:
                return False
            cur = conn.execute(
                "UPDATE ingress_events SET lease_expires_at=?, updated_at=?"
                " WHERE profile_id=? AND queue_id=? AND status='leased'"
                " AND lease_owner=? AND fencing_token=?"
                " AND lease_expires_at IS NOT NULL AND lease_expires_at > ?",
                (
                    now + ttl,
                    now,
                    self.profile_id,
                    int(row["queue_id"]),
                    row["lease_owner"],
                    int(row["fencing_token"]),
                    now,
                ),
            )
            return cur.rowcount == 1

    def mark_dispatch_started(self, queue_id, owner, fencing_token) -> bool:
        now = self._now()
        with self._transaction() as conn:
            row = self._cas_lease_tx(
                conn, queue_id, owner, fencing_token, now, allow_dispatched=False
            )
            if row is None:
                return False
            cur = conn.execute(
                "UPDATE ingress_events SET dispatch_started=1,"
                " dispatch_started_at=?, updated_at=?"
                " WHERE profile_id=? AND queue_id=? AND status='leased'"
                " AND lease_owner=? AND fencing_token=? AND dispatch_started=0"
                " AND lease_expires_at IS NOT NULL AND lease_expires_at > ?",
                (
                    now,
                    now,
                    self.profile_id,
                    int(row["queue_id"]),
                    row["lease_owner"],
                    int(row["fencing_token"]),
                    now,
                ),
            )
            return cur.rowcount == 1

    def complete(self, queue_id, owner, fencing_token, reason="") -> bool:
        now = self._now()
        reason_s = _safe_reason(reason or "completed", "completed")
        with self._transaction() as conn:
            row = self._cas_lease_tx(
                conn, queue_id, owner, fencing_token, now
            )
            if row is None:
                return False
            cur = conn.execute(
                "UPDATE ingress_events SET status='completed',"
                " terminal_reason=?, completed_at=?, updated_at=?"
                " WHERE profile_id=? AND queue_id=? AND status='leased'"
                " AND lease_owner=? AND fencing_token=?"
                " AND lease_expires_at IS NOT NULL AND lease_expires_at > ?",
                (
                    reason_s,
                    now,
                    now,
                    self.profile_id,
                    int(row["queue_id"]),
                    row["lease_owner"],
                    int(row["fencing_token"]),
                    now,
                ),
            )
            if cur.rowcount != 1:
                return False
            self._audit_insert_tx(
                conn,
                now=now,
                action="complete",
                source=row.get("source", ""),
                queue_id=int(row["queue_id"]),
                event_uuid=row.get("event_uuid", ""),
                event_type=row.get("event_type", ""),
                tweet_id=row.get("tweet_id", ""),
                reason_code=reason_s,
                detail="ingress item completed",
            )
            self._kv_set_tx(conn, "ingress:stat:last_completion", now, now)
            return True

    def skip(self, queue_id, owner, fencing_token, reason="") -> bool:
        now = self._now()
        reason_s = _safe_reason(reason or "skipped", "skipped")
        with self._transaction() as conn:
            row = self._cas_lease_tx(
                conn, queue_id, owner, fencing_token, now
            )
            if row is None:
                # Administrative rejection of an unclaimed pending row (no
                # owner/fence yet). Claimed rows always require the lease CAS.
                try:
                    qid = int(queue_id)
                except (TypeError, ValueError):
                    return False
                if str(owner or "").strip() == "" and str(fencing_token or "0") == "0":
                    pending = conn.execute(
                        "SELECT * FROM ingress_events WHERE profile_id=?"
                        " AND queue_id=? AND status='pending'"
                        " AND lease_owner='' AND fencing_token=0",
                        (self.profile_id, qid),
                    ).fetchone()
                    if pending is None:
                        return False
                    cur = conn.execute(
                        "UPDATE ingress_events SET status='skipped',"
                        " terminal_reason=?, completed_at=?, updated_at=?"
                        " WHERE profile_id=? AND queue_id=? AND status='pending'"
                        " AND lease_owner='' AND fencing_token=0",
                        (reason_s, now, now, self.profile_id, qid),
                    )
                    if cur.rowcount != 1:
                        return False
                    row = _row_dict(pending)
                else:
                    return False
            else:
                cur = conn.execute(
                    "UPDATE ingress_events SET status='skipped',"
                    " terminal_reason=?, completed_at=?, updated_at=?"
                    " WHERE profile_id=? AND queue_id=? AND status='leased'"
                    " AND lease_owner=? AND fencing_token=?"
                    " AND lease_expires_at IS NOT NULL AND lease_expires_at > ?",
                    (
                        reason_s,
                        now,
                        now,
                        self.profile_id,
                        int(row["queue_id"]),
                        row["lease_owner"],
                        int(row["fencing_token"]),
                        now,
                    ),
                )
                if cur.rowcount != 1:
                    return False
            self._audit_insert_tx(
                conn,
                now=now,
                action="skip",
                source=row.get("source", ""),
                queue_id=int(row["queue_id"]),
                event_uuid=row.get("event_uuid", ""),
                event_type=row.get("event_type", ""),
                tweet_id=row.get("tweet_id", ""),
                reason_code=reason_s,
                detail=f"ingress item skipped: {reason_s}",
            )
            self._kv_set_tx(conn, "ingress:stat:last_completion", now, now)
            return True

    def retry_pre_dispatch(
        self,
        queue_id,
        owner,
        fencing_token,
        error="",
        reason="",
    ) -> bool:
        """Return a known no-write leased row to retry/backoff safely.

        Used when a consumer set ``dispatch_started`` but the shared sender
        reported a pre-write transient failure (no public post attempted).
        """
        now = self._now()
        safe_error = xbot_approval.safe_error(
            "" if error is None else str(error), 500
        )
        with self._transaction() as conn:
            row = self._cas_lease_tx(
                conn, queue_id, owner, fencing_token, now
            )
            if row is None:
                return False
            qid = int(row["queue_id"])
            attempts = int(row["attempts"] or 0)
            max_attempts = max(1, int(row["max_attempts"] or 1))
            if attempts >= max_attempts:
                terminal_reason = _safe_reason("max_attempts_exhausted")
                cur = conn.execute(
                    "UPDATE ingress_events SET status='dead_letter',"
                    " terminal_reason=?, last_error=?, dispatch_started=0,"
                    " dispatch_started_at=NULL, completed_at=?, updated_at=?"
                    " WHERE profile_id=? AND queue_id=? AND status='leased'"
                    " AND lease_owner=? AND fencing_token=?",
                    (
                        terminal_reason,
                        safe_error,
                        now,
                        now,
                        self.profile_id,
                        qid,
                        row["lease_owner"],
                        int(row["fencing_token"]),
                    ),
                )
                if cur.rowcount != 1:
                    return False
                self._audit_insert_tx(
                    conn,
                    now=now,
                    action="dead_letter",
                    source=row.get("source", ""),
                    queue_id=qid,
                    event_uuid=row.get("event_uuid", ""),
                    event_type=row.get("event_type", ""),
                    tweet_id=row.get("tweet_id", ""),
                    reason_code=terminal_reason,
                    detail=safe_error or "pre-write retry attempts exhausted",
                )
                self._kv_set_tx(conn, "ingress:stat:last_completion", now, now)
                return True
            try:
                cfg = xbot_settings.PluginConfig(
                    settings=self.settings, profile_home=self.profile_home
                ).ingress_cfg()
                base = int(cfg.get("retry_base_seconds", 5))
                cap = int(cfg.get("retry_max_seconds", 300))
            except Exception:  # noqa: BLE001
                base = int(self.cfg.get("retry_base_seconds", 5))
                cap = int(self.cfg.get("retry_max_seconds", 300))
            delay = min(cap, base * (2 ** max(0, attempts - 1)))
            available = now + max(1, delay)
            cur = conn.execute(
                "UPDATE ingress_events SET status='pending', dispatch_started=0,"
                " dispatch_started_at=NULL, lease_owner='',"
                " lease_expires_at=NULL, claimed_at=NULL, available_at=?,"
                " terminal_reason='', last_error=?, updated_at=?"
                " WHERE profile_id=? AND queue_id=? AND status='leased'"
                " AND lease_owner=? AND fencing_token=?",
                (
                    available,
                    safe_error,
                    now,
                    self.profile_id,
                    qid,
                    row["lease_owner"],
                    int(row["fencing_token"]),
                ),
            )
            if cur.rowcount != 1:
                return False
            self._kv_incr_tx(conn, "ingress:stat:retries", now)
            self._audit_insert_tx(
                conn,
                now=now,
                action="retry",
                source=row.get("source", ""),
                queue_id=qid,
                event_uuid=row.get("event_uuid", ""),
                event_type=row.get("event_type", ""),
                tweet_id=row.get("tweet_id", ""),
                reason_code="retry_scheduled",
                detail=safe_error or "pre-write transient failure",
            )
            return True

    def fail(
        self,
        queue_id,
        owner,
        fencing_token,
        error="",
        retryable=False,
        reason="",
    ) -> bool:
        now = self._now()
        safe_error = xbot_approval.safe_error(
            "" if error is None else str(error), 500
        )
        with self._transaction() as conn:
            row = self._cas_lease_tx(
                conn, queue_id, owner, fencing_token, now
            )
            if row is None:
                return False
            qid = int(row["queue_id"])
            dispatched = bool(int(row["dispatch_started"] or 0))
            if dispatched:
                # Post-dispatch failure is terminal unknown outcome; never retry.
                cur = conn.execute(
                    "UPDATE ingress_events SET status='dead_letter',"
                    " terminal_reason='dispatch_outcome_unknown',"
                    " last_error=?, completed_at=?, updated_at=?"
                    " WHERE profile_id=? AND queue_id=? AND status='leased'"
                    " AND lease_owner=? AND fencing_token=?",
                    (
                        safe_error or "post-dispatch failure",
                        now,
                        now,
                        self.profile_id,
                        qid,
                        row["lease_owner"],
                        int(row["fencing_token"]),
                    ),
                )
                if cur.rowcount != 1:
                    return False
                self._audit_insert_tx(
                    conn,
                    now=now,
                    action="dead_letter",
                    source=row.get("source", ""),
                    queue_id=qid,
                    event_uuid=row.get("event_uuid", ""),
                    event_type=row.get("event_type", ""),
                    tweet_id=row.get("tweet_id", ""),
                    reason_code="dispatch_outcome_unknown",
                    detail=safe_error or "post-dispatch failure",
                )
                self._kv_set_tx(conn, "ingress:stat:last_completion", now, now)
                return True
            attempts = int(row["attempts"] or 0)
            max_attempts = max(1, int(row["max_attempts"] or 1))
            can_retry = bool(retryable) and attempts < max_attempts
            if can_retry:
                try:
                    cfg = xbot_settings.PluginConfig(
                        settings=self.settings, profile_home=self.profile_home
                    ).ingress_cfg()
                    base = int(cfg.get("retry_base_seconds", 5))
                    cap = int(cfg.get("retry_max_seconds", 300))
                except Exception:  # noqa: BLE001
                    base = int(self.cfg.get("retry_base_seconds", 5))
                    cap = int(self.cfg.get("retry_max_seconds", 300))
                delay = min(cap, base * (2 ** max(0, attempts - 1)))
                available = now + max(1, delay)
                cur = conn.execute(
                    "UPDATE ingress_events SET status='pending', lease_owner='',"
                    " lease_expires_at=NULL, claimed_at=NULL, dispatch_started=0,"
                    " dispatch_started_at=NULL, available_at=?, terminal_reason='',"
                    " last_error=?, updated_at=?"
                    " WHERE profile_id=? AND queue_id=? AND status='leased'"
                    " AND lease_owner=? AND fencing_token=?",
                    (
                        available,
                        safe_error,
                        now,
                        self.profile_id,
                        qid,
                        row["lease_owner"],
                        int(row["fencing_token"]),
                    ),
                )
                if cur.rowcount != 1:
                    return False
                self._kv_incr_tx(conn, "ingress:stat:retries", now)
                self._audit_insert_tx(
                    conn,
                    now=now,
                    action="retry",
                    source=row.get("source", ""),
                    queue_id=qid,
                    event_uuid=row.get("event_uuid", ""),
                    event_type=row.get("event_type", ""),
                    tweet_id=row.get("tweet_id", ""),
                    reason_code="retry_scheduled",
                    detail=safe_error or "retryable pre-dispatch failure",
                )
                return True
            terminal_reason = _safe_reason(
                reason
                or ("max_attempts_exhausted" if attempts >= max_attempts else "failed"),
                "failed",
            )
            cur = conn.execute(
                "UPDATE ingress_events SET status='dead_letter',"
                " terminal_reason=?, last_error=?, completed_at=?, updated_at=?"
                " WHERE profile_id=? AND queue_id=? AND status='leased'"
                " AND lease_owner=? AND fencing_token=?",
                (
                    terminal_reason,
                    safe_error,
                    now,
                    now,
                    self.profile_id,
                    qid,
                    row["lease_owner"],
                    int(row["fencing_token"]),
                ),
            )
            if cur.rowcount != 1:
                return False
            self._audit_insert_tx(
                conn,
                now=now,
                action="dead_letter",
                source=row.get("source", ""),
                queue_id=qid,
                event_uuid=row.get("event_uuid", ""),
                event_type=row.get("event_type", ""),
                tweet_id=row.get("tweet_id", ""),
                reason_code=terminal_reason,
                detail=safe_error or "terminal pre-dispatch failure",
            )
            self._kv_set_tx(conn, "ingress:stat:last_completion", now, now)
            return True

    def recover_expired(self, now=None) -> dict:
        stamp = self._now() if now is None else _utc_ts(now)
        reclaimed = 0
        dead = 0
        with self._transaction() as conn:
            rows = conn.execute(
                "SELECT * FROM ingress_events WHERE profile_id=? AND status='leased'"
                " AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?",
                (self.profile_id, stamp),
            ).fetchall()
            for row in rows:
                if int(row["dispatch_started"] or 0):
                    if self._record_post_dispatch_unknown_tx(conn, row, stamp):
                        dead += 1
                    continue
                attempts = int(row["attempts"] or 0)
                max_attempts = max(1, int(row["max_attempts"] or 1))
                if attempts >= max_attempts:
                    if self._dead_letter_expired_pre_dispatch_tx(conn, row, stamp):
                        dead += 1
                    continue
                self._release_pre_dispatch_claim_tx(conn, row, stamp)
                cur = conn.execute(
                    "UPDATE ingress_events SET status='pending', lease_owner='',"
                    " lease_expires_at=NULL, claimed_at=NULL, available_at=?,"
                    " updated_at=? WHERE profile_id=? AND queue_id=?"
                    " AND status='leased' AND dispatch_started=0",
                    (
                        stamp,
                        stamp,
                        self.profile_id,
                        int(row["queue_id"]),
                    ),
                )
                reclaimed += int(cur.rowcount or 0)
            return {"status": "ok", "reclaimed": reclaimed, "dead_letter": dead}

    def prune(self) -> dict:
        now = self._now()
        try:
            cfg = xbot_settings.PluginConfig(
                settings=self.settings, profile_home=self.profile_home
            ).ingress_cfg()
        except Exception:  # noqa: BLE001
            cfg = dict(self.cfg)
        retention = int(cfg.get("retention_seconds", 7 * 86400))
        dead_retention = int(
            cfg.get("dead_letter_retention_seconds", 30 * 86400)
        )
        max_rows = int(cfg.get("retention_max_rows", 1000))
        audit_max = int(cfg.get("audit_max", 5000))
        with self._transaction() as conn:
            cur = conn.execute(
                "DELETE FROM ingress_events WHERE profile_id=? AND status IN ('completed','skipped')"
                " AND completed_at IS NOT NULL AND completed_at <= ?",
                (self.profile_id, now - retention),
            )
            completed_pruned = int(cur.rowcount or 0)
            cur = conn.execute(
                "DELETE FROM ingress_events WHERE profile_id=? AND status='dead_letter'"
                " AND completed_at IS NOT NULL AND completed_at <= ?",
                (self.profile_id, now - dead_retention),
            )
            dead_pruned = int(cur.rowcount or 0)
            # Bound terminal rows regardless of age, never pending/leased.
            terminal = conn.execute(
                "SELECT queue_id FROM ingress_events WHERE profile_id=?"
                " AND status IN ('completed','skipped','dead_letter')"
                " ORDER BY COALESCE(completed_at, updated_at) DESC, queue_id DESC",
                (self.profile_id,),
            ).fetchall()
            overflow_ids = [int(r["queue_id"]) for r in terminal[max_rows:]]
            if overflow_ids:
                placeholders = ",".join("?" for _ in overflow_ids)
                conn.execute(
                    f"DELETE FROM ingress_events WHERE profile_id=?"
                    f" AND status IN ('completed','skipped','dead_letter')"
                    f" AND queue_id IN ({placeholders})",
                    (self.profile_id, *overflow_ids),
                )
            conn.execute(
                "DELETE FROM ingress_audit WHERE profile_id=? AND audit_id NOT IN ("
                "SELECT audit_id FROM ingress_audit WHERE profile_id=?"
                " ORDER BY audit_id DESC LIMIT ?)",
                (self.profile_id, self.profile_id, audit_max),
            )
            # Bound dedupe aliases/tombstones by explicit key ordering (portable;
            # no SQLite-only hidden row identifier). Keep well beyond terminal retention.
            dedupe_limit = max(5000, max_rows * 5)
            dedupe_rows = conn.execute(
                "SELECT kind, value FROM ingress_dedupe WHERE profile_id=?"
                " ORDER BY created_at DESC, kind DESC, value DESC",
                (self.profile_id,),
            ).fetchall()
            for row in dedupe_rows[dedupe_limit:]:
                conn.execute(
                    "DELETE FROM ingress_dedupe"
                    " WHERE profile_id=? AND kind=? AND value=?",
                    (self.profile_id, str(row["kind"]), str(row["value"])),
                )
            return {
                "status": "ok",
                "completed_pruned": completed_pruned,
                "dead_letter_pruned": dead_pruned,
                "overflow_pruned": len(overflow_ids),
            }

    def metrics(self) -> dict:
        now = self._now()
        with self._read() as conn:
            counts = {
                "pending": 0,
                "leased": 0,
                "dispatching": 0,
                "completed": 0,
                "skipped": 0,
                "dead_letter": 0,
                "pending_count": 0,
                "leased_count": 0,
                "dead_letter_count": 0,
            }
            for row in conn.execute(
                "SELECT status, COUNT(*) AS n FROM ingress_events"
                " WHERE profile_id=? GROUP BY status",
                (self.profile_id,),
            ).fetchall():
                status = str(row["status"])
                n = int(row["n"])
                if status == "pending":
                    counts["pending"] = n
                    counts["pending_count"] = n
                elif status == "leased":
                    counts["leased"] = n
                    counts["leased_count"] = n
                elif status in counts:
                    counts[status] = n
                    if status == "dead_letter":
                        counts["dead_letter_count"] = n
            row = conn.execute(
                "SELECT COUNT(*) AS n FROM ingress_events WHERE profile_id=?"
                " AND status='leased' AND dispatch_started=1",
                (self.profile_id,),
            ).fetchone()
            counts["dispatching"] = int(row["n"] if row is not None else 0)
            row = conn.execute(
                "SELECT MIN(created_at) AS m FROM ingress_events"
                " WHERE profile_id=? AND status IN ('pending','leased')",
                (self.profile_id,),
            ).fetchone()
            oldest = row["m"] if row is not None else None
            queue_lag = max(0, now - int(oldest)) if oldest is not None else 0
            row = conn.execute(
                "SELECT MIN(available_at) AS m FROM ingress_events"
                " WHERE profile_id=? AND status='pending'",
                (self.profile_id,),
            ).fetchone()
            pending_oldest = row["m"] if row is not None else None
            pending_lag = (
                max(0, now - int(pending_oldest))
                if pending_oldest is not None
                else 0
            )
            row = conn.execute(
                "SELECT MIN(claimed_at) AS m FROM ingress_events"
                " WHERE profile_id=? AND status='leased' AND claimed_at IS NOT NULL",
                (self.profile_id,),
            ).fetchone()
            claim_oldest = row["m"] if row is not None else None
            claim_age = max(0, now - int(claim_oldest)) if claim_oldest is not None else 0
            duplicates = self._stat_int(conn, "ingress:stat:duplicates")
            rejects = self._stat_int(conn, "ingress:stat:rejects")
            retries = self._stat_int(conn, "ingress:stat:retries")
            stale_lease = self._stat_int(conn, "ingress:stat:stale_lease")
            queue_full = self._stat_int(conn, "ingress:stat:queue_full")
            errors = self._stat_int(conn, "ingress:stat:errors")
            last_enqueue = self._stat_int(conn, "ingress:stat:last_enqueue", 0)
            last_completion = self._stat_int(
                conn, "ingress:stat:last_completion", 0
            )
            if last_enqueue <= 0:
                row = conn.execute(
                    "SELECT MAX(created_at) AS m FROM ingress_events WHERE profile_id=?",
                    (self.profile_id,),
                ).fetchone()
                last_enqueue = int(row["m"] or 0) if row is not None else 0
        out = dict(counts)
        out.update(
            {
                "queue_lag": float(queue_lag),
                "queue_lag_seconds": float(queue_lag),
                "pending_lag": float(pending_lag),
                "pending_lag_seconds": float(pending_lag),
                "claim_age": float(claim_age),
                "claim_age_seconds": float(claim_age),
                "duplicates": duplicates,
                "duplicate": duplicates,
                "rejects": rejects,
                "rejected": rejects,
                "retries": retries,
                "retry_count": retries,
                "retries_total": retries,
                "stale_lease": stale_lease,
                "stale_leases": stale_lease,
                "stale_lease_rejects": stale_lease,
                "queue_full": queue_full,
                "overflow": queue_full,
                "queue_full_errors": queue_full,
                "errors": errors,
                "error_count": errors,
                "last_enqueue": last_enqueue,
                "last_enqueue_at": last_enqueue,
                "last_enqueue_ts": last_enqueue,
                "last_completion": last_completion,
                "last_completion_at": last_completion,
                "ts": now,
            }
        )
        return out


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        prog="xbot_ingress.py",
        description="Inspect or prune the profile durable ingress queue.",
    )
    parser.add_argument("--profile-home", default=None)
    parser.add_argument("--state-dir", default=None)
    parser.add_argument("command", choices=("metrics", "prune"))
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    try:
        if args.state_dir:
            # Open the explicit store directly; never open/migrate the default profile first.
            store = open_store(
                profile_home=args.profile_home, state_dir=args.state_dir
            )
            queue = IngressQueue(profile_home=args.profile_home, store=store)
        else:
            queue = IngressQueue(profile_home=args.profile_home)
    except (StoreError, OSError, sqlite3.Error) as exc:
        print(
            json.dumps({"ok": False, "error": xbot_approval.safe_error(exc)}),
            file=sys.stderr,
        )
        return 1
    out = queue.metrics() if args.command == "metrics" else queue.prune()
    print(json.dumps(out, indent=2, sort_keys=True, default=str))
    return 0


def enqueue_activity_event(
    event,
    *,
    source,
    profile_home=None,
    queue_timeout_ms=1000,
    now=None,
    audit=None,
) -> dict:
    """Shared #33 webhook helper: enqueue an Activity event before returning 200.

    Optional ``audit(queue, conn, result, meta)`` runs inside the same
    ``BEGIN IMMEDIATE`` ingress transaction for success/duplicate results, so the
    request audit commits atomically or the whole transaction rolls back.
    Raises ``QueueFullError`` when retention/pending capacity is exhausted,
    ``QueueUnavailableError``/``StoreError`` on store/schema/lock failures, and
    propagates validation rejections only as a non-enqueued result.
    """
    timeout_ms = _clamp_queue_timeout(
        1000 if queue_timeout_ms is None else queue_timeout_ms
    )
    try:
        queue = IngressQueue(
            profile_home=profile_home,
            now=now,
            queue_timeout_ms=timeout_ms,
        )
    except QueueUnavailableError:
        raise
    except StoreError as exc:
        raise QueueUnavailableError("ingress store unavailable") from exc
    except (OSError, sqlite3.Error) as exc:
        raise QueueUnavailableError("ingress store unavailable") from exc
    try:
        return queue.enqueue(event, source=source, audit=audit)
    except (QueueFullError, QueueUnavailableError):
        raise
    except StoreError as exc:
        raise QueueUnavailableError("ingress store unavailable") from exc
    except (OSError, sqlite3.Error) as exc:
        raise QueueUnavailableError("ingress store unavailable") from exc


if __name__ == "__main__":
    raise SystemExit(main())
