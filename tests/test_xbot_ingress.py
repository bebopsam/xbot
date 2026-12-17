"""Fail-first contract tests for the durable event ingress queue (issue #29).

These tests exercise the public ``xbot_ingress`` contract from issue #29's
Phase 1 solution comment over the profile-scoped ``xbot_store`` ledger
(``<state_dir>/xbot.sqlite3``). They are entirely offline: temporary profile
directories, an injected integer clock, and no X/media/LLM/network calls.
Imports of modules still being implemented fail with a clear fail-first error.
"""
from __future__ import annotations

import calendar
import contextlib
import dataclasses
import inspect
import json
import os
import sqlite3
import sys
import tempfile
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_events  # noqa: E402
import xbot_settings  # noqa: E402

try:
    import xbot_ingress  # noqa: E402
except Exception as exc:  # pragma: no cover - fail-first before xbot_ingress lands
    xbot_ingress = None
    _INGRESS_IMPORT_ERROR = exc
else:
    _INGRESS_IMPORT_ERROR = None

try:
    import xbot_store  # noqa: E402
except Exception as exc:  # pragma: no cover - fail-first before xbot_store lands
    xbot_store = None
    _STORE_IMPORT_ERROR = exc
else:
    _STORE_IMPORT_ERROR = None

try:
    import xbot_admission  # noqa: E402
except Exception as exc:  # pragma: no cover - fail-first before xbot_admission lands
    xbot_admission = None
    _ADMISSION_IMPORT_ERROR = exc
else:
    _ADMISSION_IMPORT_ERROR = None


T0 = calendar.timegm((2026, 12, 15, 12, 0, 0))
ACTIONABLE = "post.mention.create"

INGRESS_EVENT_COLUMNS = {
    "profile_id",
    "queue_id",
    "event_uuid",
    "event_type",
    "tweet_id",
    "author_id",
    "author_username",
    "conversation_id",
    "action_key",
    "source",
    "payload_kind",
    "payload_json",
    "payload_bytes",
    "payload_sha256",
    "schema_version",
    "status",
    "attempts",
    "max_attempts",
    "available_at",
    "lease_owner",
    "fencing_token",
    "claimed_at",
    "lease_expires_at",
    "dispatch_started",
    "dispatch_started_at",
    "completed_at",
    "terminal_reason",
    "last_error",
    "created_at",
    "updated_at",
}
INGRESS_AUDIT_COLUMNS = {
    "profile_id",
    "audit_id",
    "ts",
    "action",
    "source",
    "queue_id",
    "event_uuid",
    "event_type",
    "tweet_id",
    "reason_code",
    "detail",
    "payload_bytes",
}
TERMINAL_STATUSES = {"completed", "skipped", "dead_letter"}


def _base_env(profile_home: str, state_dir: str, **overrides) -> dict:
    env = {
        "HERMES_HOME": profile_home,
        "XBOT_STATE_DIR": state_dir,
        "XBOT_ALLOWLIST": "alice",
        "XBOT_DRY_RUN": "0",
        "XBOT_USER_ID": "999",
        "XBOT_BOT_USERNAME": "testbot",
        "XBOT_INGRESS_MAX_PAYLOAD_BYTES": "262144",
        "XBOT_INGRESS_MAX_ATTEMPTS": "5",
        "XBOT_INGRESS_CLAIM_LEASE_SECONDS": "120",
    }
    env.update({key: str(value) for key, value in overrides.items()})
    return env


def _activity_event(
    event_uuid: str,
    tweet_id: str,
    *,
    author_id: str = "42",
    author_username: str = "alice",
    text: str = "hello @testbot",
    event_type: str = ACTIONABLE,
    conversation_id: str | None = None,
    padding: str = "",
) -> dict:
    payload = {
        "id": str(tweet_id),
        "author_id": str(author_id),
        "text": text,
        "conversation_id": str(conversation_id or tweet_id),
    }
    if padding:
        payload["x_padding"] = padding
    return {
        "data": {
            "event_type": event_type,
            "event_uuid": str(event_uuid),
            "payload": payload,
            "includes": {
                "users": [
                    {"id": str(author_id), "username": str(author_username)}
                ],
                "tweets": [],
                "media": [],
            },
        }
    }


def _poll_page(mentions, users=None) -> dict:
    return {
        "data": mentions,
        "includes": {
            "users": users
            if users is not None
            else [{"id": "42", "username": "alice"}],
            "tweets": [],
            "media": [],
        },
    }


def _poll_mention(tweet_id, *, author_id="42", text="hello @testbot") -> dict:
    return {
        "id": str(tweet_id),
        "author_id": str(author_id),
        "text": text,
        "conversation_id": str(tweet_id),
    }


def _as_dict(obj):
    if obj is None:
        return None
    if isinstance(obj, dict):
        return dict(obj)
    if hasattr(obj, "keys") and hasattr(obj, "__getitem__"):
        try:
            return {key: obj[key] for key in obj.keys()}
        except Exception:
            pass
    if dataclasses.is_dataclass(obj):
        try:
            return dataclasses.asdict(obj)
        except Exception:
            pass
    if hasattr(obj, "to_dict") and callable(obj.to_dict):
        return dict(obj.to_dict())
    out = {}
    for name in INGRESS_EVENT_COLUMNS | {"ok", "queue_id", "reason"}:
        if hasattr(obj, name):
            out[name] = getattr(obj, name)
    if out:
        return out
    try:
        return dict(vars(obj))
    except Exception:
        return {}


def _field(row, *names, default=None):
    data = _as_dict(row)
    if data is None:
        return default
    for name in names:
        if name in data and data[name] is not None:
            return data[name]
    return default


def _make_fence(lease):
    """Build the lease-fence value a stream enqueue should validate."""
    cls = getattr(xbot_ingress, "LeaseFence", None)
    if cls is not None:
        for builder in (
            lambda: cls(
                lease_name=lease.lease_name,
                owner=lease.owner,
                fencing_token=lease.fencing_token,
            ),
            lambda: cls(lease.lease_name, lease.owner, lease.fencing_token),
        ):
            try:
                return builder()
            except Exception:
                continue
    return lease


def _enqueue_stream(q, event, lease):
    """Call enqueue for the stream source with a lease fence."""
    fn = q.enqueue
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        params = {}
    fence = _make_fence(lease)
    for name in (
        "lease_fence",
        "fence",
        "lease",
        "stream_lease",
        "leader_fence",
    ):
        if name in params:
            return fn(event, source="stream", **{name: fence})
    if any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()):
        return fn(event, source="stream", lease_fence=fence)
    return fn(event, source="stream")


def _invoke_lifecycle(q, method, claim, **values):
    """Invoke a claim-CAS lifecycle method with canonical field names."""
    fn = getattr(q, method)
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        params = {}
    data = {
        "queue_id": _field(claim, "queue_id", "id"),
        "owner": _field(claim, "lease_owner", "owner"),
        "fencing_token": _field(claim, "fencing_token", "fence", "token"),
    }
    data.update(values)
    aliases = {
        "queue_id": ("id", "claim_id"),
        "owner": ("lease_owner",),
        "fencing_token": ("fence", "token"),
        "lease_seconds": ("ttl", "ttl_seconds"),
        "reason": ("reason_code", "terminal_reason"),
        "error": ("last_error", "error_detail"),
    }
    kwargs = {}
    for name, param in params.items():
        if param.kind in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.VAR_POSITIONAL,
            inspect.Parameter.VAR_KEYWORD,
        ):
            continue
        if name in data:
            kwargs[name] = data[name]
            continue
        for canonical, names in aliases.items():
            if name in names and canonical in data:
                kwargs[name] = data[canonical]
                break
    if not kwargs and params and method != "recover_expired":
        # Fall back to positional canonical call for simple implementations.
        return fn(
            data["queue_id"], data["owner"], data["fencing_token"]
        )
    return fn(**kwargs)


def _claim_next(q, owner, lease_seconds=120):
    fn = q.claim_next
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        params = {}
    kwargs = {}
    for name, param in params.items():
        if param.kind in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.VAR_POSITIONAL,
            inspect.Parameter.VAR_KEYWORD,
        ):
            continue
        if name in ("owner", "lease_owner"):
            kwargs[name] = owner
        elif name in ("lease_seconds", "ttl", "ttl_seconds"):
            kwargs[name] = lease_seconds
    if not kwargs:
        return fn(owner, lease_seconds=lease_seconds)
    return fn(**kwargs)


def _metric(metrics, *names):
    """Find a metric value by canonical name or a close alias."""
    if not isinstance(metrics, dict):
        raise AssertionError(f"metrics() must return a dict, got {type(metrics)!r}")
    for name in names:
        if name in metrics:
            return metrics[name]
    normalized = {
        str(key).strip().lower().replace("-", "_").replace(" ", "_"): value
        for key, value in metrics.items()
    }
    for name in names:
        key = name.strip().lower().replace("-", "_").replace(" ", "_")
        if key in normalized:
            return normalized[key]
    for name in names:
        key = name.strip().lower().replace("-", "_").replace(" ", "_")
        for candidate, value in normalized.items():
            if key in candidate:
                return value
    raise AssertionError(
        f"metric {names[0]!r} missing from metrics keys {sorted(metrics)}"
    )


class IngressTestBase(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = os.path.realpath(self._td.name)
        self.state_dir = os.path.join(self.td, "xbot")
        self.clock = [T0]
        self._env = mock.patch.dict(
            os.environ, _base_env(self.td, self.state_dir), clear=False
        )
        self._env.start()
        self.addCleanup(self._env.stop)
        self.addCleanup(self._td.cleanup)

    def _require_ingress(self):
        if xbot_ingress is None:
            self.fail(
                "xbot_ingress.py is not implemented yet (fail-first): "
                f"{_INGRESS_IMPORT_ERROR!r}"
            )
        if xbot_store is None:
            self.fail(
                "xbot_store.py is not implemented yet (fail-first): "
                f"{_STORE_IMPORT_ERROR!r}"
            )

    def _require_admission(self):
        self._require_ingress()
        if xbot_admission is None:
            self.fail(
                "xbot_admission.py is not implemented yet (fail-first): "
                f"{_ADMISSION_IMPORT_ERROR!r}"
            )

    def _queue(self, *, store=None, now=None):
        self._require_ingress()
        if now is None:
            clock_fn = lambda: self.clock[0]
        elif callable(now):
            clock_fn = now
        else:
            stamp = int(now)
            clock_fn = lambda: stamp
        kwargs = {"profile_home": self.td, "now": clock_fn}
        if store is not None:
            kwargs["store"] = store
        return xbot_ingress.IngressQueue(**kwargs)

    def _store(self):
        self._require_ingress()
        return xbot_store.open_store(
            profile_home=self.td, state_dir=self.state_dir, now=lambda: self.clock[0]
        )

    def _db_path(self):
        return os.path.join(self.state_dir, "xbot.sqlite3")

    def _connect(self):
        conn = sqlite3.connect(self._db_path())
        conn.row_factory = sqlite3.Row
        return conn

    def _tables(self):
        conn = self._connect()
        try:
            return {
                str(row[0])
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
        finally:
            conn.close()

    def _columns(self, table):
        conn = self._connect()
        try:
            return {
                str(row[1])
                for row in conn.execute(f"PRAGMA table_info({table})").fetchall()
            }
        finally:
            conn.close()

    def _event_rows(self):
        conn = self._connect()
        try:
            return [
                dict(row)
                for row in conn.execute(
                    "SELECT * FROM ingress_events ORDER BY queue_id"
                ).fetchall()
            ]
        finally:
            conn.close()

    def _event_row(self, queue_id):
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT * FROM ingress_events WHERE queue_id=?", (queue_id,)
            ).fetchone()
            return dict(row) if row is not None else None
        finally:
            conn.close()

    def _event_row_for_tweet(self, tweet_id):
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT * FROM ingress_events WHERE tweet_id=?", (str(tweet_id),)
            ).fetchone()
            return dict(row) if row is not None else None
        finally:
            conn.close()

    def _audit_rows(self):
        conn = self._connect()
        try:
            return [
                dict(row)
                for row in conn.execute(
                    "SELECT * FROM ingress_audit ORDER BY audit_id"
                ).fetchall()
            ]
        finally:
            conn.close()

    def _state_kv(self, key="ingress:mentions:since_id"):
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT value FROM state_kv WHERE key=?", (key,)
            ).fetchone()
            return str(row[0]) if row is not None else None
        finally:
            conn.close()

    def _all_db_text(self):
        conn = self._connect()
        try:
            names = [
                str(row[0])
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            ]
            blobs = []
            for name in names:
                for row in conn.execute(f"SELECT * FROM {name}").fetchall():
                    blobs.extend(str(value) for value in tuple(row))
            return "\n".join(blobs)
        finally:
            conn.close()

    def _lifecycle(self, q, method, claim, **values):
        return _invoke_lifecycle(q, method, claim, **values)

    def _leader_fence(self):
        store = self._store()
        name = xbot_ingress.stream_lease_name()
        with store.read() as conn:
            row = conn.execute(
                "SELECT owner, fencing_token, expires_at FROM leases"
                " WHERE profile_id=? AND lease_name=?",
                (store.profile_id, name),
            ).fetchone()
        if row is not None and int(row["expires_at"]) > self.clock[0]:
            return xbot_ingress.LeaseFence(
                name, str(row["owner"]), int(row["fencing_token"])
            )
        lease = store.acquire_lease(name, "test-leader", 10**9, now=self.clock[0])
        if lease is None:
            with store.read() as conn:
                row = conn.execute(
                    "SELECT owner, fencing_token FROM leases"
                    " WHERE profile_id=? AND lease_name=?",
                    (store.profile_id, name),
                ).fetchone()
            return xbot_ingress.LeaseFence(
                name, str(row["owner"]), int(row["fencing_token"])
            )
        return xbot_ingress.LeaseFence(
            lease.lease_name, lease.owner, lease.fencing_token
        )

    def _stream_enqueue(self, q, event):
        store = self._store()
        name = xbot_ingress.stream_lease_name()
        now = self.clock[0]
        lease = store.acquire_lease(name, "test-leader", 10**9, now=now)
        if lease is None:
            return q.enqueue(
                event, source="stream", lease_fence=self._leader_fence()
            )
        try:
            return q.enqueue(
                event,
                source="stream",
                lease_fence=xbot_ingress.LeaseFence(
                    lease.lease_name, lease.owner, lease.fencing_token
                ),
            )
        finally:
            store.release_lease(name, lease.owner, lease.fencing_token, now=now)


class SchemaAndApiTest(IngressTestBase):
    def test_queue_uses_store_db_with_ingress_tables_columns_and_unique_indexes(self):
        self._require_ingress()
        self.assertIsInstance(xbot_ingress.IngressQueue, type)
        for name in (
            "enqueue_activity_event",
            "QueueFullError",
            "QueueUnavailableError",
            "StoreError",
        ):
            self.assertTrue(
                hasattr(xbot_ingress, name),
                f"xbot_ingress must expose {name}",
            )
        q = self._queue()
        for method in (
            "enqueue",
            "ingest_poll_page",
            "record_reject",
            "claim_next",
            "renew",
            "mark_dispatch_started",
            "complete",
            "skip",
            "fail",
            "recover_expired",
            "prune",
            "metrics",
        ):
            self.assertTrue(callable(getattr(q, method, None)), method)

        tables = self._tables()
        self.assertIn("ingress_events", tables)
        self.assertIn("ingress_audit", tables)
        self.assertTrue(
            INGRESS_EVENT_COLUMNS.issubset(self._columns("ingress_events")),
            INGRESS_EVENT_COLUMNS - self._columns("ingress_events"),
        )
        self.assertTrue(
            INGRESS_AUDIT_COLUMNS.issubset(self._columns("ingress_audit")),
            INGRESS_AUDIT_COLUMNS - self._columns("ingress_audit"),
        )
        # No separate queue database.
        db_files = {
            name
            for name in os.listdir(self.state_dir)
            if name.endswith((".sqlite3", ".sqlite", ".db"))
        }
        self.assertEqual(db_files, {"xbot.sqlite3"})

        # Dedupe keys are enforced by unique indexes on profile-scoped columns.
        conn = self._connect()
        try:
            unique_sets = set()
            for idx in conn.execute("PRAGMA index_list(ingress_events)").fetchall():
                if not int(idx["unique"]):
                    continue
                cols = tuple(
                    str(info[2])
                    for info in conn.execute(
                        f"PRAGMA index_info({idx['name']})"
                    ).fetchall()
                )
                unique_sets.add(cols)
        finally:
            conn.close()
        for key in ("event_uuid", "tweet_id", "action_key"):
            self.assertTrue(
                any(key in cols for cols in unique_sets),
                f"unique index missing {key}: {unique_sets}",
            )

    def test_enqueue_persists_bounded_payload_hash_metadata(self):
        self._require_ingress()
        q = self._queue()
        event = _activity_event("evt-1", "1001")
        out = self._stream_enqueue(q, event)
        self.assertEqual(_field(out, "status"), "enqueued")
        queue_id = _field(out, "queue_id")
        self.assertIsNotNone(queue_id)
        row = self._event_row(queue_id)
        self.assertEqual(row["status"], "pending")
        self.assertEqual(row["event_type"], ACTIONABLE)
        self.assertEqual(row["event_uuid"], "evt-1")
        self.assertEqual(row["tweet_id"], "1001")
        self.assertEqual(row["author_id"], "42")
        self.assertEqual(row["author_username"], "alice")
        self.assertEqual(row["conversation_id"], "1001")
        self.assertEqual(row["source"], "stream")
        self.assertEqual(row["action_key"], "mention_reply:1001")
        self.assertEqual(row["attempts"], 0)
        self.assertGreaterEqual(int(row["max_attempts"]), 1)
        self.assertIsNotNone(row["payload_json"])
        payload_bytes = int(row["payload_bytes"])
        self.assertGreater(payload_bytes, 0)
        self.assertLessEqual(payload_bytes, 262144)
        self.assertEqual(len(str(row["payload_sha256"])), 64)
        self.assertEqual(row["dispatch_started"], 0)


class EnqueueValidationAndAuditTest(IngressTestBase):
    def _assert_rejected(self, q, bad_event, source="webhook"):
        before = len(self._event_rows())
        result = None
        exc = None
        try:
            result = q.enqueue(bad_event, source=source)
        except Exception as caught:
            exc = caught
        if exc is None:
            self.assertNotIn(
                _field(result, "status"),
                ("enqueued", "duplicate"),
                f"invalid event was accepted: {bad_event!r}",
            )
            self.assertIsNone(_field(result, "queue_id"))
        self.assertEqual(len(self._event_rows()), before)

    def test_invalid_envelopes_and_unsupported_types_rejected_before_storage(self):
        self._require_ingress()
        q = self._queue()
        for bad in (None, [], "not-an-object", 123, {"data": "wrong"}):
            with self.subTest(bad=repr(bad)[:40]):
                self._assert_rejected(q, bad)
        missing_type = _activity_event("e-missing", "1001")
        missing_type["data"].pop("event_type")
        self._assert_rejected(q, missing_type)
        unsupported = _activity_event(
            "e-unsupported", "1002", event_type="post.like.create"
        )
        self._assert_rejected(q, unsupported)
        missing_id = _activity_event("e-noid", "1003")
        missing_id["data"]["payload"].pop("id")
        self._assert_rejected(q, missing_id)
        for bad_id in ("abc", "", "12 34", "-5", "9" * 100):
            with self.subTest(tweet_id=bad_id[:20]):
                self._assert_rejected(q, _activity_event("e-badid", bad_id))
        self.assertEqual(self._event_rows(), [])

    def test_oversized_and_overlong_payloads_rejected_and_hard_capped(self):
        self._require_ingress()
        with mock.patch.dict(
            os.environ, {"XBOT_INGRESS_MAX_PAYLOAD_BYTES": "1024"}, clear=False
        ):
            q = self._queue()
            small = _activity_event("e-small", "1101")
            self.assertEqual(_field(self._stream_enqueue(q, small), "status"), "enqueued")
            big = _activity_event("e-big", "1102", text="x" * 4096)
            self._assert_rejected(q, big)
            self.assertIsNone(self._event_row_for_tweet("1102"))
            long_uuid = _activity_event("u" * 1000, "1103")
            self._assert_rejected(q, long_uuid)

        # Even an over-large configured cap is clamped to the 1 MiB hard cap.
        with mock.patch.dict(
            os.environ, {"XBOT_INGRESS_MAX_PAYLOAD_BYTES": "99999999"}, clear=False
        ):
            q = self._queue()
            huge = _activity_event("e-huge", "1104", padding="p" * (1_048_576 + 4096))
            self._assert_rejected(q, huge)

    def test_reject_audit_is_bounded_redacted_and_has_no_raw_payload_text(self):
        self._require_ingress()
        q = self._queue()
        marker = "SUPER_SECRET_TOKEN_MARKER_123456789"
        raw_text_marker = "RAW_TWEET_TEXT_MARKER_987654321"
        queue_id = _field(
            self._stream_enqueue(
                q, _activity_event("e-ok", "1201", text=raw_text_marker)
            ),
            "queue_id",
        )
        self._lifecycle(q, "skip", self._event_row(queue_id), reason="dry_run")
        q.record_reject(
            source="webhook",
            reason_code="invalid_json",
            event_uuid="e-bad",
            event_type="post.mention.create",
            tweet_id="1202",
            detail=(
                f"Authorization: Bearer {marker} token={marker} "
                + ("z" * 5000)
            ),
            payload_bytes=123456789,
        )
        audits = self._audit_rows()
        self.assertGreaterEqual(len(audits), 2)
        blob = self._all_db_text()
        self.assertNotIn(marker, blob)
        self.assertNotIn(raw_text_marker, " ".join(
            str(row.get("detail") or "") + " " + str(row.get("reason_code") or "")
            for row in audits
        ))
        for row in audits:
            self.assertLessEqual(
                len(str(row.get("detail") or "")),
                xbot_ingress.MAX_AUDIT_DETAIL_CHARS,
            )
            self.assertGreaterEqual(int(row.get("payload_bytes") or 0), 0)
        skip_rows = [
            row
            for row in audits
            if str(row.get("reason_code") or "") == "dry_run"
            or str(row.get("action") or "") in ("skip", "skipped")
        ]
        self.assertTrue(skip_rows, audits)
        reject_rows = [
            row
            for row in audits
            if str(row.get("reason_code") or "") == "invalid_json"
        ]
        self.assertTrue(reject_rows, audits)
        self.assertIn(reject_rows[-1]["queue_id"], ("", None))

    def test_lone_surrogate_payload_is_rejected_and_audited(self):
        self._require_ingress()
        q = self._queue()
        bad = _activity_event("e-surrogate", "1105", text="bad \ud800 text")
        result = q.enqueue(bad, source="webhook")
        self.assertEqual(_field(result, "status"), "rejected")
        self.assertEqual(_field(result, "reason"), "invalid_unicode")
        self.assertIsNone(_field(result, "queue_id"))
        self.assertEqual(self._event_rows(), [])
        audits = self._audit_rows()
        self.assertTrue(
            any(
                str(row.get("action") or "") == "reject"
                and str(row.get("reason_code") or "") == "invalid_unicode"
                for row in audits
            ),
            audits,
        )
        # The webhook helper returns the bounded rejection instead of raising.
        via_helper = xbot_ingress.enqueue_activity_event(
            _activity_event("e-surrogate-helper", "1106", text="bad \ud800 text"),
            source="webhook",
            profile_home=self.td,
            queue_timeout_ms=1000,
            now=self.clock[0],
        )
        self.assertEqual(_field(via_helper, "status"), "rejected")
        self.assertEqual(_field(via_helper, "reason"), "invalid_unicode")

    def test_poll_lone_surrogate_mention_rejected_and_valid_mention_continues(self):
        self._require_ingress()
        q = self._queue()
        page = _poll_page(
            [
                _poll_mention("1107", text="bad \ud800 text"),
                _poll_mention("1108"),
            ]
        )
        out = q.ingest_poll_page(page, source="poll")
        self.assertEqual(out["enqueued"], 1)
        self.assertEqual(out["rejected"], 1)
        rows = self._event_rows()
        self.assertEqual([str(row["tweet_id"]) for row in rows], ["1108"])
        audits = self._audit_rows()
        self.assertTrue(
            any(
                str(row.get("reason_code") or "") == "invalid_unicode"
                for row in audits
            ),
            audits,
        )
        self.assertEqual(self._state_kv(), "1108")

    def test_poll_malformed_mention_is_audited_and_skipped_without_wedging(self):
        self._require_ingress()
        q = self._queue()
        page = _poll_page(
            [
                {"id": "not-a-tweet", "author_id": "42", "text": "bad"},
                _poll_mention("1301"),
                _poll_mention("1302"),
            ]
        )
        q.ingest_poll_page(page, source="poll")
        rows = self._event_rows()
        ids = {row["tweet_id"] for row in rows}
        self.assertIn("1301", ids)
        self.assertIn("1302", ids)
        self.assertNotIn("not-a-tweet", ids)
        self.assertEqual(self._state_kv(), "1302")
        audits = self._audit_rows()
        self.assertTrue(
            any(
                str(row.get("reason_code") or "") and
                str(row.get("source") or "") in ("poll", "")
                for row in audits
            ),
            audits,
        )
        self.assertNotIn("bad", " ".join(str(r.get("detail") or "") for r in audits))

    def test_malformed_note_tweet_is_rejected_on_activity_and_poll(self):
        self._require_ingress()
        event = _activity_event("evt-note-bad", "1303")
        event["data"]["payload"]["note_tweet"] = {"text": []}
        out = xbot_ingress.enqueue_activity_event(
            event,
            source="stream",
            profile_home=self.td,
            queue_timeout_ms=1000,
            now=self.clock[0],
        )
        self.assertEqual(_field(out, "status"), "rejected")
        self.assertEqual(_field(out, "reason"), "malformed_payload")
        self.assertEqual(self._event_rows(), [])

        q = self._queue()
        page = _poll_page(
            [
                {**_poll_mention("1304"), "note_tweet": []},
                _poll_mention("1305"),
            ]
        )
        out = q.ingest_poll_page(page, source="poll")
        self.assertEqual(out["enqueued"], 1)
        self.assertEqual(out["rejected"], 1)
        self.assertEqual(
            [str(row["tweet_id"]) for row in self._event_rows()], ["1305"]
        )


class DedupeAndConvergenceTest(IngressTestBase):
    def test_duplicate_keys_collapse_across_stream_poll_and_webhook_orders(self):
        self._require_ingress()
        q = self._queue()

        # Arrival order 1: stream -> poll -> webhook.
        ev_a = _activity_event("evt-a", "2001")
        first = self._stream_enqueue(q, ev_a)
        self.assertEqual(_field(first, "status"), "enqueued")
        qid_a = _field(first, "queue_id")
        q.ingest_poll_page(_poll_page([_poll_mention("2001")]), source="poll")
        via_helper = xbot_ingress.enqueue_activity_event(
            ev_a,
            source="webhook",
            profile_home=self.td,
            queue_timeout_ms=1000,
            now=self.clock[0],
        )
        self.assertEqual(_field(via_helper, "status"), "duplicate")
        self.assertEqual(_field(via_helper, "queue_id"), qid_a)
        self.assertEqual(len([r for r in self._event_rows() if r["tweet_id"] == "2001"]), 1)

        # Arrival order 2: webhook -> stream -> poll.
        ev_b = _activity_event("evt-b", "2002")
        first_b = xbot_ingress.enqueue_activity_event(
            ev_b,
            source="webhook",
            profile_home=self.td,
            queue_timeout_ms=1000,
            now=self.clock[0],
        )
        self.assertEqual(_field(first_b, "status"), "enqueued")
        qid_b = _field(first_b, "queue_id")
        dup_stream_b = self._stream_enqueue(
            q, _activity_event("evt-b2", "2002")
        )
        self.assertEqual(_field(dup_stream_b, "status"), "duplicate")
        self.assertEqual(_field(dup_stream_b, "queue_id"), qid_b)
        q.ingest_poll_page(_poll_page([_poll_mention("2002")]), source="poll")
        self.assertEqual(len([r for r in self._event_rows() if r["tweet_id"] == "2002"]), 1)

        # Arrival order 3: poll -> stream/webhook; same event UUID with a new tweet id.
        q.ingest_poll_page(_poll_page([_poll_mention("2003")]), source="poll")
        row_2003 = self._event_row_for_tweet("2003")
        self.assertIsNotNone(row_2003)
        dup_poll_stream = self._stream_enqueue(
            q, _activity_event("evt-c", "2003")
        )
        self.assertEqual(_field(dup_poll_stream, "status"), "duplicate")
        self.assertEqual(_field(dup_poll_stream, "queue_id"), row_2003["queue_id"])
        dup_uuid = self._stream_enqueue(
            q, _activity_event("evt-c", "2004")
        )
        self.assertEqual(_field(dup_uuid, "status"), "duplicate")
        self.assertEqual(_field(dup_uuid, "queue_id"), row_2003["queue_id"])
        self.assertIsNone(self._event_row_for_tweet("2004"))

    def test_distinct_tweets_have_distinct_action_keys_and_one_claim(self):
        self._require_ingress()
        q = self._queue()
        first = self._stream_enqueue(q, _activity_event("evt-1", "2101"))
        second = self._stream_enqueue(q, _activity_event("evt-2", "2102"))
        self.assertNotEqual(_field(first, "queue_id"), _field(second, "queue_id"))
        self.assertEqual(len(self._event_rows()), 2)
        claimed = _claim_next(q, "worker-a")
        self.assertIsNotNone(claimed)
        self.assertEqual(self._event_rows()[0]["status"], "leased")

    def test_terminal_rows_are_not_resurrected_by_late_duplicates(self):
        self._require_ingress()
        q = self._queue()
        ev = _activity_event("evt-term", "2201")
        qid = _field(self._stream_enqueue(q, ev), "queue_id")
        claim = _claim_next(q, "worker-a")
        self._lifecycle(q, "mark_dispatch_started", claim)
        self._lifecycle(q, "complete", claim, reason="replied")
        before = self._event_row(qid)
        self.assertEqual(before["status"], "completed")
        self.assertEqual(before["attempts"], 1)

        dup_stream = self._stream_enqueue(q, _activity_event("evt-term", "2201"))
        self.assertEqual(_field(dup_stream, "status"), "duplicate")
        dup_helper = xbot_ingress.enqueue_activity_event(
            ev,
            source="webhook",
            profile_home=self.td,
            queue_timeout_ms=1000,
            now=self.clock[0],
        )
        self.assertEqual(_field(dup_helper, "status"), "duplicate")
        q.ingest_poll_page(_poll_page([_poll_mention("2201")]), source="poll")
        rows = self._event_rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(self._event_row(qid)["status"], "completed")
        self.assertEqual(self._event_row(qid)["attempts"], 1)
        self.assertIsNone(_claim_next(q, "worker-b"))


class BurstRestartAndStateMachineTest(IngressTestBase):
    def test_burst_over_100_while_worker_blocked_is_durable_and_resumes_after_restart(self):
        self._require_ingress()
        q = self._queue()
        # Worker claims one item and is blocked on its turn; >100 more arrive.
        first_event = _activity_event("burst-first", "3000")
        first_out = self._stream_enqueue(q, first_event)
        self.assertEqual(_field(first_out, "status"), "enqueued")
        blocked_claim = _claim_next(q, "worker-a", lease_seconds=3600)
        self.assertIsNotNone(blocked_claim)
        self._lifecycle(q, "mark_dispatch_started", blocked_claim)

        burst_count = 125
        for index in range(burst_count):
            tweet_id = str(3001 + index)
            event = _activity_event(f"burst-{index}", tweet_id)
            result = self._stream_enqueue(q, event)
            self.assertEqual(
                _field(result, "status"), "enqueued", f"dropped burst event {index}"
            )
        rows = self._event_rows()
        self.assertEqual(len(rows), burst_count + 1)
        self.assertEqual(sum(1 for r in rows if r["status"] == "pending"), burst_count)
        self.assertEqual(sum(1 for r in rows if r["status"] == "leased"), 1)
        self.assertEqual(sum(1 for r in rows if int(r["dispatch_started"])), 1)

        # Finish the blocked turn.
        self._lifecycle(q, "complete", blocked_claim, reason="replied")

        # Simulate gateway restart: a fresh queue object over the same store.
        q2 = self._queue()
        processed = []
        for _ in range(burst_count + 5):
            claim = _claim_next(q2, "worker-restarted", lease_seconds=120)
            if claim is None:
                break
            self._lifecycle(q2, "mark_dispatch_started", claim)
            self._lifecycle(q2, "complete", claim, reason="replied")
            processed.append(str(_field(claim, "queue_id")))
        self.assertEqual(len(processed), burst_count)
        self.assertEqual(len(set(processed)), burst_count)
        final_rows = self._event_rows()
        self.assertEqual(len(final_rows), burst_count + 1)
        self.assertEqual(
            sum(1 for r in final_rows if r["status"] == "completed"),
            burst_count + 1,
        )
        self.assertTrue(all(int(r["attempts"]) == 1 for r in final_rows))

    def test_claim_lease_fencing_cas_and_stale_owner_lifecycle_noops(self):
        self._require_ingress()
        with mock.patch.dict(
            os.environ, {"XBOT_INGRESS_CLAIM_LEASE_SECONDS": "30"}, clear=False
        ):
            q = self._queue()
            qid = _field(
                self._stream_enqueue(q, _activity_event("evt-lease", "4001")),
                "queue_id",
            )
            claim_a = _claim_next(q, "worker-a", lease_seconds=30)
            self.assertIsNotNone(claim_a)
            row_a = self._event_row(qid)
            self.assertEqual(row_a["status"], "leased")
            self.assertEqual(row_a["attempts"], 1)
            self.assertEqual(row_a["lease_owner"], "worker-a")
            self.assertGreaterEqual(int(row_a["fencing_token"]), 1)
            token_a = int(row_a["fencing_token"])
            self.assertEqual(int(row_a["lease_expires_at"]), T0 + 30)
            self.assertIsNone(_claim_next(q, "worker-b"))
            self.assertIsNone(_claim_next(q, "worker-a"))

            # Renew only with the current owner + fencing token; extends lease.
            renewed = self._lifecycle(
                q, "renew", row_a, lease_seconds=30
            )
            self.assertNotEqual(renewed, False, renewed)
            row_renewed = self._event_row(qid)
            self.assertEqual(int(row_renewed["lease_expires_at"]), T0 + 30)
            self.clock[0] = T0 + 10
            self._lifecycle(q, "renew", row_a, lease_seconds=30)
            self.assertEqual(int(self._event_row(qid)["lease_expires_at"]), T0 + 40)
            self.assertIsNone(_claim_next(q, "worker-b"))

            # Lease expires; worker-b reclaims before dispatch with higher fence.
            self.clock[0] = T0 + 40
            claim_b = _claim_next(q, "worker-b", lease_seconds=30)
            self.assertIsNotNone(claim_b)
            row_b = self._event_row(qid)
            self.assertEqual(row_b["lease_owner"], "worker-b")
            self.assertEqual(row_b["status"], "leased")
            self.assertEqual(row_b["attempts"], 2)
            token_b = int(row_b["fencing_token"])
            self.assertGreater(token_b, token_a)
            self.assertEqual(int(row_b["dispatch_started"]), 0)

            # Stale owner-a cannot renew/start/complete/skip/fail or alter state.
            for method, extra in (
                ("renew", {"lease_seconds": 30}),
                ("mark_dispatch_started", {}),
                ("complete", {"reason": "replied"}),
                ("skip", {"reason": "stale"}),
                ("fail", {"error": "stale", "retryable": False}),
            ):
                with self.subTest(method=method):
                    self._lifecycle(q, method, row_a, **extra)
                    current = self._event_row(qid)
                    self.assertEqual(current["lease_owner"], "worker-b")
                    self.assertEqual(current["status"], "leased")
                    self.assertEqual(int(current["fencing_token"]), token_b)
                    self.assertEqual(int(current["dispatch_started"]), 0)
                    self.assertEqual(current["terminal_reason"], "")

            # Current owner succeeds and terminal state is final.
            self._lifecycle(q, "mark_dispatch_started", row_b)
            self.assertEqual(int(self._event_row(qid)["dispatch_started"]), 1)
            self._lifecycle(q, "complete", row_b, reason="replied")
            final = self._event_row(qid)
            self.assertEqual(final["status"], "completed")
            self.assertEqual(final["terminal_reason"], "replied")
            self.assertNotEqual(final["completed_at"], None)
            self.assertIsNone(_claim_next(q, "worker-c"))

    def test_post_dispatch_crash_marks_terminal_unknown_and_never_replays(self):
        self._require_ingress()
        q = self._queue()
        qid = _field(
            self._stream_enqueue(q, _activity_event("evt-crash", "4101")),
            "queue_id",
        )
        claim = _claim_next(q, "worker-a", lease_seconds=30)
        self.assertIsNotNone(claim)
        self._lifecycle(q, "mark_dispatch_started", claim)
        started = self._event_row(qid)
        self.assertEqual(int(started["dispatch_started"]), 1)
        self.assertIsNotNone(started["dispatch_started_at"])

        # Lease expires after dispatch started: reconcile/recover must dead-letter
        # as dispatch_outcome_unknown and never allow another claim/replay.
        self.clock[0] = T0 + 31
        try:
            q.recover_expired()
        except TypeError:
            q.recover_expired(now=self.clock[0])
        recovered = self._event_row(qid)
        self.assertEqual(recovered["status"], "dead_letter")
        self.assertEqual(recovered["terminal_reason"], "dispatch_outcome_unknown")
        self.assertNotEqual(recovered["completed_at"], None)
        self.assertIsNone(_claim_next(q, "worker-b", lease_seconds=120))
        self.assertIsNone(_claim_next(q, "worker-a", lease_seconds=120))
        # Even after another clock jump it is never reclaimed.
        self.clock[0] = T0 + 10000
        try:
            q.recover_expired()
        except TypeError:
            q.recover_expired(now=self.clock[0])
        self.assertIsNone(_claim_next(q, "worker-b", lease_seconds=120))
        self.assertEqual(self._event_row(qid)["status"], "dead_letter")
        self.assertEqual(int(self._event_row(qid)["attempts"]), 1)

    def test_pre_dispatch_expiry_is_reclaimable_and_retryable_fail_backs_off(self):
        self._require_ingress()
        with mock.patch.dict(
            os.environ, {"XBOT_INGRESS_MAX_ATTEMPTS": "2"}, clear=False
        ):
            q = self._queue()
            qid = _field(
                self._stream_enqueue(q, _activity_event("evt-retry", "4201")),
                "queue_id",
            )
            claim1 = _claim_next(q, "worker-a", lease_seconds=30)
            self.assertIsNotNone(claim1)
            self.assertEqual(int(self._event_row(qid)["dispatch_started"]), 0)

            # Pre-dispatch retryable failure clears owner/lease with backoff.
            self._lifecycle(
                q, "fail", claim1, error="temporary store error", retryable=True
            )
            failed = self._event_row(qid)
            self.assertEqual(failed["status"], "pending")
            self.assertEqual(failed["lease_owner"], "")
            self.assertIn(failed["lease_expires_at"], (None, 0, ""))
            self.assertGreater(int(failed["available_at"]), T0)
            self.assertIsNone(_claim_next(q, "worker-b", lease_seconds=30))

            # After backoff, attempt 2 dead-letters at max_attempts=2.
            self.clock[0] = int(failed["available_at"])
            claim2 = _claim_next(q, "worker-b", lease_seconds=30)
            self.assertIsNotNone(claim2)
            self.assertEqual(self._event_row(qid)["attempts"], 2)
            self._lifecycle(
                q, "fail", claim2, error="still failing", retryable=True
            )
            dead = self._event_row(qid)
            self.assertEqual(dead["status"], "dead_letter")
            self.assertTrue(dead["terminal_reason"])
            self.assertIsNone(_claim_next(q, "worker-b", lease_seconds=30))

    def test_expired_pre_dispatch_lease_is_reclaimed_on_claim(self):
        self._require_ingress()
        q = self._queue()
        qid = _field(
            self._stream_enqueue(q, _activity_event("evt-reclaim", "4301")),
            "queue_id",
        )
        claim = _claim_next(q, "worker-a", lease_seconds=30)
        self.assertIsNotNone(claim)
        self.clock[0] = T0 + 31
        reclaimed = _claim_next(q, "worker-b", lease_seconds=30)
        self.assertIsNotNone(reclaimed)
        row = self._event_row(qid)
        self.assertEqual(row["status"], "leased")
        self.assertEqual(row["lease_owner"], "worker-b")
        self.assertEqual(row["attempts"], 2)
        self.assertEqual(int(row["dispatch_started"]), 0)
        self.assertGreater(int(row["fencing_token"]), int(claim["fencing_token"]))


class StreamLeaderAndEnqueueFenceTest(IngressTestBase):
    def test_stream_lease_default_is_300_seconds(self):
        with tempfile.TemporaryDirectory() as td:
            with mock.patch.dict(os.environ, {}, clear=False):
                os.environ.pop("XBOT_INGRESS_STREAM_LEASE_SECONDS", None)
                cfg = xbot_settings.PluginConfig(settings={}, profile_home=td)
                self.assertEqual(cfg.ingress_cfg()["stream_lease_seconds"], 300)

    def test_stream_leader_lease_single_owner_and_stale_enqueue_rejected(self):
        self._require_ingress()
        store = self._store()
        lease_name = "stream_leader:999"
        ttl = int(os.environ.get("XBOT_INGRESS_STREAM_LEASE_SECONDS", "300"))
        lease_a = store.acquire_lease(lease_name, "leader-a", ttl, now=T0)
        self.assertIsNotNone(lease_a)
        self.assertIsNone(store.acquire_lease(lease_name, "leader-b", ttl, now=T0 + 1))
        self.assertTrue(
            store.lease_valid(
                lease_name, lease_a.owner, lease_a.fencing_token, now=T0
            )
        )

        q = self._queue(store=store)
        ev_a = _activity_event("evt-leader-a", "5001")
        out_a = _enqueue_stream(q, ev_a, lease_a)
        self.assertEqual(_field(out_a, "status"), "enqueued")
        self.assertEqual(self._event_row_for_tweet("5001")["source"], "stream")

        # A stream enqueue without any lease fence is rejected and audited.
        no_fence_out = None
        no_fence_exc = None
        try:
            no_fence_out = q.enqueue(
                _activity_event("evt-no-fence", "5002"), source="stream"
            )
        except Exception as exc:
            no_fence_exc = exc
        if no_fence_exc is None:
            self.assertNotIn(
                _field(no_fence_out, "status"), ("enqueued", "duplicate")
            )
        self.assertIsNone(self._event_row_for_tweet("5002"))

        # Lease expires; a new leader acquires with a strictly greater fence.
        self.clock[0] = T0 + ttl + 1
        lease_b = store.acquire_lease(
            lease_name, "leader-b", ttl, now=self.clock[0]
        )
        self.assertIsNotNone(lease_b)
        self.assertGreater(lease_b.fencing_token, lease_a.fencing_token)
        self.assertFalse(
            store.lease_valid(
                lease_name, lease_a.owner, lease_a.fencing_token, now=self.clock[0]
            )
        )

        # Stale leader cannot enqueue; rejection is audited and no row lands.
        before_rows = len(self._event_rows())
        stale_out = None
        stale_exc = None
        try:
            stale_out = _enqueue_stream(
                q, _activity_event("evt-stale", "5003"), lease_a
            )
        except Exception as exc:  # stale lease reject may raise a typed error
            stale_exc = exc
        if stale_exc is None:
            status = _field(stale_out, "status")
            self.assertNotIn(status, ("enqueued", "duplicate"))
        self.assertEqual(len(self._event_rows()), before_rows)
        self.assertIsNone(self._event_row_for_tweet("5003"))

        # New leader can enqueue with its current fence.
        out_b = _enqueue_stream(
            q, _activity_event("evt-leader-b", "5004"), lease_b
        )
        self.assertEqual(_field(out_b, "status"), "enqueued")
        self.assertIsNotNone(self._event_row_for_tweet("5004"))

        audits = self._audit_rows()
        self.assertTrue(
            any(
                "stale" in (
                    str(row.get("reason_code") or "")
                    + str(row.get("detail") or "")
                    + str(row.get("action") or "")
                ).lower()
                for row in audits
            ),
            audits,
        )
        metrics = q.metrics()
        self.assertGreaterEqual(
            int(_metric(metrics, "stale_lease", "stale_leases", "stale_lease_rejects")),
            1,
        )


class PollCursorTest(IngressTestBase):
    def test_poll_cursor_advances_only_with_commit_and_converges_with_stream(self):
        self._require_ingress()
        q = self._queue()
        self.assertIsNone(self._state_kv())
        q.ingest_poll_page(
            _poll_page([_poll_mention("6001"), _poll_mention("6002")]),
            source="poll",
        )
        self.assertEqual(self._state_kv(), "6002")
        rows = self._event_rows()
        self.assertEqual({r["tweet_id"] for r in rows}, {"6001", "6002"})
        self.assertTrue(all(r["source"] == "poll" for r in rows))
        self.assertFalse(os.path.exists(os.path.join(self.td, "state.json")))

        # Same page again and a stream event for 6001 collapse to one row,
        # while a new mention advances the cursor.
        dup_stream = self._stream_enqueue(
            q, _activity_event("evt-6001", "6001")
        )
        self.assertEqual(_field(dup_stream, "status"), "duplicate")
        q.ingest_poll_page(
            _poll_page([_poll_mention("6001"), _poll_mention("6003")]),
            source="poll",
        )
        self.assertEqual(self._state_kv(), "6003")
        self.assertEqual(
            {r["tweet_id"] for r in self._event_rows()},
            {"6001", "6002", "6003"},
        )

    def test_poll_storage_failure_rolls_back_inserts_and_cursor(self):
        self._require_ingress()
        q = self._queue()
        q.ingest_poll_page(_poll_page([_poll_mention("6100")]), source="poll")
        self.assertEqual(self._state_kv(), "6100")

        real_store = self._store()

        class FailingCommitStore:
            def __init__(self, inner):
                self._inner = inner

            def __getattr__(self, name):
                return getattr(self._inner, name)

            @contextlib.contextmanager
            def transaction(self):
                with self._inner.transaction() as conn:
                    yield conn
                    raise xbot_store.StoreError("simulated commit failure")

            @contextlib.contextmanager
            def read(self):
                with self._inner.read() as conn:
                    yield conn

        failing_q = self._queue(store=FailingCommitStore(real_store))
        with self.assertRaises(Exception):
            failing_q.ingest_poll_page(
                _poll_page([_poll_mention("6101"), _poll_mention("6102")]),
                source="poll",
            )
        rows_after = self._event_rows()
        self.assertEqual({r["tweet_id"] for r in rows_after}, {"6100"})
        self.assertEqual(self._state_kv(), "6100")

        # Recovering and replaying the same page succeeds and advances once.
        q2 = self._queue()
        q2.ingest_poll_page(
            _poll_page([_poll_mention("6101"), _poll_mention("6102")]),
            source="poll",
        )
        self.assertEqual(self._state_kv(), "6102")
        self.assertEqual(
            {r["tweet_id"] for r in self._event_rows()},
            {"6100", "6101", "6102"},
        )


class MetricsRetentionAdmissionTest(IngressTestBase):
    def test_metrics_snapshot_reflects_depth_duplicates_rejects_retries_and_times(self):
        self._require_ingress()
        q = self._queue()
        first = _activity_event("evt-m1", "7001")
        second = _activity_event("evt-m2", "7002")
        third = _activity_event("evt-m3", "7003")
        first_out = self._stream_enqueue(q, first)
        self._stream_enqueue(q, second)
        self._stream_enqueue(q, third)
        q.enqueue(_activity_event("evt-m1-dup", "7001"), source="poll")
        q.record_reject(
            source="webhook",
            reason_code="malformed_envelope",
            detail="bad envelope",
            payload_bytes=12,
        )

        # One dispatching item, one completed item, one pending item.
        claim1 = _claim_next(q, "worker-a", lease_seconds=120)
        self._lifecycle(q, "mark_dispatch_started", claim1)
        claim2 = _claim_next(q, "worker-a", lease_seconds=120)
        self._lifecycle(q, "mark_dispatch_started", claim2)
        self._lifecycle(q, "complete", claim2, reason="replied")
        self.assertEqual(_field(first_out, "queue_id") is not None, True)

        self.clock[0] = T0 + 5
        metrics = q.metrics()
        self.assertEqual(
            _metric(metrics, "pending", "pending_depth", "pending_count"), 1
        )
        self.assertEqual(
            _metric(metrics, "dispatching", "dispatching_depth", "dispatch_started"),
            1,
        )
        self.assertEqual(_metric(metrics, "dead_letter", "dead_letters", "dead_letter_depth"), 0)
        self.assertEqual(_metric(metrics, "duplicates", "duplicate"), 1)
        self.assertEqual(_metric(metrics, "rejects", "rejected"), 1)
        self.assertGreaterEqual(
            int(_metric(metrics, "retries", "retry_count", "retries_total")), 0
        )
        self.assertGreaterEqual(
            float(_metric(metrics, "queue_lag", "queue_lag_seconds")), 0
        )
        self.assertGreaterEqual(
            float(_metric(metrics, "pending_lag", "pending_lag_seconds")), 0
        )
        self.assertGreaterEqual(
            float(_metric(metrics, "claim_age", "claim_age_seconds")), 5
        )
        self.assertEqual(
            int(_metric(metrics, "last_enqueue", "last_enqueue_at", "last_enqueue_ts")),
            T0,
        )
        self.assertEqual(
            int(_metric(metrics, "last_completion", "last_completion_at")),
            T0,
        )

        # Stale enqueue count contributes to stale-lease metric.
        store = self._store()
        lease_a = store.acquire_lease("stream_leader:999", "a", 5, now=T0 + 5)
        self.assertIsNotNone(lease_a)
        self.clock[0] = T0 + 20
        lease_b = store.acquire_lease("stream_leader:999", "b", 30, now=T0 + 20)
        self.assertIsNotNone(lease_b)
        with contextlib.suppress(Exception):
            _enqueue_stream(q, _activity_event("evt-stale-m", "7004"), lease_a)
        metrics2 = q.metrics()
        self.assertGreaterEqual(
            int(_metric(metrics2, "stale_lease", "stale_leases", "stale_lease_rejects")),
            1,
        )

    def test_prune_removes_only_expired_terminal_rows_never_pending_or_leased(self):
        self._require_ingress()
        q = self._queue()

        # Build one row of each state deterministically with long leases.
        leased_qid = _field(
            self._stream_enqueue(q, _activity_event("evt-leased", "7101")),
            "queue_id",
        )
        claim_leased = _claim_next(q, "worker-a", lease_seconds=120)
        self.assertEqual(_field(claim_leased, "queue_id"), leased_qid)

        completed_qid = _field(
            self._stream_enqueue(q, _activity_event("evt-done", "7102")),
            "queue_id",
        )
        claim_done = _claim_next(q, "worker-a", lease_seconds=120)
        self.assertEqual(_field(claim_done, "queue_id"), completed_qid)
        self._lifecycle(q, "complete", claim_done, reason="replied")

        dead_qid = _field(
            self._stream_enqueue(q, _activity_event("evt-dead", "7103")),
            "queue_id",
        )
        claim_dead = _claim_next(q, "worker-a", lease_seconds=120)
        self.assertEqual(_field(claim_dead, "queue_id"), dead_qid)
        self._lifecycle(q, "fail", claim_dead, error="terminal", retryable=False)

        pending_qid = _field(
            self._stream_enqueue(q, _activity_event("evt-pending", "7104")),
            "queue_id",
        )
        leased_k, completed_k = str(leased_qid), str(completed_qid)
        dead_k, pending_k = str(dead_qid), str(pending_qid)
        statuses = {str(row["queue_id"]): row["status"] for row in self._event_rows()}
        self.assertEqual(statuses[leased_k], "leased")
        self.assertEqual(statuses[completed_k], "completed")
        self.assertEqual(statuses[dead_k], "dead_letter")
        self.assertEqual(statuses[pending_k], "pending")

        # After 8 days: 7d terminal retention prunes completed/skipped,
        # dead-letter rows (30d) remain, pending/leased rows remain.
        self.clock[0] = T0 + 8 * 86400
        q.prune()
        after_8d = {str(row["queue_id"]): row for row in self._event_rows()}
        self.assertIn(pending_k, after_8d)
        self.assertIn(leased_k, after_8d)
        self.assertIn(dead_k, after_8d)
        self.assertNotIn(completed_k, after_8d)

        # After 31 days: dead-letter retention also expires, pending/leased stay.
        self.clock[0] = T0 + 31 * 86400
        q.prune()
        after_31d = {str(row["queue_id"]): row for row in self._event_rows()}
        self.assertIn(pending_k, after_31d)
        self.assertIn(leased_k, after_31d)
        self.assertNotIn(dead_k, after_31d)
        self.assertEqual(after_31d[pending_k]["status"], "pending")
        self.assertEqual(after_31d[leased_k]["status"], "leased")

    def test_admission_evaluate_direct_deny_contract(self):
        self._require_admission()
        event = _activity_event("evt-direct-deny", "7201", text="please reply")
        denied = xbot_admission.evaluate(
            event=event,
            cfg={"allowlist": [], "dry_run": False},
            profile_home=self.td,
            now=self.clock[0],
        )
        self.assertFalse(denied["allowed"])
        self.assertEqual(denied["action"], "skip")
        self.assertEqual(denied["reason_code"], "allowlist_empty")
        malformed = xbot_admission.evaluate(
            event={"data": {"event_type": "post.mention.create", "payload": {"id": "bad"}}},
            cfg={"allowlist": ["alice"], "dry_run": False},
            profile_home=self.td,
            now=self.clock[0],
        )
        self.assertFalse(malformed["allowed"])
        self.assertEqual(malformed["reason_code"], "malformed_tweet_id")
        allowed = xbot_admission.evaluate(
            event=event,
            cfg={"allowlist": ["42"], "dry_run": False},
            profile_home=self.td,
            now=self.clock[0],
        )
        self.assertTrue(allowed["allowed"])
        self.assertEqual(allowed["action"], "proceed")

    def test_admission_evaluate_keeps_deterministic_gates_while_allowing_approval_candidates(self):
        self._require_admission()
        event = _activity_event(
            "evt-nonallow-admit",
            "7202",
            author_id="78",
            author_username="stranger",
        )
        candidate = xbot_admission.evaluate(
            event=event,
            cfg={"allowlist": ["42"], "dry_run": False},
            profile_home=self.td,
            now=self.clock[0],
        )
        self.assertTrue(candidate["allowed"])
        self.assertEqual(candidate["action"], "proceed")
        dry = xbot_admission.evaluate(
            event=event,
            cfg={"allowlist": ["42"], "dry_run": True},
            profile_home=self.td,
            now=self.clock[0],
        )
        self.assertFalse(dry["allowed"])
        self.assertEqual(dry["reason_code"], "dry_run")
        unsupported = xbot_admission.evaluate(
            event=_activity_event(
                "evt-unsupported-admit", "7203", event_type="post.like.create"
            ),
            cfg={"allowlist": ["42"], "dry_run": False},
            profile_home=self.td,
            now=self.clock[0],
        )
        self.assertFalse(unsupported["allowed"])
        self.assertEqual(unsupported["reason_code"], "unsupported_event_type")
        malformed_author = xbot_admission.evaluate(
            event={
                "data": {
                    "event_type": "post.mention.create",
                    "payload": {"id": "7204", "author_id": "not-numeric"},
                }
            },
            cfg={"allowlist": ["42"], "dry_run": False},
            profile_home=self.td,
            now=self.clock[0],
        )
        self.assertFalse(malformed_author["allowed"])
        self.assertEqual(malformed_author["reason_code"], "malformed_author_id")


class WebhookHelperContractTest(IngressTestBase):
    def test_enqueue_activity_event_enqueues_and_reports_duplicate_queue_id(self):
        self._require_ingress()
        event = _activity_event("evt-wh", "8001")
        first = xbot_ingress.enqueue_activity_event(
            event,
            source="webhook",
            profile_home=self.td,
            queue_timeout_ms=1000,
            now=self.clock[0],
        )
        self.assertEqual(_field(first, "status"), "enqueued")
        qid = _field(first, "queue_id")
        self.assertIsNotNone(qid)
        row = self._event_row(qid)
        self.assertEqual(row["source"], "webhook")
        self.assertEqual(row["tweet_id"], "8001")

        duplicate = xbot_ingress.enqueue_activity_event(
            _activity_event("evt-wh-2", "8001"),
            source="webhook",
            profile_home=self.td,
            queue_timeout_ms=1000,
            now=self.clock[0],
        )
        self.assertEqual(_field(duplicate, "status"), "duplicate")
        self.assertEqual(_field(duplicate, "queue_id"), qid)
        self.assertIsNotNone(_field(duplicate, "reason"))
        self.assertEqual(len(self._event_rows()), 1)

    def test_queue_full_unavailable_and_store_failures_never_return_200_or_partial_row(self):
        self._require_ingress()
        self.assertTrue(issubclass(xbot_ingress.QueueFullError, Exception))
        self.assertTrue(issubclass(xbot_ingress.QueueUnavailableError, Exception))

        # Queue full propagates as QueueFullError with no row written.
        class FullQueue:
            def __init__(self, *args, **kwargs):
                pass

            def enqueue(self, *args, **kwargs):
                raise xbot_ingress.QueueFullError("queue full")

        with mock.patch.object(xbot_ingress, "IngressQueue", FullQueue):
            with self.assertRaises(xbot_ingress.QueueFullError):
                xbot_ingress.enqueue_activity_event(
                    _activity_event("evt-full", "8101"),
                    source="webhook",
                    profile_home=self.td,
                    queue_timeout_ms=10,
                    now=self.clock[0],
                )
        # Initialize/open the store through the real queue and assert no row.
        q = self._queue()
        self.assertEqual(self._event_rows(), [])
        self.assertIsNotNone(q)

        # Unavailable store path (state dir points at a regular file).
        bad_dir = os.path.join(self.td, "not-a-directory")
        with open(bad_dir, "w", encoding="utf-8") as fh:
            fh.write("x")
        with mock.patch.dict(
            os.environ, {"XBOT_STATE_DIR": bad_dir}, clear=False
        ):
            with self.assertRaises(
                (xbot_ingress.QueueUnavailableError, xbot_ingress.StoreError)
            ):
                xbot_ingress.enqueue_activity_event(
                    _activity_event("evt-unavail", "8102"),
                    source="webhook",
                    profile_home=self.td,
                    queue_timeout_ms=100,
                    now=self.clock[0],
                )

        # Store commit failure propagates and leaves no partial row.
        real_store = self._store()

        class FailingStore:
            def __init__(self, inner):
                self._inner = inner

            def __getattr__(self, name):
                return getattr(self._inner, name)

            @contextlib.contextmanager
            def transaction(self):
                with self._inner.transaction() as conn:
                    yield conn
                    raise xbot_store.StoreError("simulated commit failure")

            @contextlib.contextmanager
            def read(self):
                with self._inner.read() as conn:
                    yield conn

        failing = FailingStore(real_store)
        patchers = []
        if hasattr(xbot_ingress, "open_store"):
            patchers.append(
                mock.patch.object(xbot_ingress, "open_store", return_value=failing)
            )
        if hasattr(xbot_store, "open_store"):
            patchers.append(
                mock.patch.object(xbot_store, "open_store", return_value=failing)
            )
        for patcher in patchers:
            patcher.start()
        try:
            with self.assertRaises(
                (xbot_ingress.StoreError, xbot_ingress.QueueUnavailableError)
            ):
                xbot_ingress.enqueue_activity_event(
                    _activity_event("evt-fail", "8103"),
                    source="webhook",
                    profile_home=self.td,
                    queue_timeout_ms=1000,
                    now=self.clock[0],
                )
        finally:
            for patcher in reversed(patchers):
                patcher.stop()
        self.assertEqual(self._event_rows(), [])


if __name__ == "__main__":
    unittest.main()
