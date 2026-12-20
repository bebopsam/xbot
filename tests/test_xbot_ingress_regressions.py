"""Regression tests for issue #29 review findings."""
from __future__ import annotations

import asyncio
import calendar
import contextlib
import io
import json
import os
import sqlite3
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest import mock
from urllib.error import URLError

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)
TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
if TESTS_DIR not in sys.path:
    sys.path.insert(0, TESTS_DIR)

try:  # sealed offline Hermes stand-in; the real gateway package stays authoritative
    import gateway_stub  # noqa: E402

    gateway_stub.ensure_gateway_stub()
except ImportError:  # pragma: no cover - stub ships with the main stack
    gateway_stub = None

import xbot_admission
import xbot_approval
import xbot_dispatch
import xbot_events
import xbot_ingress
import xbot_rate_limit
import xbot_media
import xbot_settings
import xbot_store
import xbot_stream
import xbot_worker
import xbot_xapi


def _mention_page(data):
    if isinstance(data, dict) and "meta" not in data:
        data = {**data, "meta": {"result_count": len(data.get("data") or [])}}
    return data

try:
    import adapter  # noqa: E402
    HAVE_ADAPTER = True
except Exception:  # pragma: no cover - depends on local Hermes install
    adapter = None
    HAVE_ADAPTER = False

if HAVE_ADAPTER:
    try:
        from gateway.platform_registry import PlatformEntry, platform_registry

        if not platform_registry.is_registered("x"):
            platform_registry.register(
                PlatformEntry(
                    name="x",
                    label="X (Twitter)",
                    adapter_factory=lambda config: adapter.XbotAdapter(config),
                    check_fn=lambda: True,
                )
            )
    except Exception:
        pass

T0 = calendar.timegm((2026, 12, 15, 12, 0, 0))
ACTIONABLE = "post.mention.create"


def _env(profile_home, state_dir, **overrides):
    env = {
        "HERMES_HOME": profile_home,
        "XBOT_STATE_DIR": state_dir,
        "XBOT_ALLOWLIST": "42",
        "XBOT_DRY_RUN": "0",
        "XBOT_USER_ID": "999",
        "XBOT_BOT_USERNAME": "testbot",
        "XBOT_INGRESS_MAX_PAYLOAD_BYTES": "262144",
        "XBOT_INGRESS_MAX_ATTEMPTS": "5",
        "XBOT_INGRESS_CLAIM_LEASE_SECONDS": "120",
    }
    env.update({k: str(v) for k, v in overrides.items()})
    return env


def _event(uuid, tweet_id, *, user="alice", author_id="42", text="@testbot hi"):
    return {
        "data": {
            "event_type": ACTIONABLE,
            "event_uuid": str(uuid),
            "payload": {
                "id": str(tweet_id),
                "author_id": str(author_id),
                "conversation_id": str(tweet_id),
                "text": text,
                "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
            },
            "includes": {"users": [{"id": str(author_id), "username": user}]},
        }
    }

def _summoned_tweet(tid):
    tid = str(tid)
    return (
        {
            "id": tid,
            "author_id": "42",
            "conversation_id": tid,
            "text": "@testbot hi",
            "entities": {
                "mentions": [{"id": "999", "username": "testbot"}]
            },
        },
        "alice",
        {},
    )



class Base(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = os.path.realpath(self._td.name)
        self.state_dir = os.path.join(self.td, "xbot")
        self.clock = [T0]
        self._env = mock.patch.dict(os.environ, _env(self.td, self.state_dir), clear=False)
        self._env.start()
        self.addCleanup(self._env.stop)
        self.addCleanup(self._td.cleanup)

    def _store(self, now=None):
        stamp = self.clock[0] if now is None else now
        return xbot_store.open_store(
            profile_home=self.td, state_dir=self.state_dir, now=lambda: stamp
        )

    def _queue(self, store=None):
        queue = xbot_ingress.IngressQueue(
            profile_home=self.td,
            store=store if store is not None else self._store(),
            now=lambda: self.clock[0],
        )
        queue.ensure_poll_identity("999")
        return queue

    def _fence(self, owner="leader", lease_name=None):
        store = self._store()
        name = lease_name or xbot_ingress.stream_lease_name()
        lease = store.acquire_lease(name, owner, 3600, now=self.clock[0])
        if lease is None:
            with store.read() as conn:
                row = conn.execute(
                    "SELECT owner, fencing_token FROM leases"
                    " WHERE profile_id=? AND lease_name=?",
                    (store.profile_id, name),
                ).fetchone()
            self.assertIsNotNone(row)
            return xbot_ingress.LeaseFence(
                name, str(row["owner"]), int(row["fencing_token"])
            )
        return xbot_ingress.LeaseFence(lease.lease_name, lease.owner, lease.fencing_token)

    def _poll_mention(self, tweet_id, **overrides):
        item = {
            "id": str(tweet_id),
            "author_id": "42",
            "text": "@testbot hi",
            "conversation_id": str(tweet_id),
            "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
        }
        item.update(overrides)
        return item

    def _poll_page(self, mentions):
        return {
            "data": mentions,
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }

    def _live_store(self):
        return xbot_store.open_store(
            profile_home=self.td,
            state_dir=self.state_dir,
            now=lambda: self.clock[0],
        )

    def _live_queue(self, store=None):
        return xbot_ingress.IngressQueue(
            profile_home=self.td,
            store=store if store is not None else self._live_store(),
            now=lambda: self.clock[0],
        )

    def _event_row(self, queue_id):
        with self._live_store().read() as conn:
            row = conn.execute(
                "SELECT * FROM ingress_events WHERE queue_id=?",
                (int(queue_id),),
            ).fetchone()
            return dict(row) if row is not None else None

    def _event_rows(self):
        with self._live_store().read() as conn:
            return [
                dict(row)
                for row in conn.execute(
                    "SELECT * FROM ingress_events ORDER BY queue_id"
                ).fetchall()
            ]

    def _audit_rows(self):
        with self._live_store().read() as conn:
            return [
                dict(row)
                for row in conn.execute(
                    "SELECT * FROM ingress_audit ORDER BY audit_id"
                ).fetchall()
            ]


@unittest.skipUnless(HAVE_ADAPTER, "Hermes gateway package is not importable here")
class NonAllowlistedIngressApprovalRegressionTest(Base):
    def _cfg(self):
        return {
            "allowlist": ["42"],
            "max_run": 3,
            "max_day": 20,
            "max_user_day": 5,
            "dry_run": False,
            "parent_depth": 0,
            "max_images": 0,
            "video_frames": 0,
            "allow_urls": False,
        }

    @contextlib.contextmanager
    def _approval_env(self, *, mode="on", target=True):
        env = {
            "XBOT_APPROVAL_MODE": mode,
            "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:example" if target else "",
            "XBOT_APPROVAL_MATRIX_USER_ID": "@operator:example" if target else "",
            "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            "XBOT_APPROVAL_TELEGRAM_USER_ID": "",
            "XBOT_APPROVAL_CLI_UID": "",
            "XBOT_OPTOUT_KEYWORDS": "",
            "XBOT_MODERATION_MODE": "off",
            "XBOT_OWNER_USER_IDS": "",
            "XBOT_OWNER_HANDLES": "",
        }
        with mock.patch.dict(os.environ, env, clear=False):
            yield

    def _non_allowlisted_event(self, uuid, tweet_id):
        return _event(
            uuid,
            tweet_id,
            user="stranger",
            author_id="78",
            text="@testbot hi",
        )

    def test_adapter_ingress_non_allowlisted_mention_creates_durable_approval(self):
        cfg = self._cfg()
        store = self._live_store()
        q = self._live_queue(store)
        fence = self._fence()
        qid = q.enqueue(
            self._non_allowlisted_event("evt-nonallow-top", "9811"),
            source="stream",
            lease_fence=fence,
        )["queue_id"]
        instance = adapter.XbotAdapter(adapter.PlatformConfig(), profile_home=self.td)
        instance.handle_message = mock.AsyncMock()
        with self._approval_env(), \
             mock.patch.object(instance, "_state_store", return_value=store), \
             mock.patch.object(
                 instance,
                 "_ingress_cfg",
                 return_value={
                     "claim_lease_seconds": 120,
                     "stream_lease_seconds": 30,
                     "metrics_interval_seconds": 60,
                 },
             ), \
             mock.patch.object(adapter.xbot_worker, "load_config", return_value=cfg), \
             mock.patch.object(adapter, "check_requirements", return_value=True), \
             mock.patch.object(
                 adapter.xbot_worker,
                 "_fetch_tweet",
                 side_effect=AssertionError("unexpected X fetch"),
             ) as fetch, \
             mock.patch.object(
                 adapter.xbot_worker,
                 "generate_reply",
                 side_effect=AssertionError("unexpected LLM call"),
             ) as generate, \
             mock.patch.object(
                 adapter.xbot_xapi,
                 "post_tweet",
                 side_effect=AssertionError("unexpected X post"),
             ) as post, \
             mock.patch.object(
                 adapter.xbot_xapi,
                 "request",
                 side_effect=AssertionError("unexpected X request"),
             ), \
             mock.patch.object(
                 xbot_media,
                 "media_request",
                 side_effect=AssertionError("unexpected media fetch"),
             ) as media, \
             mock.patch.object(
                 instance,
                 "_claim_message",
                 side_effect=AssertionError("unexpected reply claim"),
             ) as claim_message:
            processed = asyncio.run(
                instance._drain_ingress_queue(q, store, cfg, max_items=1)
            )
        self.assertEqual(processed, 0)
        instance.handle_message.assert_not_awaited()
        fetch.assert_not_called()
        generate.assert_not_called()
        post.assert_not_called()
        media.assert_not_called()
        claim_message.assert_not_called()
        requests = xbot_approval.ApprovalBroker(
            profile_home=self.td
        ).list_requests()
        self.assertEqual(len(requests), 1)
        request = requests[0]
        self.assertEqual(request["tweet_id"], "9811")
        self.assertEqual(request["event_uuid"], "evt-nonallow-top")
        self.assertEqual(request["trigger"], "stream")
        self.assertEqual(request["status"], "pending_delivery")
        self.assertEqual(request["author_id"], "78")
        self.assertEqual(
            request["summary"]["approval_reason"], "non_allowlisted_mention"
        )
        self.assertIsNone(request["summary"].get("override_scope"))
        row = self._event_row(qid)
        self.assertEqual(row["status"], "skipped")
        self.assertEqual(row["terminal_reason"], "author_not_allowlisted")
        self.assertEqual(int(row["dispatch_started"]), 0)
        self.assertIsNone(store.get_reply_claim("9811"))
        day = xbot_store._utc_day(T0)
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "78", day), 0)

    def test_adapter_ingress_non_allowlisted_rejected_without_request_when_approval_disabled(self):
        cfg = self._cfg()
        store = self._live_store()
        q = self._live_queue(store)
        qid = q.enqueue(
            self._non_allowlisted_event("evt-nonallow-off", "9812"),
            source="webhook",
        )["queue_id"]
        instance = adapter.XbotAdapter(adapter.PlatformConfig(), profile_home=self.td)
        instance.handle_message = mock.AsyncMock()
        with self._approval_env(mode="off"), \
             mock.patch.object(instance, "_state_store", return_value=store), \
             mock.patch.object(
                 instance,
                 "_ingress_cfg",
                 return_value={
                     "claim_lease_seconds": 120,
                     "stream_lease_seconds": 30,
                     "metrics_interval_seconds": 60,
                 },
             ), \
             mock.patch.object(adapter.xbot_worker, "load_config", return_value=cfg), \
             mock.patch.object(adapter, "check_requirements", return_value=True), \
             mock.patch.object(
                 adapter.xbot_worker,
                 "_fetch_tweet",
                 side_effect=AssertionError("unexpected X fetch"),
             ) as fetch, \
             mock.patch.object(
                 adapter.xbot_worker,
                 "generate_reply",
                 side_effect=AssertionError("unexpected LLM call"),
             ) as generate, \
             mock.patch.object(
                 adapter.xbot_xapi,
                 "post_tweet",
                 side_effect=AssertionError("unexpected X post"),
             ) as post, \
             mock.patch.object(
                 adapter.xbot_xapi,
                 "request",
                 side_effect=AssertionError("unexpected X request"),
             ):
            processed = asyncio.run(
                instance._drain_ingress_queue(q, store, cfg, max_items=1)
            )
        self.assertEqual(processed, 0)
        instance.handle_message.assert_not_awaited()
        fetch.assert_not_called()
        generate.assert_not_called()
        post.assert_not_called()
        self.assertEqual(
            xbot_approval.ApprovalBroker(profile_home=self.td).list_requests(),
            [],
        )
        row = self._event_row(qid)
        self.assertEqual(row["status"], "skipped")
        self.assertEqual(row["terminal_reason"], "author_not_allowlisted")
        self.assertEqual(int(row["dispatch_started"]), 0)

    def test_adapter_ingress_non_allowlisted_rejected_without_request_when_target_missing(self):
        cfg = self._cfg()
        store = self._live_store()
        q = self._live_queue(store)
        qid = q.enqueue(
            self._non_allowlisted_event("evt-nonallow-no-target", "9813"),
            source="webhook",
        )["queue_id"]
        instance = adapter.XbotAdapter(adapter.PlatformConfig(), profile_home=self.td)
        instance.handle_message = mock.AsyncMock()
        with self._approval_env(mode="on", target=False), \
             mock.patch.object(instance, "_state_store", return_value=store), \
             mock.patch.object(
                 instance,
                 "_ingress_cfg",
                 return_value={
                     "claim_lease_seconds": 120,
                     "stream_lease_seconds": 30,
                     "metrics_interval_seconds": 60,
                 },
             ), \
             mock.patch.object(adapter.xbot_worker, "load_config", return_value=cfg), \
             mock.patch.object(adapter, "check_requirements", return_value=True), \
             mock.patch.object(
                 adapter.xbot_worker,
                 "_fetch_tweet",
                 side_effect=AssertionError("unexpected X fetch"),
             ) as fetch, \
             mock.patch.object(
                 adapter.xbot_worker,
                 "generate_reply",
                 side_effect=AssertionError("unexpected LLM call"),
             ) as generate, \
             mock.patch.object(
                 adapter.xbot_xapi,
                 "post_tweet",
                 side_effect=AssertionError("unexpected X post"),
             ) as post, \
             mock.patch.object(
                 adapter.xbot_xapi,
                 "request",
                 side_effect=AssertionError("unexpected X request"),
             ):
            processed = asyncio.run(
                instance._drain_ingress_queue(q, store, cfg, max_items=1)
            )
        self.assertEqual(processed, 0)
        instance.handle_message.assert_not_awaited()
        fetch.assert_not_called()
        generate.assert_not_called()
        post.assert_not_called()
        self.assertEqual(
            xbot_approval.ApprovalBroker(profile_home=self.td).list_requests(),
            [],
        )
        row = self._event_row(qid)
        self.assertEqual(row["status"], "skipped")
        self.assertEqual(row["terminal_reason"], "author_not_allowlisted")
        self.assertEqual(int(row["dispatch_started"]), 0)

    def test_standalone_ingress_non_allowlisted_mention_creates_durable_approval(self):
        cfg = self._cfg()
        store = self._live_store()
        q = self._live_queue(store)
        qid = q.enqueue(
            self._non_allowlisted_event("evt-standalone-nonallow", "9814"),
            source="webhook",
        )["queue_id"]
        with self._approval_env(), \
             mock.patch.object(
                 xbot_worker,
                 "_fetch_tweet",
                 side_effect=AssertionError("unexpected X fetch"),
             ) as fetch, \
             mock.patch.object(
                 xbot_worker,
                 "generate_reply",
                 side_effect=AssertionError("unexpected LLM call"),
             ) as generate, \
             mock.patch.object(
                 xbot_xapi,
                 "post_tweet",
                 side_effect=AssertionError("unexpected X post"),
             ) as post, \
             mock.patch.object(
                 xbot_xapi,
                 "request",
                 side_effect=AssertionError("unexpected X request"),
             ), \
             mock.patch.object(
                 xbot_dispatch,
                 "deliver_protected_reply",
                 side_effect=AssertionError("unexpected dispatch"),
             ) as deliver, \
             mock.patch.object(
                 xbot_media,
                 "media_request",
                 side_effect=AssertionError("unexpected media fetch"),
             ) as media:
            outcome = xbot_stream._drain_available(
                q,
                store,
                cfg,
                owner="standalone",
                bot="testbot",
                settings={},
                profile_home=self.td,
            )
        self.assertEqual(outcome["processed"], 1)
        self.assertEqual(outcome["handled"], 0)
        fetch.assert_not_called()
        generate.assert_not_called()
        post.assert_not_called()
        deliver.assert_not_called()
        media.assert_not_called()
        requests = xbot_approval.ApprovalBroker(
            profile_home=self.td
        ).list_requests()
        self.assertEqual(len(requests), 1)
        request = requests[0]
        self.assertEqual(request["tweet_id"], "9814")
        self.assertEqual(request["event_uuid"], "evt-standalone-nonallow")
        self.assertEqual(request["trigger"], "event")
        self.assertEqual(request["status"], "pending_delivery")
        self.assertEqual(request["author_id"], "78")
        self.assertEqual(
            request["summary"]["approval_reason"], "non_allowlisted_mention"
        )
        self.assertIsNone(request["summary"].get("override_scope"))
        row = self._event_row(qid)
        self.assertEqual(row["status"], "skipped")
        self.assertEqual(row["terminal_reason"], "pending approval")
        self.assertEqual(int(row["dispatch_started"]), 0)
        self.assertIsNone(store.get_reply_claim("9814"))
        day = xbot_store._utc_day(T0)
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "78", day), 0)


class StreamFenceRegressionTest(Base):
    def test_stream_requires_valid_canonical_unexpired_fence(self):
        q = self._queue()
        # Missing fence always rejected (no lease row).
        out = q.enqueue(_event("e1", "1001"), source="stream")
        self.assertEqual(out["status"], "rejected")
        self.assertEqual(out["reason"], "missing_stream_lease")
        self.assertIsNone(self._store().get_since_id())
        with self._store().read() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM ingress_events").fetchone()[0], 0)

        # Mismatched lease name rejected even with a valid lease under another name.
        wrong = self._fence(lease_name="stream_leader:other")
        out = q.enqueue(
            _event("e2", "1002"), source="stream", lease_fence=wrong
        )
        self.assertEqual(out["status"], "rejected")
        self.assertEqual(out["reason"], "lease_name_mismatch")

        # Valid fence accepted; released lease rejected afterwards.
        lease = self._store().acquire_lease(
            xbot_ingress.stream_lease_name(), "leader-a", 30, now=self.clock[0]
        )
        fence = xbot_ingress.LeaseFence(lease.lease_name, lease.owner, lease.fencing_token)
        ok = q.enqueue(_event("e3", "1003"), source="stream", lease_fence=fence)
        self.assertEqual(ok["status"], "enqueued")
        self.assertTrue(
            self._store().release_lease(
                lease.lease_name, lease.owner, lease.fencing_token, now=self.clock[0]
            )
        )
        released = q.enqueue(_event("e4", "1004"), source="stream", lease_fence=fence)
        self.assertEqual(released["status"], "rejected")
        self.assertEqual(released["reason"], "stale_lease_fence")

        # Expired lease rejected.
        lease2 = self._store().acquire_lease(
            xbot_ingress.stream_lease_name(), "leader-b", 5, now=self.clock[0]
        )
        fence2 = xbot_ingress.LeaseFence(lease2.lease_name, lease2.owner, lease2.fencing_token)
        self.clock[0] = T0 + 6
        expired = q.enqueue(_event("e5", "1005"), source="stream", lease_fence=fence2)
        self.assertEqual(expired["status"], "rejected")
        self.assertEqual(expired["reason"], "stale_lease_fence")
        audits = []
        with self._store().read() as conn:
            audits = [dict(r) for r in conn.execute("SELECT * FROM ingress_audit").fetchall()]
        self.assertTrue(any("stale" in (a["action"] + a["reason_code"]) for a in audits))
        self.assertGreaterEqual(q.metrics()["stale_lease"], 4)


class ExpiredAttemptsRegressionTest(Base):
    def test_expired_pre_dispatch_dead_letters_at_max_attempts(self):
        with mock.patch.dict(os.environ, {"XBOT_INGRESS_MAX_ATTEMPTS": "2"}, clear=False):
            q = self._queue()
            fence = self._fence()
            qid = q.enqueue(
                _event("e-exp", "2001"), source="stream", lease_fence=fence
            )["queue_id"]
            claim1 = q.claim_next("w", lease_seconds=10)
            self.assertEqual(claim1["attempts"], 1)
            self.clock[0] = T0 + 11
            # Reclaim once (attempt 2 of 2).
            claim2 = q.claim_next("w", lease_seconds=10)
            self.assertIsNotNone(claim2)
            self.assertEqual(claim2["attempts"], 2)
            self.clock[0] = T0 + 22
            self.assertIsNone(q.claim_next("w", lease_seconds=10))
            with self._store().read() as conn:
                row = dict(conn.execute("SELECT * FROM ingress_events WHERE queue_id=?", (qid,)).fetchone())
            self.assertEqual(row["status"], "dead_letter")
            self.assertEqual(row["terminal_reason"], "max_attempts_exhausted")
            self.assertEqual(row["attempts"], 2)
            # recover_expired never resurrects it.
            self.assertEqual(q.recover_expired()["reclaimed"], 0)
            self.assertIsNone(q.claim_next("w", lease_seconds=10))

    def test_recover_expired_dead_letters_exhausted(self):
        with mock.patch.dict(os.environ, {"XBOT_INGRESS_MAX_ATTEMPTS": "1"}, clear=False):
            q = self._queue()
            fence = self._fence()
            qid = q.enqueue(
                _event("e-exp2", "2002"), source="stream", lease_fence=fence
            )["queue_id"]
            q.claim_next("w", lease_seconds=5)
            self.clock[0] = T0 + 6
            out = q.recover_expired()
            self.assertEqual(out["dead_letter"], 1)
            with self._store().read() as conn:
                row = dict(conn.execute("SELECT * FROM ingress_events WHERE queue_id=?", (qid,)).fetchone())
            self.assertEqual(row["status"], "dead_letter")
            self.assertEqual(row["terminal_reason"], "max_attempts_exhausted")


class PollMalformedCursorRegressionTest(Base):
    def test_malformed_highest_valid_id_advances_cursor_and_does_not_wedge(self):
        q = self._queue()
        q.ingest_poll_page(
            self._poll_page([
                self._poll_mention("3001"),
                self._poll_mention("3099", text=["not-a-string"]),
            ]),
            source="poll",
        )
        with self._store().read() as conn:
            cursor = conn.execute(
                "SELECT value FROM state_kv WHERE key='ingress:mentions:since_id'"
            ).fetchone()[0]
            rows = [dict(r) for r in conn.execute("SELECT * FROM ingress_events").fetchall()]
            audits = [dict(r) for r in conn.execute("SELECT * FROM ingress_audit").fetchall()]
        self.assertEqual(cursor, "3099")
        self.assertEqual({r["tweet_id"] for r in rows}, {"3001"})
        self.assertTrue(any(a["tweet_id"] == "3099" for a in audits))
        q.ingest_poll_page(self._poll_page([self._poll_mention("3100")]), source="poll")
        self.assertEqual(q.get_poll_cursor(), "3100")


class QueueSequenceRegressionTest(Base):
    def test_queue_id_monotonic_after_prune(self):
        q = self._queue()
        fence = self._fence()
        first = q.enqueue(
            _event("e-seq1", "4001"), source="stream", lease_fence=fence
        )
        qid1 = int(first["queue_id"])
        claim = q.claim_next("w", lease_seconds=60)
        q.complete(claim["queue_id"], claim["lease_owner"], claim["fencing_token"], reason="done")
        self.clock[0] = T0 + 8 * 86400
        q.prune()
        with self._store().read() as conn:
            self.assertIsNone(conn.execute("SELECT 1 FROM ingress_events WHERE queue_id=?", (qid1,)).fetchone())
        second = q.enqueue(
            _event("e-seq2", "4002"), source="stream", lease_fence=self._fence()
        )
        self.assertGreater(int(second["queue_id"]), qid1)
        # Old dedupe alias still points at the old id (never reused).
        with self._store().read() as conn:
            alias = conn.execute(
                "SELECT queue_id FROM ingress_dedupe WHERE kind='tweet' AND value='4001'"
            ).fetchone()
        self.assertEqual(int(alias["queue_id"]), qid1)

    def test_prune_bounds_dedupe_aliases_by_explicit_keys(self):
        store = self._store()
        q = self._queue()
        rows = [
            (store.profile_id, "tweet", str(100000 + i), i, T0 + i)
            for i in range(5005)
        ]
        with store.transaction() as conn:
            conn.executemany(
                "INSERT INTO ingress_dedupe(profile_id, kind, value, queue_id, created_at)"
                " VALUES(?,?,?,?,?)",
                rows,
            )
        q.prune()
        with store.read() as conn:
            count = conn.execute(
                "SELECT COUNT(*) FROM ingress_dedupe WHERE profile_id=?",
                (store.profile_id,),
            ).fetchone()[0]
            oldest = conn.execute(
                "SELECT MIN(value) FROM ingress_dedupe WHERE profile_id=?",
                (store.profile_id,),
            ).fetchone()[0]
        self.assertEqual(int(count), 5000)
        self.assertEqual(str(oldest), "100005")


class QueueFullAuditRegressionTest(Base):
    def test_enqueue_and_poll_overflow_audited_outside_rollback(self):
        with mock.patch.dict(
            os.environ, {"XBOT_INGRESS_MAX_PENDING": "1"}, clear=False
        ):
            q = self._queue()
            fence = self._fence()
            first = q.enqueue(_event("e-full1", "5001"), source="stream", lease_fence=fence)
            self.assertEqual(first["status"], "enqueued")
            with self.assertRaises(xbot_ingress.QueueFullError):
                q.enqueue(_event("e-full2", "5002"), source="stream", lease_fence=fence)
            with self.assertRaises(xbot_ingress.QueueFullError):
                q.ingest_poll_page(self._poll_page([self._poll_mention("5003")]), source="poll")
            with self._store().read() as conn:
                rows = [dict(r) for r in conn.execute("SELECT * FROM ingress_events").fetchall()]
                audits = [dict(r) for r in conn.execute("SELECT * FROM ingress_audit").fetchall()]
                cursor = conn.execute(
                    "SELECT value FROM state_kv WHERE key='ingress:mentions:since_id'"
                ).fetchone()
            self.assertEqual(len(rows), 1)
            self.assertIsNone(cursor)
            self.assertTrue(
                any(a["action"] == "enqueue_overflow" and a["reason_code"] == "queue_full" for a in audits),
                audits,
            )
            metrics = q.metrics()
            self.assertGreaterEqual(metrics["queue_full"], 2)
            self.assertGreaterEqual(metrics["errors"], 2)


class ReasonSanitizationRegressionTest(Base):
    def test_terminal_and_audit_reasons_redacted_and_control_sanitized(self):
        q = self._queue()
        marker = "SUPER_SECRET_TOKEN_MARKER_123456789"
        secret = f"Authorization: Bearer {marker}\n\x07token={marker}"
        fence = self._fence()
        # skip
        qid1 = q.enqueue(_event("e-r1", "6001"), source="stream", lease_fence=fence)["queue_id"]
        c = q.claim_next("w", lease_seconds=60)
        self.assertTrue(q.skip(c["queue_id"], c["lease_owner"], c["fencing_token"], reason=secret))
        # fail
        qid2 = q.enqueue(_event("e-r2", "6002"), source="stream", lease_fence=self._fence())["queue_id"]
        c = q.claim_next("w", lease_seconds=60)
        self.assertTrue(q.fail(c["queue_id"], c["lease_owner"], c["fencing_token"], error=secret, retryable=False))
        # complete
        qid3 = q.enqueue(_event("e-r3", "6003"), source="stream", lease_fence=self._fence())["queue_id"]
        c = q.claim_next("w", lease_seconds=60)
        self.assertTrue(q.complete(c["queue_id"], c["lease_owner"], c["fencing_token"], reason=secret))
        with self._store().read() as conn:
            rows = [dict(r) for r in conn.execute("SELECT * FROM ingress_events").fetchall()]
            audits = [dict(r) for r in conn.execute("SELECT * FROM ingress_audit").fetchall()]
        blob = json.dumps(rows) + json.dumps(audits)
        self.assertNotIn(marker, blob)
        for row in rows:
            for field in ("terminal_reason", "last_error"):
                value = str(row[field])
                self.assertNotIn("\n", value)
                self.assertNotIn("\x07", value)
        for audit in audits:
            for field in ("action", "reason_code", "detail"):
                value = str(audit[field])
                self.assertNotIn(marker, value)
                self.assertNotIn("\n", value)
                self.assertNotIn("\x07", value)


class TimeoutAndCliRegressionTest(Base):
    def test_enqueue_activity_event_honors_bounded_timeout(self):
        # Ensure schema exists, then hold a SQLite write lock.
        self._store().status()
        db = os.path.join(self.state_dir, "xbot.sqlite3")
        holder = sqlite3.connect(db, isolation_level=None)
        holder.execute("BEGIN IMMEDIATE")
        try:
            started = time.monotonic()
            with self.assertRaises((xbot_ingress.QueueUnavailableError, xbot_ingress.StoreError)):
                xbot_ingress.enqueue_activity_event(
                    _event("e-timeout", "7001"),
                    source="webhook",
                    profile_home=self.td,
                    queue_timeout_ms=100,
                    now=self.clock[0],
                )
            elapsed = time.monotonic() - started
            self.assertLess(elapsed, 2.0)
        finally:
            holder.execute("ROLLBACK")
            holder.close()

    def test_cli_state_dir_does_not_open_default_profile(self):
        default_home = os.path.join(self.td, "default-home")
        explicit_state = os.path.join(self.td, "explicit-state")
        out = io.StringIO()
        with mock.patch.dict(
            os.environ,
            {"HERMES_HOME": default_home, "XBOT_STATE_DIR": ""},
            clear=False,
        ), contextlib.redirect_stdout(out):
            rc = xbot_ingress.main(
                [
                    "--profile-home",
                    default_home,
                    "--state-dir",
                    explicit_state,
                    "metrics",
                ]
            )
        self.assertEqual(rc, 0)
        self.assertTrue(os.path.exists(os.path.join(explicit_state, "xbot.sqlite3")))
        self.assertFalse(os.path.exists(os.path.join(default_home, "xbot", "xbot.sqlite3")))


class PollRollbackRegressionTest(Base):
    def test_poll_page_commit_failure_rolls_back_rows_and_cursor(self):
        q = self._queue()
        q.ingest_poll_page(self._poll_page([self._poll_mention("7100")]), source="poll")
        self.assertEqual(q.get_poll_cursor(), "7100")
        real_store = self._store()

        class FailingCommitStore:
            def __init__(self, inner):
                self._inner = inner

            def __getattr__(self, name):
                return getattr(self._inner, name)

            @contextlib.contextmanager
            def transaction(self, *args, **kwargs):
                with self._inner.transaction() as conn:
                    yield conn
                    raise xbot_store.StoreError("simulated commit failure")

            @contextlib.contextmanager
            def read(self, *args, **kwargs):
                with self._inner.read() as conn:
                    yield conn

        failing_q = xbot_ingress.IngressQueue(
            profile_home=self.td,
            store=FailingCommitStore(real_store),
            now=lambda: self.clock[0],
        )
        with self.assertRaises(xbot_store.StoreError):
            failing_q.ingest_poll_page(
                self._poll_page(
                    [self._poll_mention("7101"), self._poll_mention("7102")]
                ),
                source="poll",
            )
        with self._store().read() as conn:
            rows = [
                dict(r)
                for r in conn.execute("SELECT * FROM ingress_events").fetchall()
            ]
        self.assertEqual({r["tweet_id"] for r in rows}, {"7100"})
        self.assertEqual(q.get_poll_cursor(), "7100")
        q.ingest_poll_page(
            self._poll_page(
                [self._poll_mention("7101"), self._poll_mention("7102")]
            ),
            source="poll",
        )
        self.assertEqual(q.get_poll_cursor(), "7102")
        with self._store().read() as conn:
            rows = [
                dict(r)
                for r in conn.execute("SELECT * FROM ingress_events").fetchall()
            ]
        self.assertEqual(
            {r["tweet_id"] for r in rows}, {"7100", "7101", "7102"}
        )


class StandaloneRegressionTest(Base):
    def _setup_cfg(self):
        return {
            "allowlist": ["42"],
            "max_run": 3,
            "max_day": 20,
            "max_user_day": 5,
            "dry_run": False,
            "allow_urls": False,
            "parent_depth": 0,
            "max_images": 0,
            "video_frames": 0,
        }

    def test_drain_processes_multiple_rows_and_shared_sender_redacts_output(self):
        q = self._queue()
        q.enqueue(_event("e-d1", "8001", text="@testbot hi"), source="webhook")
        q.enqueue(_event("e-d2", "8002", text="@testbot hi"), source="webhook")
        cfg = self._setup_cfg()
        reply_marker = "REPLY_TEXT_SECRET_987654321"
        stdout = io.StringIO()
        stderr = io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr), \
             mock.patch.object(xbot_worker, "generate_reply", return_value=f"@{'other'} {reply_marker}"), \
             mock.patch.object(xbot_worker, "_fetch_tweet", side_effect=_summoned_tweet), \
             mock.patch.object(xbot_xapi, "post_tweet", return_value={"data": {"id": "99"}}) as post, \
             mock.patch.object(xbot_worker, "owner_thread_check", return_value=(True, "")):
            outcome = xbot_stream._drain_available(
                q,
                self._store(),
                cfg,
                owner="standalone",
                bot="testbot",
                settings={
                    "reply_outcome_notice": "on",
                    "approval_matrix_room_id": "!operator:example.invalid",
                    "approval_matrix_user_id": "@operator:example.invalid",
                },
                profile_home=self.td,
            )
        self.assertEqual(outcome["processed"], 2)
        self.assertEqual(outcome["handled"], 2)
        self.assertEqual(post.call_count, 2)
        # @other stripped by shared sanitizer; reply text never printed.
        for call in post.call_args_list:
            self.assertNotIn("@other", call.args[0])
        self.assertNotIn(reply_marker, stdout.getvalue())
        self.assertNotIn(reply_marker, stderr.getvalue())
        with self._store().read() as conn:
            statuses = [r[0] for r in conn.execute("SELECT status FROM ingress_events").fetchall()]
        self.assertEqual(statuses, ["completed", "completed"])
        store = self._store()
        self.assertTrue(store.has_event("e-d1"))
        self.assertTrue(store.has_event("e-d2"))
        self.assertEqual(xbot_store.reply_notice_status(store.state_dir)["counts"]["pending"], 2)

    def test_stream_sanitized_sentinel_withholds_and_terminalizes(self):
        q = self._queue()
        q.enqueue(_event("e-sent1", "8701", text="@testbot hi"), source="webhook")
        cfg = self._setup_cfg()
        store = self._store()
        with mock.patch.dict(
            os.environ,
            {"XBOT_REPLY_SIGNATURE": "🤖 automated reply"},
            clear=False,
        ), mock.patch.object(
            xbot_events.xbot_worker, "generate_reply", return_value="@evil NO_REPLY"
        ), mock.patch.object(
            xbot_events.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), mock.patch.object(xbot_xapi, "post_tweet") as post:
            outcome = xbot_stream._drain_available(
                q, store, cfg, owner="w", bot="testbot",
                settings={}, profile_home=self.td,
            )
        post.assert_not_called()
        self.assertEqual(outcome["processed"], 1)
        self.assertEqual(outcome["handled"], 0)
        claim = store.get_reply_claim("8701")
        self.assertIsNotNone(claim)
        self.assertEqual(claim["status"], "abstained")
        self.assertEqual(int(claim["counted"]), 0)
        self.assertTrue(store.has_event("e-sent1"))
        day = xbot_store.utc_day(store.now())
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "alice", day), 0)
        with store.read() as conn:
            row = dict(conn.execute("SELECT * FROM ingress_events").fetchone())
        self.assertEqual(row["status"], "skipped")
        self.assertEqual(row["terminal_reason"], "abstained")

    def test_stream_dispatch_path_sanitized_sentinel_terminalizes(self):
        q = self._queue()
        q.enqueue(_event("e-sent2", "8702", text="@testbot hi"), source="webhook")
        cfg = self._setup_cfg()
        store = self._store()
        with mock.patch.object(
            xbot_events,
            "handle_event",
            return_value={
                "handled": True,
                "text": "@evil NO_REPLY",
                "in_reply_to": "8702",
                "to": "alice",
                "dry_run": False,
            },
        ), mock.patch.object(xbot_xapi, "post_tweet") as post:
            outcome = xbot_stream._drain_available(
                q, store, cfg, owner="w", bot="testbot",
                settings={}, profile_home=self.td,
            )
        post.assert_not_called()
        self.assertEqual(outcome["processed"], 1)
        self.assertEqual(outcome["handled"], 1)
        claim = store.get_reply_claim("8702")
        self.assertIsNotNone(claim)
        self.assertEqual(claim["status"], "abstained")
        self.assertEqual(int(claim["counted"]), 0)
        self.assertTrue(store.has_event("e-sent2"))
        day = xbot_store.utc_day(store.now())
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "alice", day), 0)
        with store.read() as conn:
            row = dict(conn.execute("SELECT * FROM ingress_events").fetchone())
        self.assertEqual(row["status"], "completed")

    def test_prep_transient_error_retries_before_dispatch_mark(self):
        q = self._queue()
        q.enqueue(_event("e-prep-tr", "8401"), source="webhook")
        cfg = self._setup_cfg()
        with mock.patch.object(
            xbot_events, "handle_event", side_effect=TimeoutError("network timeout")
        ):
            outcome = xbot_stream._drain_available(
                q, self._store(), cfg, owner="w", bot="testbot",
                settings={}, profile_home=self.td,
            )
        self.assertEqual(outcome["processed"], 1)
        with self._store().read() as conn:
            row = dict(conn.execute("SELECT * FROM ingress_events").fetchone())
        self.assertEqual(row["status"], "pending")
        self.assertEqual(row["terminal_reason"], "")
        self.assertEqual(row["dispatch_started"], 0)
        self.assertEqual(row["attempts"], 1)

    def test_deterministic_pre_write_failure_skips_and_post_attempt_is_unknown(self):
        q = self._queue()
        q.enqueue(_event("e-cf", "8501"), source="webhook")
        cfg = self._setup_cfg()
        base_result = {
            "handled": True,
            "text": "hello",
            "in_reply_to": "8501",
            "to": "alice",
            "dry_run": False,
        }
        with mock.patch.object(xbot_events, "handle_event", return_value=dict(base_result)):
            with mock.patch.object(
                xbot_dispatch, "deliver_protected_reply",
                return_value={
                    "success": False,
                    "outcome": "claim_failed",
                    "error": "already replied",
                    "status": "post_failed",
                },
            ):
                xbot_stream._drain_available(
                    q, self._store(), cfg, owner="w", bot="testbot",
                    settings={}, profile_home=self.td,
                )
        q2 = self._queue()
        q2.enqueue(_event("e-xa", "8502"), source="webhook")
        base_result2 = dict(base_result, in_reply_to="8502")
        with mock.patch.object(xbot_events, "handle_event", return_value=base_result2):
            with mock.patch.object(
                xbot_dispatch, "deliver_protected_reply",
                return_value={
                    "success": False,
                    "outcome": "x_api_failed",
                    "error": "x api: 503",
                    "status": "post_failed",
                },
            ):
                xbot_stream._drain_available(
                    q2, self._store(), cfg, owner="w2", bot="testbot",
                    settings={}, profile_home=self.td,
                )
        with self._store().read() as conn:
            rows = {
                int(r["queue_id"]): dict(r)
                for r in conn.execute("SELECT * FROM ingress_events").fetchall()
            }
        first = rows[min(rows)]
        second = rows[max(rows)]
        self.assertEqual(first["status"], "skipped")
        self.assertEqual(first["terminal_reason"], "already replied")
        self.assertEqual(int(first["dispatch_started"]), 1)
        self.assertEqual(second["status"], "dead_letter")
        self.assertEqual(second["terminal_reason"], "dispatch_outcome_unknown")
        self.assertEqual(int(second["dispatch_started"]), 1)

    def test_pre_write_transient_sender_failure_retries_pending(self):
        q = self._queue()
        q.enqueue(_event("e-tr-send", "8551"), source="webhook")
        cfg = self._setup_cfg()
        with mock.patch.object(
            xbot_events, "handle_event",
            return_value={
                "handled": True, "text": "hello", "in_reply_to": "8551",
                "to": "alice", "dry_run": False,
            },
        ), mock.patch.object(
            xbot_dispatch, "deliver_protected_reply",
            return_value={
                "success": False,
                "outcome": "transient_error",
                "error": "store lock timeout",
                "status": "post_failed",
                "retryable": True,
            },
        ):
            xbot_stream._drain_available(
                q, self._store(), cfg, owner="w", bot="testbot",
                settings={}, profile_home=self.td,
            )
        with self._store().read() as conn:
            row = dict(conn.execute("SELECT * FROM ingress_events").fetchone())
        self.assertEqual(row["status"], "pending")
        self.assertEqual(row["terminal_reason"], "")
        self.assertEqual(int(row["dispatch_started"]), 0)
        self.assertEqual(row["attempts"], 1)
        self.assertGreaterEqual(q.metrics()["retries"], 1)

    def test_mark_dispatch_started_occurs_only_after_prep_before_send(self):
        q = self._queue()
        q.enqueue(_event("e-ord", "8601"), source="webhook")
        cfg = self._setup_cfg()
        order = []
        base = q
        class OrderedQueue:
            def __getattr__(self, name):
                return getattr(base, name)
            def mark_dispatch_started(self, *args, **kwargs):
                order.append("mark")
                return base.mark_dispatch_started(*args, **kwargs)
        with mock.patch.object(
            xbot_events, "handle_event", side_effect=TimeoutError("timeout")
        ):
            xbot_stream._drain_available(
                OrderedQueue(), self._store(), cfg, owner="w", bot="testbot",
                settings={}, profile_home=self.td,
            )
        self.assertNotIn("mark", order)
        # Second row succeeds: mark must happen before the shared sender.
        q.enqueue(_event("e-ord2", "8602"), source="webhook")
        def fake_deliver(*args, **kwargs):
            order.append("send")
            return {"success": True, "outcome": "dispatched", "status": "dispatched"}
        with mock.patch.object(
            xbot_events, "handle_event",
            return_value={
                "handled": True, "text": "ok", "in_reply_to": "8602",
                "to": "alice", "dry_run": False,
            },
        ), mock.patch.object(xbot_dispatch, "deliver_protected_reply", side_effect=fake_deliver):
            xbot_stream._drain_available(
                OrderedQueue(), self._store(), cfg, owner="w", bot="testbot",
                settings={}, profile_home=self.td,
            )
        self.assertEqual(order, ["mark", "send"])

    def test_admission_exception_and_non_dict_fail_closed(self):
        q = self._queue()
        for uuid, tid in (("e-a1", "8101"), ("e-a2", "8102")):
            q.enqueue(_event(uuid, tid), source="webhook")
        cfg = self._setup_cfg()
        with mock.patch.object(xbot_admission, "evaluate", side_effect=RuntimeError("boom")), \
             mock.patch.object(xbot_events, "handle_event", side_effect=AssertionError("must not run")):
            out = xbot_stream._drain_available(
                q, self._store(), cfg, owner="w", bot="testbot",
                settings={}, profile_home=self.td,
            )
        self.assertEqual(out["processed"], 2)
        q2 = self._queue()
        q2.enqueue(_event("e-a3", "8103"), source="webhook")
        with mock.patch.object(xbot_admission, "evaluate", return_value="bad"), \
             mock.patch.object(xbot_events, "handle_event", side_effect=AssertionError("must not run")):
            out2 = xbot_stream._drain_available(
                q2, self._store(), cfg, owner="w", bot="testbot",
                settings={}, profile_home=self.td,
            )
        self.assertEqual(out2["processed"], 1)
        with self._store().read() as conn:
            reasons = [r[0] for r in conn.execute("SELECT terminal_reason FROM ingress_events ORDER BY queue_id").fetchall()]
        self.assertEqual(reasons, ["admission_error", "admission_error", "admission_invalid"])

    def test_lifecycle_failure_does_not_crash_processor(self):
        q = self._queue()
        q.enqueue(_event("e-lf", "8201"), source="webhook")
        cfg = self._setup_cfg()
        claim = q.claim_next("w", 60)
        class FailingQueue:
            def __init__(self, inner):
                self._inner = inner
            def __getattr__(self, name):
                return getattr(self._inner, name)
            def skip(self, *args, **kwargs):
                raise xbot_store.StoreError("skip failed")
        summary = xbot_stream._process_claim(
            FailingQueue(q), self._store(), cfg, claim,
            bot="testbot", settings={}, profile_home=self.td,
        )
        self.assertFalse(summary["result"]["handled"])

    def test_lease_keeper_renews_idle_and_fails_closed_on_error(self):
        stop = threading.Event()
        lost = threading.Event()
        calls = []
        class FakeStore:
            def __init__(self, fail=False):
                self.fail = fail
            def renew_lease(self, name, owner, token, ttl):
                calls.append((name, owner, token, ttl))
                if self.fail:
                    raise xbot_store.StoreError("lock timeout")
                return types.SimpleNamespace(lease_name=name, owner=owner, fencing_token=token)
        lease = types.SimpleNamespace(lease_name="stream_leader:999", owner="o", fencing_token=1)
        th = threading.Thread(
            target=xbot_stream._lease_loop,
            kwargs={
                "store": FakeStore(),
                "lease": lease,
                "lease_name": lease.lease_name,
                "owner": "o",
                "ttl": 0.2,
                "stop_event": stop,
                "lease_lost": lost,
                "active_response": {"resp": None},
                "response_lock": threading.Lock(),
            },
            daemon=True,
        )
        th.start()
        time.sleep(0.35)
        stop.set()
        th.join(timeout=2)
        self.assertGreaterEqual(len(calls), 1)
        self.assertFalse(lost.is_set())
        stop2 = threading.Event()
        lost2 = threading.Event()
        th2 = threading.Thread(
            target=xbot_stream._lease_loop,
            kwargs={
                "store": FakeStore(fail=True),
                "lease": lease,
                "lease_name": lease.lease_name,
                "owner": "o",
                "ttl": 0.2,
                "stop_event": stop2,
                "lease_lost": lost2,
                "active_response": {"resp": None},
                "response_lock": threading.Lock(),
            },
            daemon=True,
        )
        th2.start()
        th2.join(timeout=2)
        self.assertTrue(lost2.is_set())
        self.assertTrue(stop2.is_set())

    def test_run_queue_full_audits_and_backs_off_without_printing_payload(self):
        marker = "RAW_TWEET_TEXT_MARKER_424242"
        with mock.patch.dict(
            os.environ, {"XBOT_INGRESS_MAX_PENDING": "1"}, clear=False
        ):
            q = self._queue()
            q.enqueue(_event("e-pre", "8301"), source="webhook")
            q.claim_next("blocked", 10**9)
            line = (
                json.dumps(_event("e-run", "8302", text=marker)) + "\n"
            ).encode()

            class Resp:
                def __enter__(self):
                    return self

                def __exit__(self, *exc):
                    return False

                def __iter__(self):
                    return iter([line])

            sleeps = []
            out = io.StringIO()
            err = io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err), \
                 mock.patch.object(xbot_stream, "_access_token", return_value="app-token"), \
                 mock.patch.object(xbot_stream, "urlopen", side_effect=lambda *a, **k: Resp()), \
                 mock.patch.object(xbot_stream.time, "sleep", side_effect=lambda s: sleeps.append(s)):
                result = xbot_stream.run()
        self.assertEqual(result["stopped"], "backoff_exceeded")
        self.assertEqual(len(sleeps), 6)
        with self._store().read() as conn:
            audits = [dict(r) for r in conn.execute("SELECT * FROM ingress_audit").fetchall()]
        self.assertTrue(
            any(a["action"] == "enqueue_overflow" for a in audits), audits
        )
        self.assertGreaterEqual(q.metrics()["queue_full"], 1)
        self.assertNotIn(marker, out.getvalue())
        self.assertNotIn(marker, err.getvalue())

    def test_run_drains_backlog_and_stops_cleanly_on_stream_failure(self):
        q = self._queue()
        q.enqueue(_event("e-backlog", "8701"), source="webhook")
        seen_results = []
        def fake_handle(norm, cfg, **kwargs):
            return {
                "handled": True, "text": "ok", "in_reply_to": str(norm["tweet_id"]),
                "to": norm["author_username"], "dry_run": False,
            }
        def fake_deliver(*args, **kwargs):
            seen_results.append(kwargs.get("event_uuid") or "")
            return {"success": True, "outcome": "dispatched", "status": "dispatched"}
        with mock.patch.object(xbot_stream, "_access_token", return_value="app-token"), \
             mock.patch.object(xbot_stream, "urlopen", side_effect=URLError("boom")), \
             mock.patch.object(xbot_stream.time, "sleep", side_effect=lambda s: None), \
             mock.patch.object(xbot_events, "handle_event", side_effect=fake_handle), \
             mock.patch.object(xbot_dispatch, "deliver_protected_reply", side_effect=fake_deliver):
            result = xbot_stream.run()
        self.assertEqual(result["stopped"], "backoff_exceeded")
        self.assertEqual(result["handled"], 1)
        with self._store().read() as conn:
            row = dict(conn.execute("SELECT * FROM ingress_events").fetchone())
        self.assertEqual(row["status"], "completed")
        self.assertIn("e-backlog", seen_results)

    def test_worker_maintenance_knob_runs_metrics_and_prune(self):
        q = self._queue()
        calls = {"metrics": 0, "prune": 0, "recover": 0}
        class FakeQueue:
            def recover_expired(self):
                calls["recover"] += 1
                return {"reclaimed": 0, "dead_letter": 0}
            def prune(self):
                calls["prune"] += 1
                return {"completed_pruned": 0}
            def metrics(self):
                calls["metrics"] += 1
                return {"pending": 0, "leased": 0, "dispatching": 0, "dead_letter": 0, "queue_full": 0, "errors": 0, "duplicates": 0}
            def claim_next(self, owner, lease_seconds):
                return None
        stop = threading.Event()
        wake = threading.Event()
        # Run worker loop briefly with a tiny maintenance interval.
        orig_wait = wake.wait
        def fast_wait(timeout=None):
            time.sleep(0.02)
            stop.set()
            return True
        wake.wait = fast_wait
        xbot_stream._worker_loop(
            FakeQueue(), self._store(), self._setup_cfg(),
            owner="w", bot="testbot", settings={}, profile_home=self.td,
            stop_event=stop, wake_event=wake,
            counts={"handled": 0}, counts_lock=threading.Lock(),
            maintenance_interval=0,
        )
        self.assertGreaterEqual(calls["recover"], 1)
        self.assertGreaterEqual(calls["prune"], 1)
        self.assertGreaterEqual(calls["metrics"], 1)

    def test_run_continues_past_validation_rejected_event_without_backoff(self):
        bad = _event("evt-bad-run", "9501")
        bad["data"]["event_type"] = "post.like.create"
        good = _event("evt-good-run", "9502")
        lines = [
            json.dumps(bad).encode() + b"\n",
            json.dumps(good).encode() + b"\n",
        ]

        class Resp:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def __iter__(self):
                return iter(lines)

        sleeps = []
        out = io.StringIO()
        err = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err), \
             mock.patch.object(xbot_stream, "_access_token", return_value="app-token"), \
             mock.patch.object(
                 xbot_stream, "urlopen", side_effect=lambda *a, **k: Resp()
             ), \
             mock.patch.object(
                 xbot_stream.time,
                 "sleep",
                 side_effect=lambda s: sleeps.append(s),
             ), \
             mock.patch.object(
                 xbot_events,
                 "handle_event",
                 return_value={
                     "handled": True,
                     "text": "ok",
                     "in_reply_to": "9502",
                     "to": "alice",
                     "dry_run": False,
                 },
             ), \
             mock.patch.object(
                 xbot_dispatch,
                 "deliver_protected_reply",
                 return_value={
                     "success": True,
                     "outcome": "dispatched",
                     "status": "dispatched",
                 },
             ):
            result = xbot_stream.run(max_events=2)
        self.assertEqual(result["stopped"], "max_events", result)
        self.assertEqual(result["seen"], 2)
        self.assertEqual(result["handled"], 1)
        self.assertEqual(sleeps, [])
        rows = self._event_rows()
        self.assertEqual([str(row["tweet_id"]) for row in rows], ["9502"])
        self.assertEqual(rows[0]["status"], "completed")
        audits = self._audit_rows()
        self.assertTrue(
            any(
                str(a.get("action") or "") == "reject"
                and str(a.get("reason_code") or "") == "unsupported_event_type"
                for a in audits
            ),
            audits,
        )
        self.assertFalse(
            any(
                str(a.get("reason_code") or "") == "enqueue_rejected"
                for a in audits
            ),
            audits,
        )

    def test_standalone_admission_deny_skips_without_hooks(self):
        q = self._queue()
        q.enqueue(
            _event("evt-admission-deny", "9510"), source="webhook"
        )
        cfg = self._setup_cfg()
        with mock.patch.object(
            xbot_xapi, "request", side_effect=AssertionError("X call")
        ), mock.patch.object(
            xbot_xapi, "post_tweet", side_effect=AssertionError("X post")
        ), mock.patch.object(
            xbot_worker, "_fetch_tweet", side_effect=AssertionError("fetch")
        ), mock.patch.object(
            xbot_worker, "generate_reply", side_effect=AssertionError("model")
        ), mock.patch.object(
            xbot_approval,
            "submit_reply_request",
            side_effect=AssertionError("approval"),
        ), mock.patch.object(
            xbot_media, "media_request", side_effect=AssertionError("media")
        ), mock.patch.object(
            xbot_events, "handle_event", side_effect=AssertionError("handle")
        ), mock.patch.object(
            xbot_admission,
            "evaluate",
            return_value={
                "allowed": False,
                "action": "skip",
                "reason_code": "quiet_mode",
            },
        ) as evaluate:
            outcome = xbot_stream._drain_available(
                q,
                self._live_store(),
                cfg,
                owner="standalone",
                bot="testbot",
                settings={},
                profile_home=self.td,
            )
        self.assertEqual(outcome["processed"], 1)
        self.assertEqual(outcome["handled"], 0)
        evaluate.assert_called_once()
        rows = self._event_rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["status"], "skipped")
        self.assertEqual(rows[0]["terminal_reason"], "quiet_mode")
        self.assertEqual(int(rows[0]["dispatch_started"]), 0)
        store = self._live_store()
        self.assertIsNone(store.get_reply_claim("9510"))
        day = xbot_store._utc_day(T0)
        self.assertEqual(store.usage_count("reply", "", day), 0)


class ExpiredClaimRecoveryRegressionTest(Base):
    def test_expired_pre_dispatch_releases_claim_dedupe_and_counters(self):
        q = self._queue()
        fence = self._fence()
        qid = q.enqueue(
            _event("evt-crash-claim", "4401"), source="stream", lease_fence=fence
        )["queue_id"]
        claim = q.claim_next("worker-a", lease_seconds=10)
        self.assertIsNotNone(claim)
        store = self._store()
        # Simulate a crash after _claim_message but before mark_dispatch_started.
        res = store.claim_mention(
            "4401",
            author="alice",
            event_uuid="evt-crash-claim",
            max_day=20,
            max_user_day=5,
            now=self.clock[0],
            lease_queue_id=claim["queue_id"],
            lease_owner=claim["lease_owner"],
            lease_fencing_token=claim["fencing_token"],
        )
        self.assertTrue(res.ok)
        self.assertIsNotNone(store.get_reply_claim("4401"))
        self.assertTrue(store.has_event("evt-crash-claim"))
        day = xbot_store._utc_day(self.clock[0])
        self.assertEqual(store.usage_count("reply", "", day), 1)
        self.clock[0] = T0 + 11
        reclaimed = q.claim_next("worker-b", lease_seconds=10)
        self.assertIsNotNone(reclaimed)
        self.assertEqual(reclaimed["queue_id"], qid)
        self.assertEqual(reclaimed["attempts"], 2)
        self.assertEqual(int(reclaimed["dispatch_started"]), 0)
        self.assertIsNone(store.get_reply_claim("4401"))
        self.assertFalse(store.has_event("evt-crash-claim"))
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "alice", day), 0)


class EventLoggerRegressionTest(Base):
    def test_quote_lookup_failure_does_not_raise_namerror(self):
        store = self._store()
        cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 5,
            "dry_run": False,
            "allow_urls": False,
            "max_images": 0,
            "parent_depth": 0,
        }
        raw = _event("evt-q", "4501")
        raw["data"]["payload"]["referenced_tweets"] = [
            {"type": "quoted", "id": "9999"}
        ]
        norm = xbot_events.normalize_event(raw)
        with mock.patch.object(
            xbot_worker, "_fetch_tweet", side_effect=RuntimeError("temporary boom")
        ), mock.patch.object(xbot_worker, "generate_reply", return_value="ok"):
            result = xbot_events.handle_event(
                norm, cfg, store=store, profile_home=self.td, deliver=False
            )
        self.assertIsInstance(result, dict)


class StoreLockTimeoutRegressionTest(Base):
    def test_store_transaction_defaults_to_busy_timeout(self):
        import fcntl
        lock_path = os.path.join(self.state_dir, ".xbot_store.open.lock")
        os.makedirs(self.state_dir, exist_ok=True)
        holder = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        fcntl.flock(holder, fcntl.LOCK_EX)
        try:
            store = xbot_store.open_store(
                profile_home=self.td,
                state_dir=self.state_dir,
                busy_timeout_ms=50,
                now=lambda: T0,
            )
            # Re-open would block on exclusive lock; test transaction path by
            # holding the shared SQLite writer instead.
        except xbot_store.StoreError:
            pass
        finally:
            fcntl.flock(holder, fcntl.LOCK_UN)
            os.close(holder)
        db = os.path.join(self.state_dir, "xbot.sqlite3")
        store = xbot_store.open_store(
            profile_home=self.td, state_dir=self.state_dir, busy_timeout_ms=50, now=lambda: T0
        )
        conn = sqlite3.connect(db, isolation_level=None)
        conn.execute("BEGIN IMMEDIATE")
        try:
            started = time.monotonic()
            with self.assertRaises(xbot_store.StoreError):
                with store.transaction():
                    pass
            self.assertLess(time.monotonic() - started, 2.0)
        finally:
            conn.execute("ROLLBACK")
            conn.close()


@unittest.skipUnless(HAVE_ADAPTER, "Hermes gateway package is not importable here")
class AdapterRegressionTest(Base):
    def _adapter(self):
        return adapter.XbotAdapter(adapter.PlatformConfig(), profile_home=self.td)

    def _cfg(self, **overrides):
        cfg = {
            "allowlist": ["42"],
            "max_run": 3,
            "max_day": 20,
            "max_user_day": 5,
            "dry_run": False,
            "parent_depth": 0,
            "max_images": 0,
            "video_frames": 0,
            "allow_urls": False,
        }
        cfg.update(overrides)
        return cfg

    def test_poll_once_leaves_rows_pending_not_terminal(self):
        instance = self._adapter()
        data = {
            "data": [self._poll_mention("9001")],
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }
        with mock.patch.object(adapter.xbot_worker, "load_config", return_value=self._cfg()), \
             mock.patch.object(adapter, "check_requirements", return_value=True), \
             mock.patch.object(adapter.xbot_xapi, "get_mentions", return_value=_mention_page(data)), \
             mock.patch.object(adapter.xbot_worker, "owner_thread_check", return_value=(True, "")), \
             mock.patch.object(instance, "_download_media", return_value=[]):
            events = instance._poll_once()
        self.assertEqual(len(events), 1)
        with self._store().read() as conn:
            rows = [dict(r) for r in conn.execute("SELECT * FROM ingress_events").fetchall()]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["status"], "pending")
        self.assertEqual(rows[0]["dispatch_started"], 0)
        self.assertEqual(rows[0]["attempts"], 0)

    def test_adapter_transient_hydration_failure_retries_then_dead_letters(self):
        with mock.patch.dict(os.environ, {"XBOT_INGRESS_MAX_ATTEMPTS": "1"}, clear=False):
            instance = self._adapter()
            raw = _event("e-tr", "9101")
            del raw["data"]["includes"]["users"]
            raw["data"]["payload"]["referenced_tweets"] = [
                {"type": "replied_to", "id": "9991"}
            ]
            with mock.patch.object(adapter.xbot_worker, "load_config", return_value=self._cfg()), \
                 mock.patch.object(adapter, "check_requirements", return_value=True), \
                 mock.patch.object(adapter.xbot_worker, "_fetch_tweet", side_effect=xbot_xapi.XApiError("temporary", status=503)):
                asyncio.run(instance._process_stream_event(raw))
            with self._store().read() as conn:
                row = dict(conn.execute("SELECT * FROM ingress_events").fetchone())
            self.assertEqual(row["status"], "dead_letter")
            self.assertEqual(row["terminal_reason"], "max_attempts_exhausted")

    def test_adapter_permanent_hydration_failure_is_skipped(self):
        instance = self._adapter()
        raw = _event("e-pm", "9102")
        del raw["data"]["includes"]["users"]
        raw["data"]["payload"]["referenced_tweets"] = [
            {"type": "replied_to", "id": "9992"}
        ]
        with mock.patch.object(adapter.xbot_worker, "load_config", return_value=self._cfg()), \
             mock.patch.object(adapter, "check_requirements", return_value=True), \
             mock.patch.object(adapter.xbot_worker, "_fetch_tweet", side_effect=xbot_xapi.XApiError("not found", status=404)):
            asyncio.run(instance._process_stream_event(raw))
        with self._store().read() as conn:
            row = dict(conn.execute("SELECT * FROM ingress_events").fetchone())
        self.assertEqual(row["status"], "skipped")
        self.assertEqual(row["terminal_reason"], "hydrate_failed")

    def test_mark_dispatch_store_error_releases_pre_dispatch_claim(self):
        instance = self._adapter()
        instance.handle_message = mock.AsyncMock()
        raw = _event("e-markfail", "9201")
        with mock.patch.object(adapter, "check_requirements", return_value=True), \
             mock.patch.object(adapter.xbot_worker, "load_config", return_value=self._cfg()), \
             mock.patch.object(
                 xbot_ingress.IngressQueue,
                 "mark_dispatch_started",
                 side_effect=xbot_store.StoreError("lock timeout"),
             ):
            asyncio.run(instance._process_stream_event(raw))
        instance.handle_message.assert_not_awaited()
        store = self._store()
        self.assertIsNone(store.get_reply_claim("9201"))
        self.assertFalse(store.has_event("e-markfail"))
        day = xbot_store._utc_day(store.now())
        self.assertEqual(store.usage_count("reply", "", day), 0)
        with store.read() as conn:
            row = dict(conn.execute("SELECT * FROM ingress_events").fetchone())
        self.assertEqual(row["status"], "pending")
        self.assertEqual(int(row["dispatch_started"]), 0)
        self.assertEqual(row["attempts"], 1)

    def test_disconnect_flushes_runtime_status_writer(self):
        instance = self._adapter()

        async def fake_poll():
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                raise

        flush = mock.AsyncMock()
        status_module = types.ModuleType("gateway.status")
        status_module.publish_runtime_status = mock.Mock(return_value=0)
        status_module.flush_runtime_status_async = flush
        status_module.flush_runtime_status = mock.Mock()
        with mock.patch.object(adapter, "check_requirements", return_value=True), \
             mock.patch.object(adapter.xbot_oauth2, "has_user_token", return_value=True), \
             mock.patch.object(adapter.xbot_oauth2, "has_app_bearer_token", return_value=False), \
             mock.patch.object(instance, "_poll_loop", side_effect=fake_poll), \
             mock.patch.dict(sys.modules, {"gateway.status": status_module}), \
             mock.patch.dict(os.environ, {"XBOT_TRIGGER_MODE": "stream"}, clear=False):
            async def go():
                await instance.connect()
                await instance.disconnect()

            asyncio.run(go())
        flush.assert_awaited_once()

    def test_renew_and_worker_tasks_fail_closed_on_store_errors(self):
        instance = self._adapter()
        stop = threading.Event()
        lost_lease = types.SimpleNamespace(lease_name="stream_leader:999", owner="o", fencing_token=1)
        class FailingStore:
            def renew_lease(self, *args, **kwargs):
                raise xbot_store.StoreError("lock timeout")
        class FakeResp:
            closed = False
            def close(self):
                self.closed = True
        fake_resp = FakeResp()
        instance._active_stream_response = fake_resp
        async def run_renew():
            task = asyncio.create_task(
                instance._stream_lease_renew_loop(
                    FailingStore(), "stream_leader:999", "o", lost_lease, 0.1, stop
                )
            )
            await asyncio.wait_for(task, timeout=1.0)
            return stop.is_set()
        self.assertTrue(asyncio.run(run_renew()))
        self.assertTrue(fake_resp.closed)
        self.assertIsNone(instance._active_stream_response)

        stop2 = threading.Event()
        store = self._store()
        q = instance._ingress_queue(store)
        with mock.patch.object(adapter.xbot_worker, "load_config", side_effect=xbot_store.StoreError("store error")):
            async def run_worker():
                task = asyncio.create_task(
                    instance._stream_ingest_worker(store, q, "o", stop2)
                )
                await asyncio.wait_for(task, timeout=1.0)
                return stop2.is_set()
            self.assertTrue(asyncio.run(run_worker()))

    def test_lease_lost_before_mark_does_not_release_claim(self):
        instance = self._adapter()
        instance.handle_message = mock.AsyncMock()
        raw = _event("e-lease-lost-mark", "9251")
        created = {}

        def fake_claim(tweet_id, author, event_uuid="", lease=None):
            store = self._store()
            res = store.claim_mention(
                tweet_id,
                author=author,
                event_uuid=event_uuid,
                max_day=20,
                max_user_day=5,
                lease_queue_id=lease[0],
                lease_owner=lease[1],
                lease_fencing_token=lease[2],
            )
            created["lease"] = lease
            return bool(res.ok)

        with mock.patch.object(adapter, "check_requirements", return_value=True), \
             mock.patch.object(adapter.xbot_worker, "load_config", return_value=self._cfg()), \
             mock.patch.object(instance, "_claim_message", side_effect=fake_claim), \
             mock.patch.object(instance, "_release_claim") as release, \
             mock.patch.object(
                 xbot_ingress.IngressQueue,
                 "mark_dispatch_started",
                 return_value=False,
             ):
            asyncio.run(instance._process_stream_event(raw))
        release.assert_not_called()
        instance.handle_message.assert_not_awaited()
        store = self._store()
        claim = store.get_reply_claim("9251")
        self.assertIsNotNone(claim)
        qid, owner, token = created["lease"]
        self.assertEqual(int(claim["lease_queue_id"]), int(qid))
        self.assertEqual(claim["lease_owner"], owner)
        self.assertEqual(int(claim["lease_fencing_token"]), int(token))

    def test_queue_notice_suppression_releases_bound_claim_with_active_lease(self):
        instance = self._adapter()
        notice = (
            "⚠️ Hermes refused this message (invalid_params), so it was not saved "
            "or answered. Ask the operator to check gateway.log."
        )
        sent = []

        async def fake_handle(message):
            sent.append(
                await instance.send(
                    "1", notice, reply_to=str(message.message_id)
                )
            )

        instance.handle_message = mock.AsyncMock(side_effect=fake_handle)
        raw = _event("e-notice-9301", "9301")
        with mock.patch.object(adapter, "check_requirements", return_value=True), \
             mock.patch.object(
                 adapter.xbot_worker, "load_config", return_value=self._cfg()
             ), \
             mock.patch.object(adapter.xbot_xapi, "post_tweet") as post:
            asyncio.run(instance._process_stream_event(raw))
        post.assert_not_called()
        self.assertEqual(len(sent), 1)
        self.assertTrue(sent[0].success)
        self.assertEqual(sent[0].message_id, "suppressed")
        store = xbot_store.open_store(
            profile_home=self.td, state_dir=self.state_dir
        )
        self.assertIsNone(store.get_reply_claim("9301"))
        self.assertFalse(store.has_event("e-notice-9301"))
        day = xbot_store._utc_day(store.now())
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "alice", day), 0)
        with store.read() as conn:
            row = dict(conn.execute("SELECT * FROM ingress_events").fetchone())
        self.assertEqual(row["status"], "completed")
        self.assertEqual(int(row["dispatch_started"]), 1)

    def test_notice_release_rejects_mismatched_active_dispatch_lease(self):
        instance = self._adapter()
        store = xbot_store.open_store(
            profile_home=self.td, state_dir=self.state_dir
        )
        q = xbot_ingress.IngressQueue(
            profile_home=self.td, store=store, settings={}
        )
        q.enqueue(_event("e-notice-9302", "9302"), source="webhook")
        claim = q.claim_next("worker-a", lease_seconds=60)
        self.assertIsNotNone(claim)
        res = store.claim_mention(
            "9302",
            author="alice",
            event_uuid="e-notice-9302",
            max_day=20,
            max_user_day=5,
            now=store.now(),
            lease_queue_id=claim["queue_id"],
            lease_owner=claim["lease_owner"],
            lease_fencing_token=claim["fencing_token"],
        )
        self.assertTrue(res.ok, res)
        self.assertTrue(
            q.mark_dispatch_started(
                claim["queue_id"],
                claim["lease_owner"],
                claim["fencing_token"],
            )
        )
        before = store.get_reply_claim("9302")
        day = xbot_store._utc_day(store.now())
        notice = (
            "⚠️ Hermes refused this message (invalid_params), so it was not saved "
            "or answered. Ask the operator to check gateway.log."
        )
        wrong = (
            claim["queue_id"],
            "worker-intruder",
            int(claim["fencing_token"]) + 1,
        )
        with mock.patch.object(
            adapter.xbot_worker, "load_config", return_value=self._cfg()
        ), mock.patch.object(adapter.xbot_xapi, "post_tweet") as post:
            with instance._use_dispatch_lease("9302", wrong):
                result = asyncio.run(
                    instance.send("1", notice, reply_to="9302")
                )
        post.assert_not_called()
        self.assertEqual(result.message_id, "suppressed")
        self.assertEqual(store.get_reply_claim("9302"), before)
        self.assertEqual(store.usage_count("reply", "", day), 1)
        self.assertTrue(store.has_event("e-notice-9302"))


@unittest.skipUnless(HAVE_ADAPTER, "Hermes gateway package is not importable here")
class AdapterDispatchLifecycleRegressionTest(Base):
    def _adapter(self):
        return adapter.XbotAdapter(adapter.PlatformConfig(), profile_home=self.td)

    def _cfg(self, **overrides):
        cfg = {
            "allowlist": ["42"],
            "max_run": 3,
            "max_day": 20,
            "max_user_day": 5,
            "dry_run": False,
            "parent_depth": 0,
            "max_images": 0,
            "video_frames": 0,
            "allow_urls": False,
        }
        cfg.update(overrides)
        return cfg

    @contextlib.contextmanager
    def _drain_env(
        self,
        instance,
        q,
        store,
        cfg,
        *,
        ingress_cfg=None,
        post_side_effect=None,
    ):
        post_kwargs = (
            {"side_effect": post_side_effect}
            if post_side_effect is not None
            else {"side_effect": AssertionError("unexpected X post")}
        )
        ingress_cfg = ingress_cfg or {
            "claim_lease_seconds": 2,
            "stream_lease_seconds": 2,
            "metrics_interval_seconds": 60,
        }
        with mock.patch.object(instance, "_state_store", return_value=store), \
             mock.patch.object(instance, "_ingress_queue", return_value=q), \
             mock.patch.object(
                 instance, "_ingress_cfg", return_value=ingress_cfg
             ), \
             mock.patch.object(
                 adapter.xbot_worker, "load_config", return_value=cfg
             ), \
             mock.patch.object(adapter, "check_requirements", return_value=True), \
             mock.patch.object(
                 adapter, "_claim_renew_interval", return_value=0.02
             ), \
             mock.patch.object(
                 xbot_admission,
                 "evaluate",
                 return_value={"allowed": True, "action": "proceed"},
             ), \
             mock.patch.object(
                 adapter.xbot_xapi, "post_tweet", **post_kwargs
             ) as post, \
             mock.patch.object(
                 adapter.xbot_xapi,
                 "request",
                 side_effect=AssertionError("unexpected X request"),
             ) as request:
            yield post, request

    def _wait_stamp(self, cond, calls, target):
        with cond:
            return cond.wait_for(
                lambda: any(
                    stamp == target and ok for stamp, ok in calls
                ),
                timeout=2.0,
            )

    def test_long_turn_outliving_claim_lease_renews_and_completes(self):
        cfg = self._cfg()
        store = self._live_store()
        q = self._live_queue(store)
        fence = self._fence()
        qid = q.enqueue(
            _event("evt-long-9401", "9401"), source="stream", lease_fence=fence
        )["queue_id"]
        instance = self._adapter()
        clock_lock = threading.Lock()
        renew_calls = []
        renew_cond = threading.Condition()
        orig_renew = q.renew

        def counted_renew(qid_arg, owner, token, lease_seconds=None):
            with clock_lock:
                stamp = self.clock[0]
                result = orig_renew(qid_arg, owner, token, 2)
            with renew_cond:
                renew_calls.append((stamp, result))
                renew_cond.notify_all()
            return result

        async def long_handle(message):
            with clock_lock:
                self.clock[0] = T0 + 1
            self.assertTrue(
                await asyncio.to_thread(
                    self._wait_stamp, renew_cond, renew_calls, T0 + 1
                ),
                renew_calls,
            )
            with clock_lock:
                self.clock[0] = T0 + 2
            self.assertTrue(
                await asyncio.to_thread(
                    self._wait_stamp, renew_cond, renew_calls, T0 + 2
                ),
                renew_calls,
            )
            with clock_lock:
                recovered = q.recover_expired()
            self.assertEqual(recovered["dead_letter"], 0)

        instance.handle_message = mock.AsyncMock(side_effect=long_handle)
        with self._drain_env(instance, q, store, cfg), \
             mock.patch.object(q, "renew", side_effect=counted_renew):
            result = asyncio.run(
                instance._drain_ingress_queue(q, store, cfg, max_items=1)
            )
        self.assertEqual(result, 1)
        instance.handle_message.assert_awaited_once()
        row = self._event_row(qid)
        self.assertEqual(row["status"], "completed")
        self.assertEqual(row["terminal_reason"], "dispatched")
        self.assertEqual(int(row["dispatch_started"]), 1)
        audits = self._audit_rows()
        self.assertFalse(
            any(
                str(a.get("reason_code") or "") == "dispatch_outcome_unknown"
                for a in audits
            ),
            audits,
        )
        self.assertTrue(
            any(str(a.get("action") or "") == "complete" for a in audits),
            audits,
        )
        self.assertTrue(
            any(stamp == T0 + 1 and ok for stamp, ok in renew_calls),
            renew_calls,
        )
        self.assertTrue(
            any(stamp == T0 + 2 and ok for stamp, ok in renew_calls),
            renew_calls,
        )

    def test_failed_complete_cas_is_not_counted_as_dispatched(self):
        cfg = self._cfg()
        store = self._live_store()
        q = self._live_queue(store)
        fence = self._fence()
        qid = q.enqueue(
            _event("evt-complete-false", "9402"),
            source="stream",
            lease_fence=fence,
        )["queue_id"]
        instance = self._adapter()
        instance.handle_message = mock.AsyncMock()
        with self._drain_env(instance, q, store, cfg), \
             mock.patch.object(q, "complete", return_value=False):
            result = asyncio.run(
                instance._drain_ingress_queue(q, store, cfg, max_items=1)
            )
        self.assertEqual(result, 0)
        instance.handle_message.assert_awaited_once()
        row = self._event_row(qid)
        self.assertEqual(row["status"], "leased")
        self.assertEqual(int(row["dispatch_started"]), 1)

    def test_pre_send_turn_error_releases_claim_and_retries(self):
        cfg = self._cfg()
        store = self._live_store()
        q = self._live_queue(store)
        fence = self._fence()
        qid = q.enqueue(
            _event("evt-pre-send-9403", "9403"),
            source="stream",
            lease_fence=fence,
        )["queue_id"]
        instance = self._adapter()
        instance.handle_message = mock.AsyncMock(
            side_effect=RuntimeError("model provider 503 before any send")
        )
        with self._drain_env(instance, q, store, cfg) as (post, _request):
            result = asyncio.run(
                instance._drain_ingress_queue(q, store, cfg, max_items=1)
            )
        self.assertEqual(result, 0)
        post.assert_not_called()
        instance.handle_message.assert_awaited_once()
        row = self._event_row(qid)
        self.assertEqual(row["status"], "pending")
        self.assertEqual(int(row["dispatch_started"]), 0)
        self.assertEqual(int(row["attempts"]), 1)
        self.assertEqual(row["terminal_reason"], "")
        self.assertGreater(int(row["available_at"]), T0)
        self.assertIn("503", str(row["last_error"]))
        self.assertIsNone(store.get_reply_claim("9403"))
        self.assertFalse(store.has_event("evt-pre-send-9403"))
        day = xbot_store._utc_day(T0)
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "alice", day), 0)
        audits = self._audit_rows()
        self.assertFalse(
            any(str(a.get("action") or "") == "dead_letter" for a in audits),
            audits,
        )
        self.assertTrue(
            any(
                str(a.get("reason_code") or "") == "retry_scheduled"
                for a in audits
            ),
            audits,
        )

    def test_pre_send_deterministic_turn_error_skips_and_releases_claim(self):
        cfg = self._cfg()
        store = self._live_store()
        q = self._live_queue(store)
        fence = self._fence()
        qid = q.enqueue(
            _event("evt-pre-send-deterministic", "9404"),
            source="stream",
            lease_fence=fence,
        )["queue_id"]
        instance = self._adapter()
        instance.handle_message = mock.AsyncMock(
            side_effect=RuntimeError("invalid request schema")
        )
        with self._drain_env(instance, q, store, cfg) as (post, _request):
            result = asyncio.run(
                instance._drain_ingress_queue(q, store, cfg, max_items=1)
            )
        self.assertEqual(result, 0)
        post.assert_not_called()
        row = self._event_row(qid)
        self.assertEqual(row["status"], "skipped")
        self.assertIn("invalid request schema", str(row["terminal_reason"]))
        self.assertIsNone(store.get_reply_claim("9404"))
        day = xbot_store._utc_day(T0)
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "alice", day), 0)
        audits = self._audit_rows()
        self.assertFalse(
            any(str(a.get("action") or "") == "dead_letter" for a in audits),
            audits,
        )

    def test_pre_send_cancellation_releases_claim_and_retries(self):
        cfg = self._cfg()
        store = self._live_store()
        q = self._live_queue(store)
        fence = self._fence()
        qid = q.enqueue(
            _event("evt-pre-send-cancel", "9405"),
            source="stream",
            lease_fence=fence,
        )["queue_id"]
        instance = self._adapter()

        async def cancelled(message):
            raise asyncio.CancelledError()

        instance.handle_message = cancelled
        with self._drain_env(instance, q, store, cfg) as (post, _request):
            with self.assertRaises(asyncio.CancelledError):
                asyncio.run(
                    instance._drain_ingress_queue(q, store, cfg, max_items=1)
                )
        post.assert_not_called()
        row = self._event_row(qid)
        self.assertEqual(row["status"], "pending")
        self.assertEqual(int(row["dispatch_started"]), 0)
        self.assertEqual(int(row["attempts"]), 1)
        self.assertIsNone(store.get_reply_claim("9405"))
        day = xbot_store._utc_day(T0)
        self.assertEqual(store.usage_count("reply", "", day), 0)
        audits = self._audit_rows()
        self.assertFalse(
            any(str(a.get("action") or "") == "dead_letter" for a in audits),
            audits,
        )

    def test_turn_error_after_public_write_attempt_is_terminal_unknown(self):
        cfg = self._cfg()
        store = self._live_store()
        q = self._live_queue(store)
        fence = self._fence()
        qid = q.enqueue(
            _event("evt-post-attempt", "9406"),
            source="stream",
            lease_fence=fence,
        )["queue_id"]
        instance = self._adapter()

        async def handle_after_send_claim(message):
            ok, reason = store.ensure_send_claim(
                "9406",
                author="alice",
                max_day=20,
                max_user_day=5,
                event_uuid="evt-post-attempt",
            )
            self.assertTrue(ok, reason)
            raise RuntimeError("post failed after send claim 503")

        instance.handle_message = handle_after_send_claim
        with self._drain_env(instance, q, store, cfg) as (post, _request):
            result = asyncio.run(
                instance._drain_ingress_queue(q, store, cfg, max_items=1)
            )
        self.assertEqual(result, 0)
        post.assert_not_called()
        row = self._event_row(qid)
        self.assertEqual(row["status"], "dead_letter")
        self.assertEqual(row["terminal_reason"], "dispatch_outcome_unknown")
        self.assertEqual(int(row["dispatch_started"]), 1)
        claim = store.get_reply_claim("9406")
        self.assertIsNotNone(claim)
        self.assertEqual(int(claim["send_started"]), 1)
        day = xbot_store._utc_day(T0)
        self.assertEqual(store.usage_count("reply", "", day), 1)

    def test_pre_dispatch_renew_false_error_and_stop_abort_before_dispatch(self):
        cfg = self._cfg()
        for index, mode in enumerate(("raise", "false", "stop")):
            with self.subTest(mode=mode):
                store = self._live_store()
                q = self._live_queue(store)
                fence = self._fence()
                tweet_id = str(9500 + index)
                event_uuid = f"evt-renew-{mode}"
                qid = q.enqueue(
                    _event(event_uuid, tweet_id),
                    source="stream",
                    lease_fence=fence,
                )["queue_id"]
                instance = self._adapter()
                instance.handle_message = mock.AsyncMock()
                stop = threading.Event()
                orig_prepare = instance._prepare_ingress_claim
                renew_calls = []
                orig_renew = q.renew

                def slow_prepare(claim, cfg_arg, store_arg):
                    if mode == "stop":
                        stop.set()
                    time.sleep(0.15)
                    return orig_prepare(claim, cfg_arg, store_arg)

                def renew_behavior(*args, **kwargs):
                    renew_calls.append(self.clock[0])
                    if mode == "raise":
                        raise xbot_store.StoreError("lock timeout")
                    if mode == "false":
                        return False
                    return orig_renew(*args, **kwargs)

                with mock.patch.object(
                    instance, "_prepare_ingress_claim", side_effect=slow_prepare
                ), mock.patch.object(
                    q, "renew", side_effect=renew_behavior
                ):
                    with self._drain_env(instance, q, store, cfg) as (post, _):
                        result = asyncio.run(
                            instance._drain_ingress_queue(
                                q,
                                store,
                                cfg,
                                max_items=1,
                                stop_event=stop,
                            )
                        )
                self.assertEqual(result, 0)
                post.assert_not_called()
                instance.handle_message.assert_not_awaited()
                row = self._event_row(qid)
                if mode == "stop":
                    self.assertEqual(row["status"], "pending")
                    self.assertEqual(row["terminal_reason"], "")
                    self.assertGreater(int(row["attempts"]), 0)
                else:
                    self.assertEqual(row["status"], "leased")
                self.assertEqual(int(row["dispatch_started"]), 0)
                self.assertEqual(int(row["attempts"]), 1)
                self.assertIsNone(store.get_reply_claim(tweet_id))
                if mode in ("raise", "false"):
                    self.assertGreaterEqual(len(renew_calls), 1)
                if mode == "raise":
                    audits = self._audit_rows()
                    self.assertTrue(
                        any(
                            str(a.get("reason_code") or "")
                            == "claim_renew_error"
                            and int(a.get("queue_id") or 0) == int(qid)
                            for a in audits
                        ),
                        audits,
                    )

    def test_adapter_admission_deny_skips_all_payload_kinds_without_hooks(self):
        store = self._live_store()
        q = self._live_queue(store)
        fence = self._fence()
        q.enqueue(
            _event("evt-deny-stream", "9701"),
            source="stream",
            lease_fence=fence,
        )
        q.ingest_poll_page(
            self._poll_page([self._poll_mention("9702")]), source="poll"
        )
        instance = self._adapter()
        instance.handle_message = mock.AsyncMock()
        with mock.patch.object(instance, "_state_store", return_value=store), \
             mock.patch.object(
                 instance,
                 "_ingress_cfg",
                 return_value={
                     "claim_lease_seconds": 120,
                     "stream_lease_seconds": 30,
                     "metrics_interval_seconds": 60,
                 },
             ), \
             mock.patch.object(
                 xbot_worker, "load_config", return_value=self._cfg()
             ), \
             mock.patch.object(adapter, "check_requirements", return_value=True), \
             mock.patch.object(
                 xbot_admission,
                 "evaluate",
                 return_value={
                     "allowed": False,
                     "action": "skip",
                     "reason_code": "quiet_mode",
                 },
             ) as evaluate, \
             mock.patch.object(
                 xbot_xapi, "request", side_effect=AssertionError("X call")
             ), \
             mock.patch.object(
                 xbot_xapi, "post_tweet", side_effect=AssertionError("X post")
             ), \
             mock.patch.object(
                 xbot_worker, "_fetch_tweet", side_effect=AssertionError("fetch")
             ), \
             mock.patch.object(
                 xbot_worker, "generate_reply", side_effect=AssertionError("model")
             ), \
             mock.patch.object(
                 xbot_approval,
                 "submit_reply_request",
                 side_effect=AssertionError("approval"),
             ), \
             mock.patch.object(
                 xbot_media, "media_request", side_effect=AssertionError("media")
             ):
            processed = asyncio.run(
                instance._drain_ingress_queue(
                    q, store, self._cfg(), max_items=2
                )
            )
        self.assertEqual(processed, 0)
        instance.handle_message.assert_not_awaited()
        self.assertEqual(evaluate.call_count, 2)
        rows = self._event_rows()
        self.assertEqual(len(rows), 2)
        for row in rows:
            self.assertEqual(row["status"], "skipped")
            self.assertEqual(row["terminal_reason"], "quiet_mode")
            self.assertEqual(int(row["dispatch_started"]), 0)
        self.assertIsNone(store.get_reply_claim("9701"))
        self.assertIsNone(store.get_reply_claim("9702"))
        day = xbot_store._utc_day(T0)
        self.assertEqual(store.usage_count("reply", "", day), 0)

    def test_adapter_stream_loop_continues_after_validation_reject(self):
        store = self._live_store()
        q = self._live_queue(store)
        instance = self._adapter()
        bad = _event("evt-bad-stream", "9601")
        bad["data"]["event_type"] = "post.like.create"
        good = _event("evt-good-stream", "9602")
        errors = []

        def fake_read(
            enqueue, stop_event, idle_timeout=None, on_connected=None, on_reject=None
        ):
            try:
                enqueue(bad)
                enqueue(good)
            except Exception as exc:  # noqa: BLE001 - recorded for assertion
                errors.append(exc)
            finally:
                stop_event.set()
            return 2

        async def idle(*args, **kwargs):
            await asyncio.sleep(3600)

        with mock.patch.object(store, "renew_lease"), \
             mock.patch.object(instance, "_state_store", return_value=store), \
             mock.patch.object(instance, "_ingress_queue", return_value=q), \
             mock.patch.object(
                 instance,
                 "_ingress_cfg",
                 return_value={
                     "stream_lease_seconds": 30,
                     "claim_lease_seconds": 120,
                     "metrics_interval_seconds": 60,
                 },
             ), \
             mock.patch.object(
                 instance, "_stream_ingest_worker", side_effect=idle
             ), \
             mock.patch.object(
                 instance, "_stream_lease_renew_loop", side_effect=idle
             ), \
             mock.patch.object(
                 instance, "_poll_reconcile_loop", side_effect=idle
             ), \
             mock.patch.object(
                 instance, "_ingress_maintenance_loop", side_effect=idle
             ), \
             mock.patch.object(
                 instance, "_read_stream_once", side_effect=fake_read
             ):
            asyncio.run(instance._stream_loop())
        self.assertEqual(errors, [])
        rows = self._event_rows()
        self.assertEqual([str(row["tweet_id"]) for row in rows], ["9602"])
        self.assertEqual(rows[0]["status"], "pending")
        audits = self._audit_rows()
        self.assertTrue(
            any(
                str(a.get("action") or "") == "reject"
                and str(a.get("reason_code") or "") == "unsupported_event_type"
                for a in audits
            ),
            audits,
        )
        self.assertFalse(
            any(
                str(a.get("reason_code") or "") == "enqueue_rejected"
                for a in audits
            ),
            audits,
        )

    def test_adapter_stream_loop_stops_on_fence_reject_without_extra_audit(self):
        store = self._live_store()
        q = self._live_queue(store)
        instance = self._adapter()
        good = _event("evt-good-fence", "9603")
        errors = []
        seen_stop = []

        def fake_read(
            enqueue, stop_event, idle_timeout=None, on_connected=None, on_reject=None
        ):
            seen_stop.append(stop_event)
            lease_name = xbot_ingress.stream_lease_name()
            with store.read() as conn:
                row = conn.execute(
                    "SELECT owner, fencing_token FROM leases"
                    " WHERE profile_id=? AND lease_name=?",
                    (store.profile_id, lease_name),
                ).fetchone()
            store.release_lease(
                lease_name,
                str(row["owner"]),
                int(row["fencing_token"]),
            )
            try:
                enqueue(good)
            except Exception as exc:  # noqa: BLE001 - recorded for assertion
                errors.append(exc)
            finally:
                stop_event.set()
            return 1

        async def idle(*args, **kwargs):
            await asyncio.sleep(3600)

        with mock.patch.object(store, "renew_lease"), \
             mock.patch.object(instance, "_state_store", return_value=store), \
             mock.patch.object(instance, "_ingress_queue", return_value=q), \
             mock.patch.object(
                 instance,
                 "_ingress_cfg",
                 return_value={
                     "stream_lease_seconds": 30,
                     "claim_lease_seconds": 120,
                     "metrics_interval_seconds": 60,
                 },
             ), \
             mock.patch.object(
                 instance, "_stream_ingest_worker", side_effect=idle
             ), \
             mock.patch.object(
                 instance, "_stream_lease_renew_loop", side_effect=idle
             ), \
             mock.patch.object(
                 instance, "_poll_reconcile_loop", side_effect=idle
             ), \
             mock.patch.object(
                 instance, "_ingress_maintenance_loop", side_effect=idle
             ), \
             mock.patch.object(
                 instance, "_read_stream_once", side_effect=fake_read
             ):
            asyncio.run(instance._stream_loop())
        self.assertEqual(len(errors), 1)
        self.assertIn("stream enqueue rejected", str(errors[0]))
        self.assertTrue(seen_stop and seen_stop[0].is_set())
        self.assertEqual(self._event_rows(), [])
        audits = self._audit_rows()
        self.assertTrue(
            any(
                str(a.get("action") or "") == "stale_lease"
                and str(a.get("reason_code") or "") == "stale_lease_fence"
                for a in audits
            ),
            audits,
        )
        self.assertFalse(
            any(
                str(a.get("reason_code") or "") == "enqueue_rejected"
                for a in audits
            ),
            audits,
        )

    def test_legacy_process_stream_event_renews_leader_during_long_drain(self):
        cfg = self._cfg()
        store = self._live_store()
        q = self._live_queue(store)
        instance = self._adapter()
        clock_lock = threading.Lock()
        renew_calls = []
        renew_cond = threading.Condition()
        orig_renew = store.renew_lease

        def counted_renew(lease_name, owner, token, ttl, now=None):
            with clock_lock:
                stamp = self.clock[0]
                result = orig_renew(lease_name, owner, token, ttl, now=now)
            with renew_cond:
                renew_calls.append((stamp, result is not None))
                renew_cond.notify_all()
            return result

        async def long_handle(message):
            with clock_lock:
                self.clock[0] = T0 + 1
            self.assertTrue(
                await asyncio.to_thread(
                    self._wait_stamp, renew_cond, renew_calls, T0 + 1
                ),
                renew_calls,
            )
            with clock_lock:
                self.clock[0] = T0 + 2
            self.assertTrue(
                await asyncio.to_thread(
                    self._wait_stamp, renew_cond, renew_calls, T0 + 2
                ),
                renew_calls,
            )
            with clock_lock:
                with store.read() as conn:
                    row = conn.execute(
                        "SELECT owner, expires_at FROM leases"
                        " WHERE profile_id=? AND lease_name=?",
                        (
                            store.profile_id,
                            xbot_ingress.stream_lease_name(),
                        ),
                    ).fetchone()
                self.assertIsNotNone(row)
                self.assertEqual(str(row["owner"]), instance._ingress_owner)
                self.assertGreater(int(row["expires_at"]), self.clock[0])
                self.assertIsNone(
                    store.acquire_lease(
                        xbot_ingress.stream_lease_name(),
                        "other-leader",
                        2,
                    )
                )

        instance.handle_message = mock.AsyncMock(side_effect=long_handle)
        with self._drain_env(
            instance,
            q,
            store,
            cfg,
            ingress_cfg={
                "claim_lease_seconds": 120,
                "stream_lease_seconds": 2,
                "metrics_interval_seconds": 60,
            },
        ), mock.patch.object(
            adapter, "_stream_renew_interval", return_value=0.02
        ), mock.patch.object(
            store, "renew_lease", side_effect=counted_renew
        ):
            asyncio.run(
                instance._process_stream_event(
                    _event("evt-leader-long", "9801")
                )
            )
        rows = self._event_rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["status"], "completed")
        instance.handle_message.assert_awaited_once()
        self.assertTrue(
            any(stamp == T0 + 1 and ok for stamp, ok in renew_calls),
            renew_calls,
        )
        self.assertTrue(
            any(stamp == T0 + 2 and ok for stamp, ok in renew_calls),
            renew_calls,
        )
        with store.read() as conn:
            lease_row = conn.execute(
                "SELECT 1 FROM leases WHERE profile_id=? AND lease_name=?",
                (store.profile_id, xbot_ingress.stream_lease_name()),
            ).fetchone()
        self.assertIsNone(lease_row)
        audits = self._audit_rows()
        self.assertFalse(
            any(
                str(a.get("reason_code") or "") == "dispatch_outcome_unknown"
                for a in audits
            ),
            audits,
        )


class FencedPreDispatchClaimRegressionTest(Base):
    def test_stale_owner_cannot_delete_reassigned_claim_counters_or_dedupe(self):
        q = self._queue()
        fence = self._fence()
        qid = q.enqueue(
            _event("evt-fence-7001", "7001"), source="stream", lease_fence=fence
        )["queue_id"]
        claim_a = q.claim_next("worker-a", lease_seconds=10)
        token_a = int(claim_a["fencing_token"])
        store = self._store()
        res_a = store.claim_mention(
            "7001",
            author="alice",
            event_uuid="evt-fence-7001",
            max_day=20,
            max_user_day=5,
            now=self.clock[0],
            lease_queue_id=qid,
            lease_owner="worker-a",
            lease_fencing_token=token_a,
        )
        self.assertTrue(res_a.ok, res_a)
        row_a = store.get_reply_claim("7001")
        self.assertEqual(int(row_a["lease_queue_id"]), int(qid))
        self.assertEqual(row_a["lease_owner"], "worker-a")
        self.assertEqual(int(row_a["lease_fencing_token"]), token_a)
        day = xbot_store._utc_day(self.clock[0])
        self.assertEqual(store.usage_count("reply", "", day), 1)

        # Expired stale owner cannot release its own claim without recovery.
        self.clock[0] = T0 + 11
        self.assertFalse(
            store.release_claim(
                "7001",
                event_uuid="evt-fence-7001",
                now=self.clock[0],
                lease_queue_id=qid,
                lease_owner="worker-a",
                lease_fencing_token=token_a,
            )
        )
        self.assertIsNotNone(store.get_reply_claim("7001"))

        # Fenced reclaim releases only the prior lease's claim, then B claims.
        claim_b = q.claim_next("worker-b", lease_seconds=10)
        self.assertIsNotNone(claim_b)
        token_b = int(claim_b["fencing_token"])
        self.assertGreater(token_b, token_a)
        self.assertIsNone(store.get_reply_claim("7001"))
        self.assertFalse(store.has_event("evt-fence-7001"))
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertEqual(store.usage_count("reply", "alice", day), 0)
        res_b = store.claim_mention(
            "7001",
            author="alice",
            event_uuid="evt-fence-7001",
            max_day=20,
            max_user_day=5,
            now=self.clock[0],
            lease_queue_id=qid,
            lease_owner="worker-b",
            lease_fencing_token=token_b,
        )
        self.assertTrue(res_b.ok, res_b)
        before_b = store.get_reply_claim("7001")
        self.assertEqual(before_b["lease_owner"], "worker-b")
        self.assertEqual(store.usage_count("reply", "", day), 1)

        # Stale A: unscoped or A-fenced release cannot delete B's live claim.
        self.assertFalse(
            store.release_claim("7001", event_uuid="evt-fence-7001", now=self.clock[0])
        )
        self.assertFalse(
            store.release_claim(
                "7001",
                event_uuid="evt-fence-7001",
                now=self.clock[0],
                lease_queue_id=qid,
                lease_owner="worker-a",
                lease_fencing_token=token_a,
            )
        )
        self.assertFalse(
            store.release_claim(
                "7001",
                event_uuid="evt-fence-7001",
                now=self.clock[0],
                lease_queue_id=qid,
                lease_owner="worker-b",
                lease_fencing_token=token_a,
            )
        )
        stale_claim = store.claim_mention(
            "7001",
            author="alice",
            event_uuid="evt-fence-7001",
            max_day=20,
            max_user_day=5,
            now=self.clock[0],
            lease_queue_id=qid,
            lease_owner="worker-a",
            lease_fencing_token=token_a,
        )
        self.assertFalse(stale_claim.ok)
        self.assertEqual(stale_claim.reason, "lease_lost")
        after_b = store.get_reply_claim("7001")
        self.assertEqual(after_b, before_b)
        self.assertEqual(int(after_b["send_started"]), 0)
        self.assertTrue(store.has_event("evt-fence-7001"))
        self.assertEqual(store.usage_count("reply", "", day), 1)
        self.assertEqual(store.usage_count("reply", "alice", day), 1)


    def test_queue_lease_release_cannot_delete_other_path_unbound_claim(self):
        q = self._queue()
        fence = self._fence()
        qid = q.enqueue(
            _event("evt-unbound-7002", "7002"), source="stream", lease_fence=fence
        )["queue_id"]
        claim = q.claim_next("worker-a", lease_seconds=10)
        self.assertIsNotNone(claim)
        token = int(claim["fencing_token"])
        store = self._store()
        # Another path creates an unbound claim for the same tweet while the
        # ingress row is active.
        res = store.claim_mention(
            "7002",
            author="alice",
            event_uuid="evt-unbound-7002",
            max_day=20,
            max_user_day=5,
            now=self.clock[0],
        )
        self.assertTrue(res.ok, res)
        day = xbot_store._utc_day(self.clock[0])
        before = store.get_reply_claim("7002")
        self.assertEqual(int(before["lease_queue_id"]), 0)
        self.assertEqual(store.usage_count("reply", "", day), 1)

        # Matching queue lease args must not delete an unbound claim.
        self.assertFalse(
            store.release_claim(
                "7002",
                event_uuid="evt-unbound-7002",
                now=self.clock[0],
                lease_queue_id=qid,
                lease_owner="worker-a",
                lease_fencing_token=token,
            )
        )
        self.assertEqual(store.get_reply_claim("7002"), before)
        self.assertTrue(store.has_event("evt-unbound-7002"))
        self.assertEqual(store.usage_count("reply", "", day), 1)
        self.assertEqual(store.usage_count("reply", "alice", day), 1)

        # Expired recovery likewise cannot delete the other path's claim.
        self.clock[0] = T0 + 11
        self.assertFalse(
            store.release_claim(
                "7002",
                event_uuid="evt-unbound-7002",
                now=self.clock[0],
                lease_queue_id=qid,
                lease_owner="worker-a",
                lease_fencing_token=token,
                allow_expired=True,
            )
        )
        recovered = q.recover_expired()
        self.assertEqual(recovered["reclaimed"], 1)
        self.assertEqual(store.get_reply_claim("7002"), before)
        self.assertTrue(store.has_event("evt-unbound-7002"))
        self.assertEqual(store.usage_count("reply", "", day), 1)
        self.assertEqual(store.usage_count("reply", "alice", day), 1)


class SendClaimDuplicateEventRegressionTest(Base):
    def test_ensure_send_claim_rejects_event_uuid_owned_by_other_tweet(self):
        store = self._store()
        self.assertTrue(
            store.claim_mention(
                "m1",
                author="alice",
                event_uuid="ev-shared",
                max_day=20,
                max_user_day=5,
                now=T0,
            ).ok
        )
        ok, reason = store.ensure_send_claim(
            "m2",
            author="alice",
            max_day=20,
            max_user_day=5,
            now=T0,
            event_uuid="ev-shared",
        )
        self.assertEqual((ok, reason), (False, "duplicate_event"))
        self.assertIsNone(store.get_reply_claim("m2"))

        self.assertTrue(
            store.claim_mention(
                "m3",
                author="bob",
                event_uuid="ev-m3",
                max_day=20,
                max_user_day=5,
                now=T0,
            ).ok
        )
        ok, reason = store.ensure_send_claim(
            "m3",
            author="bob",
            max_day=20,
            max_user_day=5,
            now=T0,
            event_uuid="ev-shared",
        )
        self.assertEqual((ok, reason), (False, "duplicate_event"))
        self.assertEqual(int(store.get_reply_claim("m3")["send_started"]), 0)

        # Same tweet's existing claim owning the UUID may be adopted once.
        ok, reason = store.ensure_send_claim(
            "m1",
            author="alice",
            max_day=20,
            max_user_day=5,
            now=T0,
            event_uuid="ev-shared",
        )
        self.assertEqual((ok, reason), (True, ""))
        self.assertEqual(int(store.get_reply_claim("m1")["send_started"]), 1)

        # An orphan event_dedupe UUID with no same-tweet claim is rejected too.
        store.remember_event("ev-orphan", now=T0)
        ok, reason = store.ensure_send_claim(
            "m4",
            author="carol",
            max_day=20,
            max_user_day=5,
            now=T0,
            event_uuid="ev-orphan",
        )
        self.assertEqual((ok, reason), (False, "duplicate_event"))
        self.assertIsNone(store.get_reply_claim("m4"))


class StandalonePrepLeaseRegressionTest(Base):
    def _cfg(self):
        return {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 5,
            "dry_run": False,
            "allow_urls": False,
            "max_images": 0,
            "parent_depth": 0,
            "video_frames": 0,
        }

    def test_slow_prep_renews_claim_lease_and_blocks_reclaim(self):
        q = self._queue()
        store = self._store()
        q.enqueue(_event("e-slow-7601", "7601"), source="webhook")
        claim = q.claim_next("worker-a", lease_seconds=2)
        self.assertIsNotNone(claim)
        renew_calls = []
        reclaims = []
        renew_cv = threading.Condition()
        orig_renew = q.renew

        def counted_renew(qid, owner, token, lease_seconds=None):
            # Keep the 2-second renewal duration while exercising a faster
            # renewal interval via the explicit _process_claim override.
            result = orig_renew(qid, owner, token, 2)
            with renew_cv:
                renew_calls.append((self.clock[0], result))
                renew_cv.notify_all()
            return result

        def slow_handle(norm, cfg, **kwargs):
            with renew_cv:
                renew_cv.wait_for(lambda: len(renew_calls) >= 1, timeout=1.0)
            self.clock[0] = T0 + 1
            with renew_cv:
                renew_cv.wait_for(lambda: len(renew_calls) >= 2, timeout=1.0)
            self.clock[0] = T0 + 2
            reclaims.append(q.claim_next("worker-b", lease_seconds=1))
            return {
                "handled": True,
                "text": "ok",
                "in_reply_to": "7601",
                "to": "alice",
                "dry_run": False,
            }

        with mock.patch.object(q, "renew", side_effect=counted_renew), \
             mock.patch.object(
                 xbot_admission,
                 "evaluate",
                 return_value={"allowed": True, "action": "proceed"},
             ), \
             mock.patch.object(
                 xbot_events, "handle_event", side_effect=slow_handle
             ), \
             mock.patch.object(
                 xbot_dispatch,
                 "deliver_protected_reply",
                 return_value={
                     "success": True,
                     "outcome": "dispatched",
                     "status": "dispatched",
                 },
             ) as deliver:
            summary = xbot_stream._process_claim(
                q,
                store,
                self._cfg(),
                claim,
                bot="testbot",
                settings={},
                profile_home=self.td,
                lease_seconds=0.4,
            )
        self.assertTrue(summary["result"]["handled"], summary)
        self.assertGreaterEqual(len(renew_calls), 2)
        self.assertTrue(all(ok for _stamp, ok in renew_calls), renew_calls)
        self.assertEqual(reclaims, [None])
        deliver.assert_called_once()
        with store.read() as conn:
            row = dict(conn.execute("SELECT * FROM ingress_events").fetchone())
        self.assertEqual(row["status"], "completed")
        self.assertEqual(int(row["attempts"]), 1)

    def test_prep_aborts_cleanly_on_lease_loss_from_renew_false_or_error(self):
        for mode in ("false", "raise"):
            with self.subTest(mode=mode):
                q = self._queue()
                q.enqueue(_event(f"e-loss-{mode}", "7602"), source="webhook")
                claim = q.claim_next("worker-a", lease_seconds=10)
                renew_seen = threading.Event()

                def renew_lost(*args, **kwargs):
                    renew_seen.set()
                    if mode == "raise":
                        raise xbot_store.StoreError("lock timeout")
                    return False

                def slow_handle(norm, cfg, **kwargs):
                    self.assertTrue(renew_seen.wait(1.0))
                    return {
                        "handled": True,
                        "text": "ok",
                        "in_reply_to": "7602",
                        "to": "alice",
                        "dry_run": False,
                    }

                mark = mock.Mock(return_value=True)
                with mock.patch.object(q, "renew", side_effect=renew_lost), \
                     mock.patch.object(q, "mark_dispatch_started", new=mark), \
                     mock.patch.object(
                         xbot_admission,
                         "evaluate",
                         return_value={"allowed": True, "action": "proceed"},
                     ), \
                     mock.patch.object(
                         xbot_events, "handle_event", side_effect=slow_handle
                     ), \
                     mock.patch.object(
                         xbot_dispatch, "deliver_protected_reply"
                     ) as deliver:
                    summary = xbot_stream._process_claim(
                        q,
                        self._store(),
                        self._cfg(),
                        claim,
                        bot="testbot",
                        settings={},
                        profile_home=self.td,
                        lease_seconds=0.2,
                    )
                self.assertEqual(
                    summary["result"]["status"], "retry_scheduled", summary
                )
                self.assertEqual(summary["result"]["reason"], "lease_lost")
                mark.assert_not_called()
                deliver.assert_not_called()
                with self._store().read() as conn:
                    row = dict(conn.execute("SELECT * FROM ingress_events").fetchone())
                self.assertEqual(row["status"], "leased")
                self.assertEqual(int(row["dispatch_started"]), 0)
                self.assertEqual(row["lease_owner"], "worker-a")

    def _wait_stamp(self, cond, calls, target):
        with cond:
            return cond.wait_for(
                lambda: any(
                    stamp == target and ok for stamp, ok in calls
                ),
                timeout=2.0,
            )

    def test_delivery_outliving_claim_lease_renews_and_completes(self):
        store = self._live_store()
        q = self._live_queue(store)
        q.enqueue(
            _event("evt-dispatch-long", "7603"), source="webhook"
        )
        claim = q.claim_next("worker-a", lease_seconds=2)
        self.assertIsNotNone(claim)
        clock_lock = threading.Lock()
        renew_calls = []
        renew_cond = threading.Condition()
        orig_renew = q.renew

        def counted_renew(qid_arg, owner, token, lease_seconds=None):
            with clock_lock:
                stamp = self.clock[0]
                result = orig_renew(qid_arg, owner, token, 2)
            with renew_cond:
                renew_calls.append((stamp, result))
                renew_cond.notify_all()
            return result

        delivered = []

        def slow_deliver(*args, **kwargs):
            with clock_lock:
                self.clock[0] = T0 + 1
            self.assertTrue(
                self._wait_stamp(renew_cond, renew_calls, T0 + 1),
                renew_calls,
            )
            with clock_lock:
                self.clock[0] = T0 + 2
            self.assertTrue(
                self._wait_stamp(renew_cond, renew_calls, T0 + 2),
                renew_calls,
            )
            with clock_lock:
                recovered = q.recover_expired()
            self.assertEqual(recovered["dead_letter"], 0)
            delivered.append(kwargs.get("event_uuid"))
            return {
                "success": True,
                "outcome": "dispatched",
                "status": "dispatched",
            }

        with mock.patch.object(
            q, "renew", side_effect=counted_renew
        ), mock.patch.object(
            xbot_admission,
            "evaluate",
            return_value={"allowed": True, "action": "proceed"},
        ), mock.patch.object(
            xbot_events,
            "handle_event",
            return_value={
                "handled": True,
                "text": "ok",
                "in_reply_to": "7603",
                "to": "alice",
                "dry_run": False,
            },
        ), mock.patch.object(
            xbot_dispatch,
            "deliver_protected_reply",
            side_effect=slow_deliver,
        ):
            summary = xbot_stream._process_claim(
                q,
                store,
                self._cfg(),
                claim,
                bot="testbot",
                settings={},
                profile_home=self.td,
                lease_seconds=0.05,
            )
        self.assertTrue(summary["result"]["handled"], summary)
        self.assertEqual(delivered, ["evt-dispatch-long"])
        row = self._event_row(claim["queue_id"])
        self.assertEqual(row["status"], "completed")
        self.assertEqual(int(row["dispatch_started"]), 1)
        self.assertTrue(
            any(stamp == T0 + 1 and ok for stamp, ok in renew_calls),
            renew_calls,
        )
        self.assertTrue(
            any(stamp == T0 + 2 and ok for stamp, ok in renew_calls),
            renew_calls,
        )
        audits = self._audit_rows()
        self.assertFalse(
            any(
                str(a.get("reason_code") or "") == "dispatch_outcome_unknown"
                for a in audits
            ),
            audits,
        )

    def test_failed_complete_cas_not_counted_as_handled(self):
        store = self._live_store()
        q = self._live_queue(store)
        q.enqueue(_event("evt-complete-false", "7604"), source="webhook")
        claim = q.claim_next("worker-a", lease_seconds=60)
        self.assertIsNotNone(claim)
        with mock.patch.object(
            q, "complete", return_value=False
        ), mock.patch.object(
            xbot_admission,
            "evaluate",
            return_value={"allowed": True, "action": "proceed"},
        ), mock.patch.object(
            xbot_events,
            "handle_event",
            return_value={
                "handled": True,
                "text": "ok",
                "in_reply_to": "7604",
                "to": "alice",
                "dry_run": False,
            },
        ), mock.patch.object(
            xbot_dispatch,
            "deliver_protected_reply",
            return_value={
                "success": True,
                "outcome": "dispatched",
                "status": "dispatched",
            },
        ):
            summary = xbot_stream._process_claim(
                q,
                store,
                self._cfg(),
                claim,
                bot="testbot",
                settings={},
                profile_home=self.td,
                lease_seconds=2,
            )
        self.assertFalse(summary["result"]["handled"], summary)
        self.assertEqual(summary["result"]["status"], "failed", summary)
        self.assertEqual(summary["result"]["reason"], "lease_lost", summary)
        row = self._event_row(claim["queue_id"])
        self.assertEqual(row["status"], "leased")
        self.assertEqual(int(row["dispatch_started"]), 1)


    def test_pre_send_rate_limit_dispatch_retries_pending_and_releases_claim(self):
        cfg = self._cfg()
        for index, kind in enumerate(
            (
                "writer_lease_busy",
                "rate_limited",
                "quota_paused",
                "writer_lease_lost",
                "store_unavailable",
            )
        ):
            with self.subTest(kind=kind):
                q = self._queue()
                store = self._store()
                tid = f"93{index:02d}"
                ev = f"evt-h1-stream-{kind}"
                q.enqueue(_event(ev, tid), source="webhook")
                with mock.patch.object(
                    xbot_events,
                    "handle_event",
                    return_value={
                        "handled": True,
                        "text": "hello",
                        "in_reply_to": tid,
                        "to": "alice",
                        "dry_run": False,
                    },
                ), mock.patch.object(
                    xbot_worker, "_fetch_tweet", side_effect=_summoned_tweet
                ), mock.patch.object(
                    xbot_xapi,
                    "post_tweet",
                    side_effect=xbot_rate_limit.RateLimitError("pre", kind=kind),
                ):
                    outcome = xbot_stream._drain_available(
                        q,
                        store,
                        cfg,
                        owner="w",
                        bot="testbot",
                        settings={},
                        profile_home=self.td,
                    )
                self.assertEqual(outcome["processed"], 1)
                with store.read() as conn:
                    row = dict(
                        conn.execute(
                            "SELECT * FROM ingress_events WHERE tweet_id=?",
                            (tid,),
                        ).fetchone()
                    )
                self.assertEqual(row["status"], "pending", row)
                self.assertEqual(row["terminal_reason"], "")
                self.assertEqual(int(row["dispatch_started"]), 0)
                self.assertEqual(int(row["attempts"]), 1)
                self.assertIsNone(store.get_reply_claim(tid))
                self.assertFalse(store.has_event(ev))

        q = self._queue()
        store = self._store()
        tid = "9399"
        q.enqueue(_event("evt-h1-terminal", tid), source="webhook")
        with mock.patch.object(
            xbot_events,
            "handle_event",
            return_value={
                "handled": True,
                "text": "hello",
                "in_reply_to": tid,
                "to": "alice",
                "dry_run": False,
            },
        ), mock.patch.object(
            xbot_worker, "_fetch_tweet", side_effect=_summoned_tweet
        ), mock.patch.object(
            xbot_xapi,
            "post_tweet",
            side_effect=xbot_xapi.XApiError(
                "HTTP 503",
                status=503,
                phase="after_send",
                after_send=True,
                action="post",
                mutating=True,
            ),
        ):
            xbot_stream._drain_available(
                q,
                store,
                cfg,
                owner="w",
                bot="testbot",
                settings={},
                profile_home=self.td,
            )
        with store.read() as conn:
            row = dict(
                conn.execute(
                    "SELECT * FROM ingress_events WHERE tweet_id=?", (tid,)
                ).fetchone()
            )
        self.assertEqual(row["status"], "dead_letter", row)
        self.assertEqual(row["terminal_reason"], "dispatch_outcome_unknown")
        self.assertEqual(int(row["dispatch_started"]), 1)
        claim = store.get_reply_claim(tid)
        self.assertIsNotNone(claim)
        self.assertEqual(int(claim["send_started"]), 1)

    def test_hydration_quota_paused_retries_instead_of_skipping(self):
        cfg = self._cfg()
        cases = (
            (
                "raise",
                {
                    "side_effect": xbot_rate_limit.RateLimitError(
                        "X API bucket paused until retry-after",
                        kind="quota_paused",
                    )
                },
            ),
            (
                "reason",
                {
                    "return_value": (
                        False,
                        "thread root 7 lookup failed: X API bucket paused until retry-after",
                    )
                },
            ),
        )
        for index, (name, kwargs) in enumerate(cases):
            with self.subTest(case=name):
                q = self._queue()
                store = self._store()
                tid = f"94{index:02d}"
                q.enqueue(_event(f"evt-m2-{name}", tid), source="webhook")
                with mock.patch.object(
                    xbot_events.xbot_worker, "owner_thread_check", **kwargs
                ):
                    xbot_stream._drain_available(
                        q,
                        store,
                        cfg,
                        owner="w",
                        bot="testbot",
                        settings={},
                        profile_home=self.td,
                    )
                with store.read() as conn:
                    row = dict(
                        conn.execute(
                            "SELECT * FROM ingress_events WHERE tweet_id=?",
                            (tid,),
                        ).fetchone()
                    )
                self.assertEqual(row["status"], "pending", row)
                self.assertEqual(int(row["dispatch_started"]), 0)
                self.assertEqual(int(row["attempts"]), 1)

    def test_dispatch_pre_send_rate_errors_release_claim_and_terminal_keeps_it(self):
        cfg = self._cfg()
        store = self._store()
        for index, kind in enumerate(
            (
                "writer_lease_busy",
                "rate_limited",
                "quota_paused",
                "writer_lease_lost",
                "store_unavailable",
            )
        ):
            target = f"91{index:02d}"
            event_uuid = f"evt-h1-dispatch-{kind}"
            with self.subTest(kind=kind), mock.patch.object(
                xbot_worker, "_fetch_tweet", side_effect=_summoned_tweet
            ), mock.patch.object(
                xbot_xapi,
                "post_tweet",
                side_effect=xbot_rate_limit.RateLimitError("pre", kind=kind),
            ):
                result = xbot_dispatch.deliver_protected_reply(
                    "hello",
                    target=target,
                    cfg=cfg,
                    store=store,
                    author="alice",
                    author_id="42",
                    event_uuid=event_uuid,
                )
            self.assertFalse(result["success"], result)
            self.assertTrue(result["retryable"], result)
            self.assertNotEqual(result["outcome"], "x_api_failed")
            self.assertIsNone(store.get_reply_claim(target))
            self.assertFalse(store.has_event(event_uuid))
        for index, exc in enumerate(
            (
                xbot_rate_limit.RateLimitError(
                    "HTTP 429",
                    kind="rate_limited",
                    after_send=True,
                    phase="after_send",
                    status=429,
                    action="post",
                    mutating=True,
                ),
                xbot_rate_limit.RateLimitError("usage capped", kind="usage_capped"),
            )
        ):
            target = f"92{index:02d}"
            with self.subTest(terminal=index), mock.patch.object(
                xbot_worker, "_fetch_tweet", side_effect=_summoned_tweet
            ), mock.patch.object(
                xbot_xapi, "post_tweet", side_effect=exc
            ):
                result = xbot_dispatch.deliver_protected_reply(
                    "hello",
                    target=target,
                    cfg=cfg,
                    store=store,
                    author="alice",
                    author_id="42",
                    event_uuid=f"evt-h1-terminal-{index}",
                )
            self.assertFalse(result["success"], result)
            self.assertFalse(result["retryable"], result)
            self.assertEqual(result["outcome"], "x_api_failed")
            claim = store.get_reply_claim(target)
            self.assertIsNotNone(claim)
            self.assertEqual(int(claim["send_started"]), 1)
        target = "9299"
        with mock.patch.object(
            xbot_worker, "_fetch_tweet", side_effect=_summoned_tweet
        ), mock.patch.object(xbot_xapi, "post_tweet", return_value={}):
            malformed = xbot_dispatch.deliver_protected_reply(
                "hello",
                target=target,
                cfg=cfg,
                store=store,
                author="alice",
                author_id="42",
                event_uuid="evt-h1-malformed",
            )
        self.assertFalse(malformed["success"], malformed)
        self.assertFalse(malformed["retryable"], malformed)
        self.assertEqual(malformed["outcome"], "x_api_failed")
        self.assertIn("malformed", malformed["error"])
        claim = store.get_reply_claim(target)
        self.assertIsNotNone(claim)
        self.assertEqual(int(claim["send_started"]), 1)


class StandaloneShutdownRegressionTest(Base):
    def test_shutdown_timeout_keeps_lease_when_worker_still_alive(self):
        started = threading.Event()
        release = threading.Event()
        done = threading.Event()

        def stuck_worker(*args, **kwargs):
            started.set()
            release.wait(2.0)
            done.set()

        token_calls = {"n": 0}

        def token():
            token_calls["n"] += 1
            if token_calls["n"] == 1:
                return "app-token"
            raise RuntimeError("no token")

        try:
            with mock.patch.object(
                xbot_stream, "_worker_loop", side_effect=stuck_worker
            ), mock.patch.object(
                xbot_stream, "_access_token", side_effect=token
            ), mock.patch.object(
                xbot_stream, "_WORKER_SHUTDOWN_WAIT_SECONDS", 0.05
            ), mock.patch.object(
                xbot_stream, "_WORKER_SHUTDOWN_JOIN_SECONDS", 0.05
            ):
                result = xbot_stream.run()
            self.assertTrue(started.wait(1.0))
            self.assertTrue(result.get("shutdown_incomplete"), result)
            store = xbot_store.open_store(
                profile_home=self.td, state_dir=self.state_dir
            )
            lease_name = xbot_ingress.stream_lease_name()
            with store.read() as conn:
                row = conn.execute(
                    "SELECT * FROM leases WHERE profile_id=? AND lease_name=?",
                    (store.profile_id, lease_name),
                ).fetchone()
            self.assertIsNotNone(row)
            self.assertTrue(str(row["owner"]).startswith("xbot-stream-"))
        finally:
            release.set()
            done.wait(1.0)


class AdapterAuthFallbackDrainRegressionTest(Base):
    def _adapter(self):
        return adapter.XbotAdapter(adapter.PlatformConfig(), profile_home=self.td)

    def _cfg(self, **overrides):
        cfg = {
            "allowlist": ["alice"],
            "max_run": 3,
            "max_day": 20,
            "max_user_day": 5,
            "dry_run": False,
            "parent_depth": 0,
            "max_images": 0,
            "video_frames": 0,
            "allow_urls": False,
        }
        cfg.update(overrides)
        return cfg

    def _run_bounded(self, coro, timeout=3.0):
        return asyncio.run(asyncio.wait_for(coro, timeout=timeout))

    def _prep(self, instance, message):
        def prepare(claim, cfg, store):
            return {
                "message": message,
                "reason": "",
                "event_uuid": str(claim.get("event_uuid") or ""),
            }, claim

        instance._prepare_ingress_claim = prepare

    def _stream_env(self, instance, store, q, cfg):
        async def idle(*args, **kwargs):
            await asyncio.Event().wait()

        instance._poll_reconcile_loop = idle
        instance._ingress_maintenance_loop = idle
        ingress_cfg = {
            "claim_lease_seconds": 120,
            "stream_lease_seconds": 30,
            "metrics_interval_seconds": 60,
        }
        patches = [
            mock.patch.object(instance, "_state_store", return_value=store),
            mock.patch.object(instance, "_ingress_queue", return_value=q),
            mock.patch.object(instance, "_ingress_cfg", return_value=ingress_cfg),
            mock.patch.object(
                adapter.xbot_worker, "load_config", return_value=cfg
            ),
            mock.patch.object(adapter, "check_requirements", return_value=True),
            mock.patch.object(
                adapter, "_stream_renew_interval", return_value=0.05
            ),
            mock.patch.object(
                adapter, "_claim_renew_interval", return_value=0.05
            ),
            mock.patch.object(adapter.log, "warning"),
        ]
        for p in patches:
            p.start()
        return patches

    def _message(self, tweet_id=200):
        return types.SimpleNamespace(
            message_id=str(tweet_id),
            user_id="alice",
            text="@testbot hi",
            source=types.SimpleNamespace(chat_id=str(tweet_id)),
        )

    @contextlib.contextmanager
    def _drain_env_simple(self, instance, q, store, cfg):
        with mock.patch.object(instance, "_state_store", return_value=store), \
             mock.patch.object(instance, "_ingress_queue", return_value=q), \
             mock.patch.object(
                 instance,
                 "_ingress_cfg",
                 return_value={
                     "claim_lease_seconds": 120,
                     "stream_lease_seconds": 30,
                     "metrics_interval_seconds": 60,
                 },
             ), \
             mock.patch.object(
                 adapter.xbot_worker, "load_config", return_value=cfg
             ), \
             mock.patch.object(adapter, "check_requirements", return_value=True), \
             mock.patch.object(
                 adapter, "_claim_renew_interval", return_value=0.02
             ), \
             mock.patch.object(
                 xbot_admission,
                 "evaluate",
                 return_value={"allowed": True, "action": "proceed"},
             ):
            yield

    def test_stream_teardown_cancelled_during_fallback_drain_cleans_everything(self):
        store = self._live_store()
        q = self._live_queue(store)
        instance = self._adapter()
        cfg = self._cfg()
        message = self._message(204)
        started = threading.Event()
        observed = {"cancelled": False}

        async def handle(_message):
            try:
                started.set()
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                observed["cancelled"] = True
                raise

        def fake_read(
            enqueue, stop_event, idle_timeout=None, on_connected=None, on_reject=None
        ):
            enqueue(_event("evt-teardown-cancel", "204"))
            self.assertTrue(started.wait(2.0))
            raise adapter.StreamReadError(
                "HTTP 401 on stream",
                status=401,
                classification="auth_failed",
            )

        async def fake_poll():
            await asyncio.Event().wait()

        instance.handle_message = handle
        instance._read_stream_once = fake_read
        instance._poll_loop = fake_poll
        self._prep(instance, message)
        patches = self._stream_env(instance, store, q, cfg)
        extra = [
            mock.patch.object(adapter, "STREAM_SHUTDOWN_DRAIN_SECONDS", 0.2),
            mock.patch.object(adapter.xbot_runtime, "reset_runtime"),
        ]
        for p in extra:
            p.start()
        patches.extend(extra)
        try:
            async def go():
                drain_entered = asyncio.Event()
                original_stop = instance._stop_stream_aux

                async def marked_stop(worker, reconcile):
                    drain_entered.set()
                    await original_stop(worker, reconcile)

                instance._stop_stream_aux = marked_stop
                instance._trigger_mode = "stream"
                instance._runtime_attached = True
                task = asyncio.create_task(instance._stream_loop())
                await asyncio.wait_for(drain_entered.wait(), 2.0)
                self.assertFalse(task.done())
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 3.0)
                names = [
                    t.get_name() for t in asyncio.all_tasks() if not t.done()
                ]
                lease_after = store.acquire_lease(
                    xbot_ingress.stream_lease_name(), "after", 60
                )
                snap = {
                    "lease_after": lease_after,
                    "worker_left": "xbot-stream-worker" in names,
                    "reconcile_left": "xbot-stream-reconcile" in names,
                    "lease_task_left": "xbot-stream-lease" in names,
                    "maintenance_left": "xbot-ingress-maintenance" in names,
                    "worker_active": instance._stream_worker_active,
                    "reconcile_active": instance._stream_reconcile_active,
                    "worker_idle": instance._stream_worker_idle,
                }
                await instance.disconnect()
                return snap

            snap = self._run_bounded(go())
        finally:
            for p in reversed(patches):
                p.stop()
            adapter.xbot_runtime.reset_runtime()
        self.assertTrue(observed["cancelled"])
        self.assertIsNotNone(snap["lease_after"])
        self.assertFalse(snap["worker_left"])
        self.assertFalse(snap["reconcile_left"])
        self.assertFalse(snap["lease_task_left"])
        self.assertFalse(snap["maintenance_left"])
        self.assertFalse(snap["worker_active"])
        self.assertFalse(snap["reconcile_active"])
        self.assertIsNone(snap["worker_idle"])

    def test_drain_cancellation_propagates_while_stopping_renewal(self):
        store = self._live_store()
        q = self._live_queue(store)
        instance = self._adapter()
        cfg = self._cfg()
        fence = self._fence()
        qid = q.enqueue(
            _event("evt-cancel-renew-stop", "220"),
            source="stream",
            lease_fence=fence,
        )["queue_id"]
        message = self._message(220)
        self._prep(instance, message)
        instance.handle_message = mock.AsyncMock()
        with self._drain_env_simple(instance, q, store, cfg):
            async def go():
                stop_started = asyncio.Event()
                release_stop = asyncio.Event()

                async def slow_stop(renewal):
                    stop_started.set()
                    await release_stop.wait()

                with mock.patch.object(
                    adapter._ClaimLeaseRenewal, "stop", slow_stop
                ):
                    task = asyncio.create_task(
                        instance._drain_ingress_queue(
                            q, store, cfg, max_items=1
                        )
                    )
                    await asyncio.wait_for(stop_started.wait(), 2.0)
                    task.cancel()
                    await asyncio.sleep(0.02)
                    still_waiting = not task.done()
                    release_stop.set()
                    with self.assertRaises(asyncio.CancelledError):
                        await asyncio.wait_for(task, 2.0)
                    return still_waiting

            still_waiting = self._run_bounded(go())
        self.assertTrue(still_waiting)
        row = self._event_row(qid)
        self.assertEqual(row["status"], "completed")

    def test_disconnect_cancels_poll_task_during_terminalization_cleanup(self):
        store = self._live_store()
        q = self._live_queue(store)
        instance = self._adapter()
        cfg = self._cfg()
        fence = self._fence()
        qid = q.enqueue(
            _event("evt-cancel-terminalize", "221"),
            source="stream",
            lease_fence=fence,
        )["queue_id"]
        message = self._message(221)
        self._prep(instance, message)
        instance.handle_message = mock.AsyncMock()
        fail_started = threading.Event()
        release_fail = threading.Event()
        original_fail = q.fail

        def slow_fail(*args, **kwargs):
            fail_started.set()
            release_fail.wait(5.0)
            return original_fail(*args, **kwargs)

        patches = [
            mock.patch.object(instance, "_state_store", return_value=store),
            mock.patch.object(instance, "_ingress_queue", return_value=q),
            mock.patch.object(
                instance,
                "_ingress_cfg",
                return_value={
                    "claim_lease_seconds": 120,
                    "stream_lease_seconds": 30,
                    "metrics_interval_seconds": 60,
                },
            ),
            mock.patch.object(
                instance,
                "_fetch_and_ingest_poll_page",
                return_value={"cfg": cfg, "queue": q, "store": store},
            ),
            mock.patch.object(
                adapter.xbot_worker, "load_config", return_value=cfg
            ),
            mock.patch.object(adapter, "check_requirements", return_value=True),
            mock.patch.object(
                adapter, "_claim_renew_interval", return_value=0.02
            ),
            mock.patch.object(
                xbot_admission,
                "evaluate",
                return_value={"allowed": True, "action": "proceed"},
            ),
            mock.patch.object(q, "complete", side_effect=RuntimeError("complete boom")),
            mock.patch.object(q, "fail", side_effect=slow_fail),
            mock.patch.object(
                instance, "_maybe_housekeep_media_cache", new=mock.AsyncMock()
            ),
        ]
        for p in patches:
            p.start()
        try:
            async def go():
                poll_task = asyncio.create_task(
                    instance._poll_loop(), name="xbot-poll"
                )
                instance._poll_task = poll_task
                await asyncio.wait_for(
                    asyncio.to_thread(fail_started.wait, 2.0), 3.0
                )
                disconnect = asyncio.create_task(instance.disconnect())
                await asyncio.sleep(0.05)
                was_waiting = not disconnect.done()
                release_fail.set()
                await asyncio.wait_for(disconnect, 2.0)
                names = [
                    t.get_name() for t in asyncio.all_tasks() if not t.done()
                ]
                return {
                    "was_waiting": was_waiting,
                    "poll_cancelled": poll_task.cancelled(),
                    "poll_done": poll_task.done(),
                    "poll_task_attr": instance._poll_task,
                    "poll_left": "xbot-poll" in names,
                    "maintenance_left": "xbot-ingress-maintenance" in names,
                }

            snap = self._run_bounded(go())
        finally:
            release_fail.set()
            for p in reversed(patches):
                p.stop()
        self.assertTrue(snap["was_waiting"])
        self.assertTrue(snap["poll_done"])
        self.assertTrue(snap["poll_cancelled"])
        self.assertIsNone(snap["poll_task_attr"])
        self.assertFalse(snap["poll_left"])
        self.assertFalse(snap["maintenance_left"])
        row = self._event_row(qid)
        self.assertEqual(row["status"], "dead_letter")

    def test_worker_cancelled_during_prepare_retries_queue_lease(self):
        store = self._live_store()
        q = self._live_queue(store)
        instance = self._adapter()
        cfg = self._cfg()
        fence = self._fence()
        qid = q.enqueue(
            _event("evt-cancel-prepare", "210"),
            source="stream",
            lease_fence=fence,
        )["queue_id"]
        started = threading.Event()
        release = threading.Event()
        instance.handle_message = mock.AsyncMock()

        def slow_prepare(claim, cfg_arg, store_arg):
            started.set()
            release.wait(5.0)
            return {
                "message": None,
                "reason": "dry_run",
                "retryable": False,
            }, claim

        instance._prepare_ingress_claim = slow_prepare
        try:
            with self._drain_env_simple(instance, q, store, cfg):
                async def go():
                    task = asyncio.create_task(
                        instance._drain_ingress_queue(
                            q, store, cfg, max_items=1
                        )
                    )
                    await asyncio.to_thread(started.wait, 2.0)
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await asyncio.wait_for(task, 2.0)

                self._run_bounded(go())
        finally:
            release.set()
        instance.handle_message.assert_not_awaited()
        row = self._event_row(qid)
        self.assertEqual(row["status"], "pending")
        self.assertEqual(int(row["dispatch_started"]), 0)
        self.assertEqual(int(row["attempts"]), 1)
        self.assertIsNone(store.get_reply_claim("210"))
        self.assertFalse(store.has_event("evt-cancel-prepare"))
        self.assertTrue(
            any(
                str(a.get("reason_code") or "") == "retry_scheduled"
                for a in self._audit_rows()
            )
        )

    def test_worker_cancelled_in_claim_window_releases_claim_and_retries(self):
        store = self._live_store()
        q = self._live_queue(store)
        instance = self._adapter()
        cfg = self._cfg()
        fence = self._fence()
        qid = q.enqueue(
            _event("evt-cancel-claim", "211"),
            source="stream",
            lease_fence=fence,
        )["queue_id"]
        message = self._message(211)
        self._prep(instance, message)
        instance.handle_message = mock.AsyncMock()
        original_claim = instance._claim_message

        def claim_then_cancel(tweet_id, author, event_uuid="", lease=None):
            result = original_claim(
                tweet_id, author, event_uuid, lease=lease
            )
            if result:
                raise asyncio.CancelledError()
            return result

        instance._claim_message = claim_then_cancel
        with self._drain_env_simple(instance, q, store, cfg):
            with self.assertRaises(asyncio.CancelledError):
                asyncio.run(
                    instance._drain_ingress_queue(q, store, cfg, max_items=1)
                )
        instance.handle_message.assert_not_awaited()
        row = self._event_row(qid)
        self.assertEqual(row["status"], "pending")
        self.assertEqual(int(row["dispatch_started"]), 0)
        self.assertEqual(int(row["attempts"]), 1)
        self.assertIsNone(store.get_reply_claim("211"))
        self.assertFalse(store.has_event("evt-cancel-claim"))
        day = xbot_store._utc_day(self.clock[0])
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertTrue(
            any(
                str(a.get("reason_code") or "") == "retry_scheduled"
                for a in self._audit_rows()
            )
        )

    def test_worker_cancelled_awaiting_mark_dispatch_started_releases_claim(self):
        store = self._live_store()
        q = self._live_queue(store)
        instance = self._adapter()
        cfg = self._cfg()
        fence = self._fence()
        qid = q.enqueue(
            _event("evt-cancel-mark-await", "214"),
            source="stream",
            lease_fence=fence,
        )["queue_id"]
        message = self._message(214)
        self._prep(instance, message)
        instance.handle_message = mock.AsyncMock()
        started = threading.Event()
        release = threading.Event()
        original_mark = q.mark_dispatch_started

        def slow_mark(queue_id, owner, token):
            started.set()
            release.wait(5.0)
            return original_mark(queue_id, owner, token)

        with self._drain_env_simple(instance, q, store, cfg), \
             mock.patch.object(q, "mark_dispatch_started", side_effect=slow_mark):
            async def go():
                task = asyncio.create_task(
                    instance._drain_ingress_queue(q, store, cfg, max_items=1)
                )
                await asyncio.to_thread(started.wait, 2.0)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 2.0)

            try:
                self._run_bounded(go())
            finally:
                release.set()
        instance.handle_message.assert_not_awaited()
        row = self._event_row(qid)
        self.assertEqual(row["status"], "pending")
        self.assertEqual(int(row["dispatch_started"]), 0)
        self.assertIsNone(store.get_reply_claim("214"))
        self.assertFalse(store.has_event("evt-cancel-mark-await"))

    def test_worker_cancelled_during_complete_waits_and_completes_row(self):
        store = self._live_store()
        q = self._live_queue(store)
        instance = self._adapter()
        cfg = self._cfg()
        fence = self._fence()
        qid = q.enqueue(
            _event("evt-cancel-complete", "212"),
            source="stream",
            lease_fence=fence,
        )["queue_id"]
        message = self._message(212)
        self._prep(instance, message)

        async def handle(_message):
            await asyncio.to_thread(store.record_reply, "212", author="alice")

        instance.handle_message = handle
        started = threading.Event()
        release = threading.Event()
        original_complete = q.complete

        def slow_complete(queue_id, owner, token, reason=""):
            started.set()
            release.wait(5.0)
            return original_complete(queue_id, owner, token, reason=reason)

        with self._drain_env_simple(instance, q, store, cfg), \
             mock.patch.object(q, "complete", side_effect=slow_complete):
            async def go():
                task = asyncio.create_task(
                    instance._drain_ingress_queue(q, store, cfg, max_items=1)
                )
                await asyncio.to_thread(started.wait, 2.0)
                task.cancel()
                await asyncio.sleep(0.05)
                still_waiting = not task.done()
                release.set()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 2.0)
                return still_waiting

            still_waiting = self._run_bounded(go())
        self.assertTrue(still_waiting)
        row = self._event_row(qid)
        self.assertEqual(row["status"], "completed")
        self.assertEqual(int(row["dispatch_started"]), 1)
        claim = store.get_reply_claim("212")
        self.assertIsNotNone(claim)
        self.assertEqual(str(claim["status"]), "replied")
        self.assertFalse(
            any(
                str(a.get("action") or "") == "dead_letter"
                for a in self._audit_rows()
            )
        )

    def test_worker_cancelled_during_complete_error_terminalizes_unknown(self):
        store = self._live_store()
        q = self._live_queue(store)
        instance = self._adapter()
        cfg = self._cfg()
        fence = self._fence()
        qid = q.enqueue(
            _event("evt-cancel-complete-err", "213"),
            source="stream",
            lease_fence=fence,
        )["queue_id"]
        message = self._message(213)
        self._prep(instance, message)

        async def handle(_message):
            await asyncio.to_thread(store.record_reply, "213", author="alice")

        instance.handle_message = handle
        with self._drain_env_simple(instance, q, store, cfg), \
             mock.patch.object(
                 q, "complete", side_effect=asyncio.CancelledError()
             ):
            with self.assertRaises(asyncio.CancelledError):
                asyncio.run(
                    instance._drain_ingress_queue(q, store, cfg, max_items=1)
                )
        row = self._event_row(qid)
        self.assertEqual(row["status"], "dead_letter")
        self.assertEqual(row["terminal_reason"], "dispatch_outcome_unknown")
        audits = self._audit_rows()
        self.assertTrue(
            any(
                str(a.get("action") or "") == "dead_letter"
                and str(a.get("reason_code") or "") == "dispatch_outcome_unknown"
                for a in audits
            ),
            audits,
        )
        self.assertFalse(
            any(str(a.get("action") or "") == "retry" for a in audits),
            audits,
        )

    def test_auth_fallback_drains_in_flight_worker_without_cancelling(self):
        store = self._live_store()
        q = self._live_queue(store)
        instance = self._adapter()
        cfg = self._cfg()
        message = self._message(200)
        started = threading.Event()
        release = asyncio.Event()
        observed = {"completed": False, "cancelled": False}

        async def handle(_message):
            try:
                started.set()
                await release.wait()
                await asyncio.to_thread(
                    store.record_reply, "200", author="alice"
                )
                observed["completed"] = True
            except asyncio.CancelledError:
                observed["cancelled"] = True
                raise

        def fake_read(
            enqueue, stop_event, idle_timeout=None, on_connected=None, on_reject=None
        ):
            enqueue(_event("evt-auth-drain", "200"))
            self.assertTrue(started.wait(2.0))
            raise adapter.StreamReadError(
                "HTTP 401 on stream",
                status=401,
                classification="auth_failed",
            )

        async def fake_poll():
            await asyncio.Event().wait()

        instance.handle_message = handle
        instance._read_stream_once = fake_read
        instance._poll_loop = fake_poll
        self._prep(instance, message)
        patches = self._stream_env(instance, store, q, cfg)
        patches.append(
            mock.patch.object(adapter.xbot_runtime, "reset_runtime")
        )
        patches[-1].start()
        try:
            async def go():
                instance._trigger_mode = "stream"
                instance._runtime_attached = True
                task = asyncio.create_task(instance._stream_loop())
                await asyncio.to_thread(started.wait, 2.0)
                release.set()
                await asyncio.wait_for(task, 3.0)
                names = [
                    t.get_name() for t in asyncio.all_tasks() if not t.done()
                ]
                snap = {
                    "mode": instance._trigger_mode,
                    "state": instance._stream_state,
                    "fallback": instance._stream_fallback_reason,
                    "poll_task": instance._poll_task,
                    "worker_left": "xbot-stream-worker" in names,
                    "reconcile_left": "xbot-stream-reconcile" in names,
                }
                await instance.disconnect()
                return snap

            snap = self._run_bounded(go())
        finally:
            for p in reversed(patches):
                p.stop()
            adapter.xbot_runtime.reset_runtime()
        self.assertTrue(observed["completed"])
        self.assertFalse(observed["cancelled"])
        self.assertEqual(snap["mode"], "poll")
        self.assertEqual(snap["state"], "disabled")
        self.assertEqual(snap["fallback"], "stream_auth_http_401")
        self.assertIsNotNone(snap["poll_task"])
        self.assertFalse(snap["worker_left"])
        self.assertFalse(snap["reconcile_left"])
        row = self._event_rows()[0]
        self.assertEqual(row["status"], "completed")
        claim = store.get_reply_claim("200")
        self.assertIsNotNone(claim)
        self.assertEqual(str(claim["status"]), "replied")
        self.assertTrue(store.has_event("evt-auth-drain"))
        day = xbot_store._utc_day(self.clock[0])
        self.assertEqual(store.usage_count("reply", "", day), 1)
        after = store.acquire_lease(
            xbot_ingress.stream_lease_name(), "after", 60
        )
        self.assertIsNotNone(after)

    def test_auth_fallback_cancels_blocked_worker_and_retries_unsent_claim(self):
        store = self._live_store()
        q = self._live_queue(store)
        instance = self._adapter()
        cfg = self._cfg()
        message = self._message(201)
        started = threading.Event()
        observed = {"cancelled": False}

        async def handle(_message):
            try:
                started.set()
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                observed["cancelled"] = True
                raise

        def fake_read(
            enqueue, stop_event, idle_timeout=None, on_connected=None, on_reject=None
        ):
            enqueue(_event("evt-auth-cancel", "201"))
            self.assertTrue(started.wait(2.0))
            raise adapter.StreamReadError(
                "HTTP 403 on stream",
                status=403,
                classification="auth_failed",
            )

        async def fake_poll():
            await asyncio.Event().wait()

        instance.handle_message = handle
        instance._read_stream_once = fake_read
        instance._poll_loop = fake_poll
        self._prep(instance, message)
        patches = self._stream_env(instance, store, q, cfg)
        patches.append(
            mock.patch.object(adapter, "STREAM_SHUTDOWN_DRAIN_SECONDS", 0.01)
        )
        patches.append(mock.patch.object(adapter.xbot_runtime, "reset_runtime"))
        patches[-2].start()
        patches[-1].start()
        try:
            async def go():
                instance._trigger_mode = "stream"
                instance._runtime_attached = True
                task = asyncio.create_task(instance._stream_loop())
                await asyncio.to_thread(started.wait, 2.0)
                await asyncio.wait_for(task, 3.0)
                snap = {
                    "reason": instance._stream_fallback_reason,
                    "poll_task": instance._poll_task,
                }
                await instance.disconnect()
                return snap

            snap = self._run_bounded(go())
        finally:
            for p in reversed(patches):
                p.stop()
            adapter.xbot_runtime.reset_runtime()
        self.assertTrue(observed["cancelled"])
        self.assertEqual(snap["reason"], "stream_auth_http_403")
        self.assertIsNotNone(snap["poll_task"])
        row = self._event_rows()[0]
        self.assertEqual(row["status"], "pending")
        self.assertEqual(int(row["dispatch_started"]), 0)
        self.assertEqual(int(row["attempts"]), 1)
        self.assertIsNone(store.get_reply_claim("201"))
        self.assertFalse(store.has_event("evt-auth-cancel"))
        day = xbot_store._utc_day(self.clock[0])
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertTrue(
            any(
                str(a.get("reason_code") or "") == "retry_scheduled"
                for a in self._audit_rows()
            )
        )

    def test_auth_fallback_cancellation_preserves_send_started_unknown_no_replay(self):
        store = self._live_store()
        q = self._live_queue(store)
        instance = self._adapter()
        cfg = self._cfg()
        message = self._message(202)
        started = threading.Event()
        observed = {"cancelled": False}

        async def handle(_message):
            try:
                await asyncio.to_thread(store.mark_send_started, "202")
                started.set()
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                observed["cancelled"] = True
                raise

        def fake_read(
            enqueue, stop_event, idle_timeout=None, on_connected=None, on_reject=None
        ):
            enqueue(_event("evt-auth-send", "202"))
            self.assertTrue(started.wait(2.0))
            raise adapter.StreamReadError(
                "HTTP 401 on stream",
                status=401,
                classification="auth_failed",
            )

        async def fake_poll():
            await asyncio.Event().wait()

        instance.handle_message = handle
        instance._read_stream_once = fake_read
        instance._poll_loop = fake_poll
        self._prep(instance, message)
        patches = self._stream_env(instance, store, q, cfg)
        patches.append(
            mock.patch.object(adapter, "STREAM_SHUTDOWN_DRAIN_SECONDS", 0.01)
        )
        patches.append(mock.patch.object(adapter.xbot_runtime, "reset_runtime"))
        patches[-2].start()
        patches[-1].start()
        try:
            async def go():
                instance._trigger_mode = "stream"
                instance._runtime_attached = True
                task = asyncio.create_task(instance._stream_loop())
                await asyncio.to_thread(started.wait, 2.0)
                await asyncio.wait_for(task, 3.0)
                await instance.disconnect()

            self._run_bounded(go())
        finally:
            for p in reversed(patches):
                p.stop()
            adapter.xbot_runtime.reset_runtime()
        self.assertTrue(observed["cancelled"])
        row = self._event_rows()[0]
        self.assertEqual(row["status"], "dead_letter")
        self.assertEqual(row["terminal_reason"], "dispatch_outcome_unknown")
        claim = store.get_reply_claim("202")
        self.assertIsNotNone(claim)
        self.assertEqual(int(claim["send_started"]), 1)
        self.assertTrue(store.has_event("evt-auth-send"))
        day = xbot_store._utc_day(self.clock[0])
        self.assertEqual(store.usage_count("reply", "", day), 1)
        self.assertEqual(store.usage_count("reply", "alice", day), 1)
        self.assertFalse(
            any(
                str(a.get("action") or "") == "retry"
                for a in self._audit_rows()
            )
        )

    def test_mark_dispatch_started_cancelled_error_releases_claim_and_retries(self):
        for committed in (False, True):
            with self.subTest(committed=committed):
                with tempfile.TemporaryDirectory() as td:
                    self.td = os.path.realpath(td)
                    self.state_dir = os.path.join(self.td, "xbot")
                    self.clock = [T0]
                    with mock.patch.dict(
                        os.environ,
                        _env(self.td, self.state_dir),
                        clear=False,
                    ):
                        self._run_mark_cancel_case(committed)

    def _run_mark_cancel_case(self, committed):
        store = self._live_store()
        q = self._live_queue(store)
        instance = self._adapter()
        cfg = self._cfg()
        fence = self._fence()
        qid = q.enqueue(
            _event("evt-mark-cancel", "203"),
            source="stream",
            lease_fence=fence,
        )["queue_id"]
        message = self._message(203)
        self._prep(instance, message)
        base_mark = xbot_ingress.IngressQueue.mark_dispatch_started

        def mark_then_cancel(self, queue_id, owner, token):
            if committed:
                result = base_mark(self, queue_id, owner, token)
                if not result:
                    raise RuntimeError("mark_dispatch_started failed")
            raise asyncio.CancelledError()

        patches = [
            mock.patch.object(instance, "_state_store", return_value=store),
            mock.patch.object(instance, "_ingress_queue", return_value=q),
            mock.patch.object(
                instance,
                "_ingress_cfg",
                return_value={
                    "claim_lease_seconds": 120,
                    "stream_lease_seconds": 30,
                    "metrics_interval_seconds": 60,
                },
            ),
            mock.patch.object(
                adapter.xbot_worker, "load_config", return_value=cfg
            ),
            mock.patch.object(adapter, "check_requirements", return_value=True),
            mock.patch.object(
                adapter, "_claim_renew_interval", return_value=0.02
            ),
            mock.patch.object(
                xbot_ingress.IngressQueue,
                "mark_dispatch_started",
                mark_then_cancel,
            ),
        ]
        for p in patches:
            p.start()
        try:
            with self.assertRaises(asyncio.CancelledError):
                asyncio.run(
                    instance._drain_ingress_queue(
                        q, store, cfg, max_items=1
                    )
                )
        finally:
            for p in reversed(patches):
                p.stop()
        row = self._event_row(qid)
        self.assertEqual(row["status"], "pending")
        self.assertEqual(int(row["dispatch_started"]), 0)
        self.assertIsNone(store.get_reply_claim("203"))
        self.assertFalse(store.has_event("evt-mark-cancel"))
        day = xbot_store._utc_day(self.clock[0])
        self.assertEqual(store.usage_count("reply", "", day), 0)
        self.assertTrue(
            any(
                str(a.get("reason_code") or "") == "retry_scheduled"
                for a in self._audit_rows()
            )
        )


if __name__ == "__main__":
    unittest.main()
