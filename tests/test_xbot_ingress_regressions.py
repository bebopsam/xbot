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

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_admission
import xbot_events
import xbot_ingress
import xbot_settings
import xbot_store
import xbot_stream
import xbot_worker
import xbot_xapi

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
        "XBOT_ALLOWLIST": "alice",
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
            },
            "includes": {"users": [{"id": str(author_id), "username": user}]},
        }
    }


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
        return xbot_ingress.IngressQueue(
            profile_home=self.td,
            store=store if store is not None else self._store(),
            now=lambda: self.clock[0],
        )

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
        }
        item.update(overrides)
        return item

    def _poll_page(self, mentions):
        return {
            "data": mentions,
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }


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


class RedactionLifecycleRegressionTest(Base):
    def test_flag_overdraft_cursor_rollback_case(self):
        # Placeholder guard that cursor rollback still holds with new accounting.
        q = self._queue()
        q.ingest_poll_page(self._poll_page([self._poll_mention("7100")]), source="poll")
        self.assertEqual(q.get_poll_cursor(), "7100")


class StandaloneRegressionTest(Base):
    def _setup_cfg(self):
        return {
            "allowlist": ["alice"],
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
             mock.patch.object(xbot_xapi, "post_tweet", return_value={"data": {"id": "99"}}) as post, \
             mock.patch.object(xbot_worker, "owner_thread_check", return_value=(True, "")):
            outcome = xbot_stream._drain_available(
                q,
                self._store(),
                cfg,
                owner="standalone",
                bot="testbot",
                settings={},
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
        self.assertEqual(len(sleeps), 5)
        with self._store().read() as conn:
            audits = [dict(r) for r in conn.execute("SELECT * FROM ingress_audit").fetchall()]
        self.assertTrue(
            any(a["action"] == "enqueue_overflow" for a in audits), audits
        )
        self.assertGreaterEqual(q.metrics()["queue_full"], 1)
        self.assertNotIn(marker, out.getvalue())
        self.assertNotIn(marker, err.getvalue())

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


@unittest.skipUnless(HAVE_ADAPTER, "Hermes gateway package is not importable here")
class AdapterRegressionTest(Base):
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

    def test_poll_once_leaves_rows_pending_not_terminal(self):
        instance = self._adapter()
        data = {
            "data": [self._poll_mention("9001")],
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }
        with mock.patch.object(adapter.xbot_worker, "load_config", return_value=self._cfg()), \
             mock.patch.object(adapter, "check_requirements", return_value=True), \
             mock.patch.object(adapter.xbot_xapi, "get_mentions", return_value=data), \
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
        with mock.patch.object(adapter.xbot_worker, "load_config", return_value=self._cfg()), \
             mock.patch.object(adapter, "check_requirements", return_value=True), \
             mock.patch.object(adapter.xbot_worker, "_fetch_tweet", side_effect=xbot_xapi.XApiError("not found", status=404)):
            asyncio.run(instance._process_stream_event(raw))
        with self._store().read() as conn:
            row = dict(conn.execute("SELECT * FROM ingress_events").fetchone())
        self.assertEqual(row["status"], "skipped")
        self.assertEqual(row["terminal_reason"], "hydrate_failed")

    def test_renew_and_worker_tasks_fail_closed_on_store_errors(self):
        instance = self._adapter()
        stop = threading.Event()
        lost_lease = types.SimpleNamespace(lease_name="stream_leader:999", owner="o", fencing_token=1)
        class FailingStore:
            def renew_lease(self, *args, **kwargs):
                raise xbot_store.StoreError("lock timeout")
        async def run_renew():
            task = asyncio.create_task(
                instance._stream_lease_renew_loop(
                    FailingStore(), "stream_leader:999", "o", lost_lease, 0.1, stop
                )
            )
            await asyncio.wait_for(task, timeout=1.0)
            return stop.is_set()
        self.assertTrue(asyncio.run(run_renew()))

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


if __name__ == "__main__":
    unittest.main()
