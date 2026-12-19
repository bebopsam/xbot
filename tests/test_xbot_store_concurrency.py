"""Fail-first concurrency and durability tests for xbot_store.

Covers thread/process races over caps, cooldown, UTC day rollover, claim
uniqueness, operator replies, reaction per-run durability, approval CAS and
dispatch fencing/recovery, crash fail-closed behavior, and profile isolation.
All tests are offline, deterministic, and use temporary profile dirs with
explicit injected clocks.
"""
from __future__ import annotations

import calendar
import contextlib
import hashlib
import json
import multiprocessing
import os
import queue as pyqueue
import sqlite3
import sys
import tempfile
import threading
import time
import types
import unittest
from pathlib import Path
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_approval  # noqa: E402
import xbot_events  # noqa: E402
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
LATE = calendar.timegm((2026, 12, 15, 23, 59, 50))
NEXT_DAY = LATE + 20


def _base_env(profile_home: str) -> dict:
    return {
        "HERMES_HOME": profile_home,
        "XBOT_ALLOWLIST": "42",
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
        "XBOT_ALLOW_ORIGINALS": "1",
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


def _table_rows(db_path, table) -> list[dict]:
    conn = _connect(db_path)
    try:
        return [dict(row) for row in conn.execute(f"SELECT * FROM {table}").fetchall()]
    finally:
        conn.close()


def _table_values(db_path, table) -> list:
    return [
        value
        for row in _table_rows(db_path, table)
        for value in row.values()
    ]


def _rows_matching(db_path, table, needle) -> list[dict]:
    needle = str(needle)
    hits = []
    for row in _table_rows(db_path, table):
        if any(str(value) == needle or needle in str(value) for value in row.values()):
            hits.append(row)
    return hits


# ── worker functions (top-level for multiprocessing) ────────────────────────


def _claim_mention_proc(profile_home, tweet_id, author, event_uuid, max_day, max_user_day, now, barrier, out):
    try:
        import xbot_store as store_mod

        store = store_mod.open_store(profile_home=profile_home, now=now)
        if barrier is not None:
            barrier.wait(15)
        res = store.claim_mention(
            str(tweet_id),
            author=author,
            event_uuid=event_uuid,
            max_day=max_day,
            max_user_day=max_user_day,
            now=now,
        )
        out.put((str(tweet_id), bool(res.ok), str(res.reason)))
    except BaseException as exc:  # noqa: BLE001 - report worker failures
        out.put((str(tweet_id), "ERROR", repr(exc)))


def _operator_claim_proc(profile_home, tweet_id, request_id, max_day, max_user_day, cooldown, now, barrier, out):
    try:
        import xbot_store as store_mod

        store = store_mod.open_store(profile_home=profile_home, now=now)
        if barrier is not None:
            barrier.wait(15)
        reason = store.claim_operator_reply(
            str(tweet_id),
            author="alice",
            request_id=request_id,
            max_day=max_day,
            max_user_day=max_user_day,
            cooldown_seconds=cooldown,
            now=now,
        )
        out.put((str(tweet_id), str(reason)))
    except BaseException as exc:  # noqa: BLE001
        out.put((str(tweet_id), "ERROR:" + repr(exc)))


def _reaction_claim_proc(profile_home, tweet_id, author, now, barrier, out):
    try:
        import xbot_reactions as reactions_mod
        import xbot_settings as settings_mod

        ledger = reactions_mod.ReactionLedger(profile_home=profile_home, now=lambda: now)
        config = settings_mod.PluginConfig(profile_home=profile_home)
        rubric = types.SimpleNamespace(version="v1", sha256="c" * 64)
        candidate = {
            "tweet_id": str(tweet_id),
            "decision": "like",
            "confidence": 0.9,
            "reason_code": "insight",
            "reason": "solid",
        }
        if barrier is not None:
            barrier.wait(15)
        result = ledger.claim_like(
            candidate,
            str(tweet_id),
            "42",
            author,
            tweet_text="A great benchmark release",
            config=config,
            rubric=rubric,
            now=now,
        )
        out.put((str(tweet_id), bool(result.get("claimed")), str(result.get("reason") or "")))
    except BaseException as exc:  # noqa: BLE001
        out.put((str(tweet_id), "ERROR", repr(exc)))


def _like_tool_proc(profile_home, tweet_id, run_key, now, barrier, out):
    try:
        import xbot_reactions as reactions_mod
        import xbot_xapi as xapi_mod
        from unittest.mock import patch as mpatch

        def fake_generate(tweet_id, *args, **kwargs):
            if barrier is not None:
                barrier.wait(15)
            return {
                "tweet_id": str(tweet_id),
                "decision": "like",
                "confidence": 0.9,
                "reason_code": "insight",
                "reason": "solid",
            }

        payload = {
            "data": {
                "id": str(tweet_id),
                "author_id": "42",
                "text": "A great benchmark release",
                "conversation_id": str(tweet_id),
                "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
            },
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }
        with mpatch.object(reactions_mod, "generate_candidate", side_effect=fake_generate), \
                mpatch.object(xapi_mod, "get_tweet", return_value=payload), \
                mpatch.object(xapi_mod, "like_tweet", return_value={"data": {"liking": True}}):
            result = reactions_mod.handle_tool_request(
                {"tweet_id": str(tweet_id)},
                profile_home=profile_home,
                now=now,
                run_key=run_key,
            )
        out.put(
            (
                str(tweet_id),
                result.get("status"),
                result.get("reason") or "",
                bool(result.get("ok")),
            )
        )
    except BaseException as exc:  # noqa: BLE001
        out.put((str(tweet_id), "ERROR", repr(exc), False))


def _lease_proc(profile_home, lease_name, owner, ttl, now, barrier, out):
    try:
        import xbot_store as store_mod

        store = store_mod.open_store(profile_home=profile_home, now=now)
        if barrier is not None:
            barrier.wait(15)
        lease = store.acquire_lease(lease_name, owner, ttl, now=now)
        if lease is None:
            out.put(None)
        else:
            out.put(
                {
                    "lease_name": lease.lease_name,
                    "owner": lease.owner,
                    "fencing_token": int(lease.fencing_token),
                    "expires_at": int(lease.expires_at),
                }
            )
    except BaseException as exc:  # noqa: BLE001
        out.put({"error": repr(exc)})


def _crash_claim_worker(profile_home, now, marker_path):
    try:
        import xbot_store as store_mod

        store = store_mod.open_store(profile_home=profile_home, now=now)
        res = store.claim_mention(
            "777",
            author="alice",
            event_uuid="evt777",
            max_day=1,
            max_user_day=1,
            now=now,
        )
        text = "ok" if res.ok else f"rejected:{res.reason}"
        with open(marker_path, "w", encoding="utf-8") as fh:
            fh.write(text)
    finally:
        os._exit(0)


class StoreConcurrencyTestBase(unittest.TestCase):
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
        (Path(self.td) / ".env").write_text(
            "XBOT_ALLOW_LIKES=1\nXBOT_DRY_RUN=0\nXBOT_ALLOW_ORIGINALS=1\n",
            encoding="utf-8",
        )
        self.state_dir = os.path.join(self.td, "xbot")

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

    def _open(self, *, profile_home=None, state_dir=None, now=None):
        self._require_store()
        stamp = T0 if now is None else int(now)
        kwargs = {"now": lambda: stamp}
        if state_dir is not None:
            kwargs["state_dir"] = str(state_dir)
        else:
            kwargs["profile_home"] = str(profile_home or self.td)
        return xbot_store.open_store(**kwargs)

    def _db_path(self, profile_home=None, state_dir=None) -> str:
        if state_dir is not None:
            return os.path.join(str(state_dir), "xbot.sqlite3")
        return os.path.join(str(profile_home or self.td), "xbot", "xbot.sqlite3")

    def _other_profile(self):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        return td.name

    def _fork_ctx(self):
        methods = multiprocessing.get_all_start_methods()
        if "fork" not in methods:
            self.skipTest("fork start method unavailable")
        return multiprocessing.get_context("fork")

    def _run_forked(self, target, arg_tuples, timeout=30):
        ctx = self._fork_ctx()
        out = ctx.Queue()
        procs = [ctx.Process(target=target, args=(*args, out)) for args in arg_tuples]
        for proc in procs:
            proc.start()
        results = []
        try:
            for _ in procs:
                results.append(out.get(timeout=timeout))
            for proc in procs:
                proc.join(timeout=timeout)
                self.assertFalse(proc.is_alive(), "worker process hung")
        finally:
            for proc in procs:
                if proc.is_alive():
                    proc.terminate()
                    proc.join(2)
            out.close()
            out.join_thread()
        return results

    def _candidate(self, tweet_id="500"):
        return {
            "tweet_id": str(tweet_id),
            "decision": "like",
            "confidence": 0.9,
            "reason_code": "insight",
            "reason": "solid",
        }

    def _simple_rubric(self):
        return types.SimpleNamespace(version="v1", sha256="d" * 64)

    def _ledger(self, profile_home=None, now=None):
        stamp = T0 if now is None else int(now)
        return xbot_reactions.ReactionLedger(
            profile_home=str(profile_home or self.td), now=lambda: stamp
        )

    def _claim_like(self, ledger, tweet_id, author="alice", author_id="42", now=None):
        stamp = T0 if now is None else int(now)
        config = xbot_settings.PluginConfig(profile_home=self.td)
        return ledger.claim_like(
            self._candidate(tweet_id),
            str(tweet_id),
            str(author_id),
            author,
            tweet_text="A great benchmark release",
            config=config,
            rubric=self._simple_rubric(),
            now=stamp,
        )

    def _broker(self, profile_home=None, now=None):
        stamp = T0 if now is None else int(now)
        return xbot_approval.ApprovalBroker(
            profile_home=str(profile_home or self.td), now=lambda: stamp
        )

    def _matrix_actor(self):
        return {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"}

    def _make_pending(self, broker, tweet_id, *, event_uuid=None, now=T0, message_id=None):
        created = broker.create_request(
            "reply",
            str(tweet_id),
            event_uuid=event_uuid if event_uuid is not None else f"evt-{tweet_id}",
            author_username="stranger",
            now=now,
        )
        self.assertTrue(created["created"], created)
        rid = created["request"]["request_id"]
        msg = message_id or f"$m-{tweet_id}"
        claimed = broker.claim_delivery(rid, "delivery-owner", now=now)
        self.assertIsNotNone(claimed, "pending request should be deliverable")
        attached = broker.attach_deliveries(
            rid,
            [
                {
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": msg,
                    "status": "sent",
                }
            ],
            now=now,
        )
        self.assertEqual(attached["status"], "pending")
        return rid, msg

    def _approve(self, broker, rid, message_id, now=T0):
        result = broker.decide(
            rid,
            "approve",
            self._matrix_actor(),
            expected_delivery={
                "platform": "matrix",
                "chat_id": "!room:s",
                "message_id": message_id,
            },
            now=now,
        )
        self.assertTrue(result["ok"], result)
        return result


class ThreadAndProcessClaimTest(StoreConcurrencyTestBase):
    def test_threads_claim_mention_same_tweet_event_and_global_cap_one_winner(self):
        self._open()
        barrier = threading.Barrier(10)
        results = []

        def same_tweet(index):
            store = xbot_store.open_store(profile_home=self.td, now=lambda: T0)
            barrier.wait(10)
            res = store.claim_mention(
                "same-tweet",
                author="alice",
                event_uuid=f"ev-{index}",
                max_day=20,
                max_user_day=20,
                now=T0,
            )
            results.append(res.ok)

        threads = [threading.Thread(target=same_tweet, args=(i,)) for i in range(10)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(15)
        self.assertEqual(sum(1 for ok in results if ok), 1)
        self.assertEqual(len(results), 10)

        # Same event UUID across different tweets has one winner.
        other = self._other_profile()
        self._open(profile_home=other)
        barrier2 = threading.Barrier(8)
        event_results = []

        def same_event(index):
            store = xbot_store.open_store(profile_home=other, now=lambda: T0)
            barrier2.wait(10)
            res = store.claim_mention(
                f"tweet-{index}",
                author="alice",
                event_uuid="shared-event",
                max_day=20,
                max_user_day=20,
                now=T0,
            )
            event_results.append(res.ok)

        threads = [threading.Thread(target=same_event, args=(i,)) for i in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(15)
        self.assertEqual(sum(1 for ok in event_results if ok), 1)

        # Global daily cap=2 across distinct tweets: exactly two winners.
        capped = self._other_profile()
        self._open(profile_home=capped)
        barrier3 = threading.Barrier(8)
        cap_results = []

        def capped_claim(index):
            store = xbot_store.open_store(profile_home=capped, now=lambda: T0)
            barrier3.wait(10)
            res = store.claim_mention(
                f"cap-{index}",
                author="alice",
                event_uuid=f"cap-ev-{index}",
                max_day=2,
                max_user_day=10,
                now=T0,
            )
            cap_results.append(res.ok)

        threads = [threading.Thread(target=capped_claim, args=(i,)) for i in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(15)
        self.assertEqual(sum(1 for ok in cap_results if ok), 2)
        store_capped = self._open(profile_home=capped)
        self.assertFalse(
            store_capped.claim_mention(
                "cap-overflow",
                author="alice",
                event_uuid="cap-overflow-ev",
                max_day=2,
                max_user_day=10,
                now=T0,
            ).ok
        )
        capped_rows = _rows_matching(self._db_path(profile_home=capped), "reply_claims", "cap-")
        self.assertEqual(len(capped_rows), 2)

    def test_processes_claim_mention_caps_same_tweet_and_shared_event(self):
        capped = self._other_profile()
        self._open(profile_home=capped)
        ctx = self._fork_ctx()
        barrier = ctx.Barrier(6)
        results = self._run_forked(
            _claim_mention_proc,
            [
                (capped, f"p-{i}", "alice", f"pe-{i}", 2, 10, T0, barrier)
                for i in range(6)
            ],
        )
        winners = [item for item in results if item[1] is True]
        self.assertEqual(len(winners), 2, results)
        self.assertFalse(any(item[1] == "ERROR" for item in results), results)

        shared_event = self._other_profile()
        self._open(profile_home=shared_event)
        barrier2 = ctx.Barrier(5)
        event_results = self._run_forked(
            _claim_mention_proc,
            [
                (shared_event, f"e-{i}", "alice", "one-event", 10, 10, T0, barrier2)
                for i in range(5)
            ],
        )
        self.assertEqual(sum(1 for item in event_results if item[1] is True), 1, event_results)

        same_tweet = self._other_profile()
        self._open(profile_home=same_tweet)
        barrier3 = ctx.Barrier(5)
        tweet_results = self._run_forked(
            _claim_mention_proc,
            [
                (same_tweet, "only-one", "alice", f"te-{i}", 10, 10, T0, barrier3)
                for i in range(5)
            ],
        )
        self.assertEqual(sum(1 for item in tweet_results if item[1] is True), 1, tweet_results)

    def test_day_rollover_resets_counters_atomically_and_prior_day_release_safe(self):
        self._open()
        store = self._open()
        self.assertTrue(
            store.claim_mention(
                "late-1",
                author="alice",
                event_uuid="late-ev-1",
                max_day=1,
                max_user_day=1,
                now=LATE,
            ).ok
        )
        self.assertFalse(
            store.claim_mention(
                "late-2",
                author="alice",
                event_uuid="late-ev-2",
                max_day=1,
                max_user_day=1,
                now=LATE + 5,
            ).ok
        )
        # At UTC rollover, four threads race for a fresh daily cap of one.
        barrier = threading.Barrier(4)
        results = []

        def rollover_claim(index):
            local_store = xbot_store.open_store(profile_home=self.td, now=lambda: NEXT_DAY)
            barrier.wait(10)
            res = local_store.claim_mention(
                f"next-{index}",
                author="alice",
                event_uuid=f"next-ev-{index}",
                max_day=1,
                max_user_day=10,
                now=NEXT_DAY,
            )
            results.append(res.ok)

        threads = [threading.Thread(target=rollover_claim, args=(i,)) for i in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(15)
        self.assertEqual(sum(1 for ok in results if ok), 1, results)
        self.assertFalse(
            store.claim_mention(
                "next-overflow",
                author="bob",
                event_uuid="next-overflow-ev",
                max_day=1,
                max_user_day=10,
                now=NEXT_DAY,
            ).ok
        )
        # Releasing the prior-day claim does not decrement the new day's counter.
        store.release_claim("late-1", event_uuid="late-ev-1", now=NEXT_DAY)
        self.assertFalse(
            store.claim_mention(
                "next-still-capped",
                author="bob",
                event_uuid="next-still-ev",
                max_day=1,
                max_user_day=10,
                now=NEXT_DAY,
            ).ok
        )

    def test_threads_operator_reply_daily_cap_cooldown_and_same_tweet_race(self):
        self._open()
        barrier = threading.Barrier(8)
        results = []

        def op_claim(index):
            store = xbot_store.open_store(profile_home=self.td, now=lambda: T0)
            barrier.wait(10)
            reason = store.claim_operator_reply(
                f"op-{index}",
                author="alice",
                request_id=f"req-{index}",
                max_day=1,
                max_user_day=10,
                cooldown_seconds=0,
                now=T0,
            )
            results.append(reason)

        threads = [threading.Thread(target=op_claim, args=(i,)) for i in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(15)
        self.assertEqual(sorted(results).count(""), 1, results)
        self.assertEqual(
            sorted(results),
            [""] + ["daily_reply_cap"] * 7,
        )

        same_tweet_profile = self._other_profile()
        self._open(profile_home=same_tweet_profile)
        barrier2 = threading.Barrier(6)
        same_results = []

        def same_tweet(index):
            store = xbot_store.open_store(profile_home=same_tweet_profile, now=lambda: T0)
            barrier2.wait(10)
            reason = store.claim_operator_reply(
                "same-op-tweet",
                author="alice",
                request_id=f"same-req-{index}",
                max_day=10,
                max_user_day=10,
                cooldown_seconds=0,
                now=T0,
            )
            same_results.append(reason)

        threads = [threading.Thread(target=same_tweet, args=(i,)) for i in range(6)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(15)
        self.assertEqual(same_results.count(""), 1)
        self.assertEqual(same_results.count("already_claimed"), 5)

        cooldown_profile = self._other_profile()
        self._open(profile_home=cooldown_profile)
        ledger_store = self._open(profile_home=cooldown_profile)
        self.assertEqual(
            ledger_store.claim_operator_reply(
                "cd-first",
                author="alice",
                request_id="cd-req-0",
                max_day=10,
                max_user_day=10,
                cooldown_seconds=60,
                now=T0,
            ),
            "",
        )
        barrier3 = threading.Barrier(5)
        cd_results = []

        def cooldown_claim(index):
            store = xbot_store.open_store(profile_home=cooldown_profile, now=lambda: T0 + 5)
            barrier3.wait(10)
            reason = store.claim_operator_reply(
                f"cd-{index}",
                author="bob",
                request_id=f"cd-req-{index}",
                max_day=10,
                max_user_day=10,
                cooldown_seconds=60,
                now=T0 + 5,
            )
            cd_results.append(reason)

        threads = [threading.Thread(target=cooldown_claim, args=(i,)) for i in range(5)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(15)
        self.assertEqual(cd_results, ["operator_reply_cooldown"] * 5)

    def test_processes_operator_reply_caps_same_tweet_and_cooldown(self):
        cap_profile = self._other_profile()
        self._open(profile_home=cap_profile)
        ctx = self._fork_ctx()
        barrier = ctx.Barrier(4)
        cap_results = self._run_forked(
            _operator_claim_proc,
            [
                (cap_profile, f"proc-op-{i}", f"proc-req-{i}", 1, 5, 0, T0, barrier)
                for i in range(4)
            ],
        )
        reasons = [item[1] for item in cap_results]
        self.assertEqual(reasons.count(""), 1, cap_results)
        self.assertEqual(reasons.count("daily_reply_cap"), 3, cap_results)

        same_profile = self._other_profile()
        self._open(profile_home=same_profile)
        barrier2 = ctx.Barrier(4)
        same_results = self._run_forked(
            _operator_claim_proc,
            [
                (same_profile, "same-proc-op", f"same-proc-req-{i}", 10, 5, 0, T0, barrier2)
                for i in range(4)
            ],
        )
        same_reasons = [item[1] for item in same_results]
        self.assertEqual(same_reasons.count(""), 1, same_results)
        self.assertEqual(same_reasons.count("already_claimed"), 3, same_results)


class ReactionClaimConcurrencyTest(StoreConcurrencyTestBase):
    def test_threads_reaction_claim_caps_cooldown_and_day_rollover(self):
        self._open()
        with patch.dict(
            os.environ,
            {
                "XBOT_LIKE_MAX_DAILY": "1",
                "XBOT_LIKE_MAX_PER_USER_DAY": "5",
                "XBOT_LIKE_COOLDOWN_SECONDS": "0",
            },
        ):
            barrier = threading.Barrier(8)
            results = []

            def claim(index):
                ledger = self._ledger()
                barrier.wait(10)
                res = self._claim_like(ledger, f"likes-{index}", now=T0)
                results.append((bool(res.get("claimed")), res.get("reason", "")))

            threads = [threading.Thread(target=claim, args=(i,)) for i in range(8)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(15)
            claimed = [item for item in results if item[0]]
            self.assertEqual(len(claimed), 1, results)
            self.assertTrue(all(item[1] == "daily_cap" for item in results if not item[0]))
            self.assertEqual(len(_table_rows(self._db_path(), "reaction_claims")), 1)

        same_profile = self._other_profile()
        self._open(profile_home=same_profile)
        with patch.dict(
            os.environ,
            {
                "XBOT_LIKE_MAX_DAILY": "10",
                "XBOT_LIKE_MAX_PER_USER_DAY": "10",
                "XBOT_LIKE_COOLDOWN_SECONDS": "0",
            },
        ):
            barrier2 = threading.Barrier(8)
            same_results = []

            def same_claim(index):
                ledger = self._ledger(profile_home=same_profile)
                barrier2.wait(10)
                res = self._claim_like(ledger, "same-like", now=T0)
                same_results.append((bool(res.get("claimed")), res.get("reason", "")))

            threads = [threading.Thread(target=same_claim, args=(i,)) for i in range(8)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(15)
            self.assertEqual(sum(1 for item in same_results if item[0]), 1, same_results)
            self.assertTrue(
                all(
                    item[1] in ("already_processed", "already_liked")
                    for item in same_results
                    if not item[0]
                )
            )

        cooldown_profile = self._other_profile()
        self._open(profile_home=cooldown_profile)
        with patch.dict(
            os.environ,
            {
                "XBOT_LIKE_MAX_DAILY": "10",
                "XBOT_LIKE_MAX_PER_USER_DAY": "10",
                "XBOT_LIKE_COOLDOWN_SECONDS": "3600",
            },
        ):
            ledger = self._ledger(profile_home=cooldown_profile, now=T0)
            first = self._claim_like(ledger, "cd-like-1", now=T0)
            self.assertTrue(first["claimed"], first)
            blocked = self._claim_like(ledger, "cd-like-2", now=T0 + 10)
            self.assertFalse(blocked["claimed"])
            self.assertEqual(blocked["reason"], "cooldown")
            allowed = self._claim_like(ledger, "cd-like-3", now=T0 + 3600)
            self.assertTrue(allowed["claimed"], allowed)

        rollover_profile = self._other_profile()
        self._open(profile_home=rollover_profile)
        with patch.dict(
            os.environ,
            {
                "XBOT_LIKE_MAX_DAILY": "1",
                "XBOT_LIKE_MAX_PER_USER_DAY": "1",
                "XBOT_LIKE_COOLDOWN_SECONDS": "0",
            },
        ):
            ledger = self._ledger(profile_home=rollover_profile, now=LATE)
            day_one = self._claim_like(ledger, "roll-1", now=LATE)
            self.assertTrue(day_one["claimed"], day_one)
            same_day = self._claim_like(ledger, "roll-2", now=LATE + 5)
            self.assertFalse(same_day["claimed"])
            self.assertIn(same_day["reason"], ("daily_cap", "per_user_cap"))
            next_day = self._claim_like(ledger, "roll-3", now=NEXT_DAY)
            self.assertTrue(next_day["claimed"], next_day)
            stats = ledger.daily_stats("2026-12-16", "alice")
            self.assertEqual(stats["global"], 1)

    def test_processes_reaction_claim_daily_cap_and_same_tweet_race(self):
        cap_profile = self._other_profile()
        self._open(profile_home=cap_profile)
        ctx = self._fork_ctx()
        with patch.dict(
            os.environ,
            {
                "XBOT_LIKE_MAX_DAILY": "1",
                "XBOT_LIKE_MAX_PER_USER_DAY": "10",
                "XBOT_LIKE_COOLDOWN_SECONDS": "0",
            },
        ):
            barrier = ctx.Barrier(4)
            results = self._run_forked(
                _reaction_claim_proc,
                [
                    (cap_profile, f"proc-like-{i}", "alice", T0, barrier)
                    for i in range(4)
                ],
            )
            claimed = [item for item in results if item[1] is True]
            self.assertEqual(len(claimed), 1, results)
            self.assertFalse(any(item[1] == "ERROR" for item in results), results)
            self.assertEqual(
                len(_table_rows(self._db_path(profile_home=cap_profile), "reaction_claims")),
                1,
            )

        same_profile = self._other_profile()
        self._open(profile_home=same_profile)
        with patch.dict(
            os.environ,
            {
                "XBOT_LIKE_MAX_DAILY": "10",
                "XBOT_LIKE_MAX_PER_USER_DAY": "10",
                "XBOT_LIKE_COOLDOWN_SECONDS": "0",
            },
        ):
            barrier2 = ctx.Barrier(4)
            same_results = self._run_forked(
                _reaction_claim_proc,
                [
                    (same_profile, "same-proc-like", "alice", T0, barrier2)
                    for _ in range(4)
                ],
            )
            self.assertEqual(
                sum(1 for item in same_results if item[1] is True), 1, same_results
            )

    def test_failed_reaction_claim_is_terminal_counted_and_marks_are_cas(self):
        self._open()
        with patch.dict(
            os.environ,
            {
                "XBOT_LIKE_MAX_DAILY": "10",
                "XBOT_LIKE_MAX_PER_USER_DAY": "10",
                "XBOT_LIKE_COOLDOWN_SECONDS": "3600",
            },
        ):
            ledger = self._ledger()
            claimed = self._claim_like(ledger, "fail-601", now=T0)
            self.assertTrue(claimed["claimed"], claimed)
            ledger.mark_failed("fail-601", "Bearer abcdef1234567890 boom", T0)
            fresh = self._ledger(now=T0)
            self.assertEqual(fresh.get_claim("fail-601")["status"], "failed")
            self.assertNotIn("abcdef1234567890", str(fresh.get_claim("fail-601")))
            stats = fresh.daily_stats(TODAY, "alice")
            self.assertEqual(stats["global"], 1)
            self.assertEqual(stats["per_user"], 1)
            self.assertEqual(stats["last_claimed_at"], T0)
            replay = self._claim_like(fresh, "fail-601", now=T0)
            self.assertFalse(replay["claimed"], replay)
            self.assertIn(replay["reason"], ("already_processed", "previously_failed"))
            too_soon = self._claim_like(fresh, "fail-602", now=T0 + 10)
            self.assertFalse(too_soon["claimed"])
            self.assertEqual(too_soon["reason"], "cooldown")
            # Failed rows stay counted and fail closed even after restart/cooldown.
            fresh.mark_posted("fail-601", T0 + 20, 100)
            fresh.mark_undone("fail-601", author_username="alice", now=T0 + 20)
            self.assertEqual(fresh.get_claim("fail-601")["status"], "failed")
            # Separate tweet after cooldown is allowed.
            allowed = self._claim_like(fresh, "fail-603", now=T0 + 3600)
            self.assertTrue(allowed["claimed"], allowed)


class PerRunDurabilityTest(StoreConcurrencyTestBase):
    def _run_usage_rows(self, run_key):
        rows = _table_rows(self._db_path(), "run_usage")
        hits = []
        for row in rows:
            if any(
                run_key == value or (isinstance(value, str) and run_key in value)
                for value in row.values()
            ):
                hits.append(row)
        return hits

    def test_per_run_cap_enforced_across_processes_and_persisted(self):
        self._open()
        with patch.dict(
            os.environ,
            {
                "XBOT_LIKE_MODE": "auto",
                "XBOT_LIKE_MAX_PER_RUN": "1",
                "XBOT_LIKE_MAX_DAILY": "10",
                "XBOT_LIKE_MAX_PER_USER_DAY": "5",
                "XBOT_LIKE_COOLDOWN_SECONDS": "0",
            },
        ):
            ctx = self._fork_ctx()
            with patch.dict(os.environ, {"XBOT_LIKE_MAX_PER_RUN": "1"}):
                barrier = ctx.Barrier(2)
                results = self._run_forked(
                    _like_tool_proc,
                    [
                        (self.td, "like-801", "turn:shared", T0, barrier),
                        (self.td, "like-802", "turn:shared", T0, barrier),
                    ],
                    timeout=45,
                )
            statuses = sorted(item[1] for item in results)
            self.assertEqual(statuses, ["liked", "rejected"], results)
            rejected = next(item for item in results if item[1] == "rejected")
            self.assertEqual(rejected[2], "per_run_cap")
            self.assertEqual(len(_table_rows(self._db_path(), "reaction_claims")), 1)
            usage_rows = self._run_usage_rows("turn:shared")
            self.assertTrue(usage_rows, _table_rows(self._db_path(), "run_usage"))
            self.assertTrue(
                any(
                    value == 1 or str(value) == "1"
                    for row in usage_rows
                    for value in row.values()
                ),
                usage_rows,
            )
            # Durable across restart and process.
            ctx2 = self._fork_ctx()
            other = self._run_forked(
                _like_tool_proc,
                [(self.td, "like-803", "turn:other", T0, None)],
                timeout=45,
            )
            self.assertEqual(other[0][1], "liked", other)
            self.assertEqual(len(_table_rows(self._db_path(), "reaction_claims")), 2)

    def test_proposal_run_quota_increments_only_when_request_created(self):
        self._open()
        payloads = {
            "like-901": {
                "data": {
                    "id": "like-901",
                    "author_id": "42",
                    "text": "A great benchmark release",
                    "conversation_id": "like-901",
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                },
                "includes": {"users": [{"id": "42", "username": "alice"}]},
            },
            "like-902": {
                "data": {
                    "id": "like-902",
                    "author_id": "42",
                    "text": "A great benchmark release",
                    "conversation_id": "like-902",
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                },
                "includes": {"users": [{"id": "42", "username": "alice"}]},
            },
            "like-903": {
                "data": {
                    "id": "like-903",
                    "author_id": "42",
                    "text": "A great benchmark release",
                    "conversation_id": "like-903",
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                },
                "includes": {"users": [{"id": "42", "username": "alice"}]},
            },
        }

        def fake_generate(tweet_id, *args, **kwargs):
            return {
                "tweet_id": str(tweet_id),
                "decision": "like",
                "confidence": 0.9,
                "reason_code": "insight",
                "reason": "solid",
            }

        def fake_get(tweet_id):
            return payloads[str(tweet_id)]

        with patch.dict(
            os.environ,
            {
                "XBOT_LIKE_MODE": "propose",
                "XBOT_LIKE_MAX_PER_RUN": "1",
                "XBOT_LIKE_MAX_DAILY": "10",
                "XBOT_LIKE_MAX_PER_USER_DAY": "5",
                "XBOT_LIKE_COOLDOWN_SECONDS": "0",
            },
        ), patch.object(
            xbot_reactions, "generate_candidate", side_effect=fake_generate
        ), patch.object(xbot_xapi, "get_tweet", side_effect=fake_get):
            first = xbot_reactions.handle_tool_request(
                {"tweet_id": "like-901"},
                profile_home=self.td,
                now=T0,
                run_key="turn:prop",
            )
            self.assertEqual(first.get("status"), "proposed", first)
            second = xbot_reactions.handle_tool_request(
                {"tweet_id": "like-902"},
                profile_home=self.td,
                now=T0 + 1,
                run_key="turn:prop",
            )
            self.assertEqual(second.get("reason"), "per_run_cap", second)
            self.assertEqual(
                len(_table_rows(self._db_path(), "approval_requests")), 1
            )
            # Duplicate request is suppressed and must not consume the run quota.
            duplicate = xbot_reactions.handle_tool_request(
                {"tweet_id": "like-901"},
                profile_home=self.td,
                now=T0 + 2,
                run_key="turn:dup",
            )
            self.assertFalse(duplicate.get("ok"), duplicate)
            self.assertIn(duplicate.get("status"), ("duplicate", "rejected"))
            self.assertEqual(self._run_usage_rows("turn:dup"), [])
            third = xbot_reactions.handle_tool_request(
                {"tweet_id": "like-903"},
                profile_home=self.td,
                now=T0 + 3,
                run_key="turn:dup",
            )
            self.assertEqual(third.get("status"), "proposed", third)
            self.assertEqual(
                len(_table_rows(self._db_path(), "approval_requests")), 2
            )
            dup_rows = self._run_usage_rows("turn:dup")
            self.assertTrue(dup_rows)
            self.assertTrue(
                any(
                    value == 1 or str(value) == "1"
                    for row in dup_rows
                    for value in row.values()
                ),
                dup_rows,
            )


class OperatorReplyDurabilityTest(StoreConcurrencyTestBase):
    def test_operator_reply_failure_is_terminal_tombstone_and_never_replays(self):
        self._open()
        tweets = {
            "100": (
                {
                    "id": "100",
                    "author_id": "42",
                    "conversation_id": "100",
                    "text": "my operator tweet",
                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                },
                "alice",
                {},
            )
        }

        def fake_fetch(tweet_id):
            if str(tweet_id) not in tweets:
                raise xbot_xapi.XApiError("tweet not found")
            return tweets[str(tweet_id)]

        with patch("xbot_worker._fetch_tweet", side_effect=fake_fetch):
            requested = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "100", "text": "exact operator reply"},
                profile_home=self.td,
                now=T0,
            )
        self.assertTrue(requested.get("ok"), requested)
        rid = requested["request_id"]
        broker = self._broker()
        claimed = broker.claim_delivery(rid, "delivery-owner", now=T0)
        self.assertIsNotNone(claimed)
        attached = broker.attach_deliveries(
            rid,
            [
                {
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$op100",
                    "status": "sent",
                }
            ],
            now=T0,
        )
        self.assertEqual(attached["status"], "pending")
        self._approve(broker, rid, "$op100", now=T0)
        dispatched = broker.claim_dispatch(rid, "gw-owner", now=T0)
        self.assertIsNotNone(dispatched)
        request = broker.get_request(rid)
        self.assertEqual(request["status"], "dispatching")

        with patch("xbot_worker._fetch_tweet", side_effect=fake_fetch), patch(
            "xbot_xapi.post_tweet", side_effect=RuntimeError("x api down")
        ) as post:
            failed = xbot_operator_reply.execute_approved_reply(
                request, profile_home=self.td, now=T0
            )
        self.assertEqual(failed["status"], "unknown", failed)
        post.assert_called_once()
        db_path = self._db_path()
        rows = _rows_matching(db_path, "reply_claims", "100")
        self.assertTrue(rows)
        self.assertTrue(any("reserved" in [str(v) for v in row.values()] for row in rows))
        # Ambiguous outcome retains the reservation, counters, and cooldown.
        store = self._open()
        self.assertFalse(
            store.claim_mention(
                "counter-check",
                author="alice",
                author_id="42",
                event_uuid="cc-ev",
                max_day=1,
                max_user_day=1,
                now=T0,
                allowlist_generation=store.get_allowlist_generation(),
            ).ok
        )
        self.assertEqual(
            store.claim_operator_reply(
                "100",
                author="alice",
                author_id="42",
                request_id=rid,
                max_day=10,
                max_user_day=10,
                cooldown_seconds=0,
                now=T0,
                allowlist_generation=store.get_allowlist_generation(),
            ),
            "already_claimed",
        )
        self.assertEqual(
            store.claim_operator_reply(
                "101",
                author="alice",
                author_id="42",
                request_id="after-unknown",
                max_day=10,
                max_user_day=10,
                cooldown_seconds=3600,
                now=T0 + 1,
                allowlist_generation=store.get_allowlist_generation(),
            ),
            "operator_reply_cooldown",
        )
        # Replay must reject without another X call.
        with patch("xbot_worker._fetch_tweet", side_effect=fake_fetch), patch(
            "xbot_xapi.post_tweet"
        ) as post2:
            replay = xbot_operator_reply.execute_approved_reply(
                request, profile_home=self.td, now=T0 + 1
            )
        self.assertEqual(replay["status"], "gate_rejected", replay)
        self.assertIn("already_claimed", replay["error"])
        post2.assert_not_called()


class ApprovalConcurrencyTest(StoreConcurrencyTestBase):
    def test_pending_cap_create_race_and_decide_cas_identity_binding(self):
        self._open()
        with patch.dict(os.environ, {"XBOT_APPROVAL_MAX_PENDING": "1"}):
            barrier = threading.Barrier(2)
            results = []

            def create(index):
                broker = self._broker()
                barrier.wait(10)
                res = broker.create_request(
                    "reply",
                    f"cap-{index}",
                    event_uuid=f"cap-evt-{index}",
                    author_username="stranger",
                    now=T0,
                )
                results.append(res)

            threads = [
                threading.Thread(target=create, args=(i,)) for i in (0, 1)
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(15)
            self.assertEqual(sum(1 for r in results if r.get("created")), 1, results)
            self.assertEqual(
                [r.get("reason") for r in results if not r.get("created")],
                ["queue_full"],
            )
        self.assertEqual(
            len(_table_rows(self._db_path(), "approval_requests")), 1
        )

        # Fresh profile for decide CAS race and identity/delivery binding.
        other = self._other_profile()
        self._open(profile_home=other)
        broker = self._broker(profile_home=other)
        rid, msg = self._make_pending(broker, "decide-1", now=T0)
        pending = broker.get_request(rid)
        self.assertEqual(pending["status"], "pending")
        # Forged actor and wrong delivery binding are rejected without state change.
        forged = broker.decide(
            rid,
            "approve",
            {"platform": "matrix", "user_id": "@other:s", "chat_id": "!room:s"},
            expected_delivery={"platform": "matrix", "chat_id": "!room:s", "message_id": msg},
            now=T0,
        )
        self.assertFalse(forged["ok"])
        self.assertEqual(forged["outcome"], "forged")
        wrong_delivery = broker.decide(
            rid,
            "approve",
            self._matrix_actor(),
            expected_delivery={"platform": "matrix", "chat_id": "!room:s", "message_id": "$wrong"},
            now=T0,
        )
        self.assertFalse(wrong_delivery["ok"])
        self.assertEqual(broker.get_request(rid)["status"], "pending")

        barrier2 = threading.Barrier(2)
        decisions = []

        def decide(action):
            local = self._broker(profile_home=other)
            barrier2.wait(10)
            res = local.decide(
                rid,
                action,
                self._matrix_actor(),
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": msg,
                },
                now=T0,
            )
            decisions.append((action, res))

        threads = [
            threading.Thread(target=decide, args=("approve",)),
            threading.Thread(target=decide, args=("deny",)),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(15)
        winners = [
            (action, res)
            for action, res in decisions
            if res.get("ok") and res.get("outcome") == "decided"
        ]
        self.assertEqual(len(winners), 1, decisions)
        final_status = broker.get_request(rid)["status"]
        self.assertIn(final_status, ("approved", "denied"))
        replay = broker.decide(
            rid,
            "approve" if final_status == "approved" else "deny",
            self._matrix_actor(),
            expected_delivery={
                "platform": "matrix",
                "chat_id": "!room:s",
                "message_id": msg,
            },
            now=T0,
        )
        self.assertTrue(replay["ok"])
        self.assertEqual(replay["outcome"], "already_decided")
        self.assertTrue(replay.get("idempotent"))
        conflict = broker.decide(
            rid,
            "deny" if final_status == "approved" else "approve",
            self._matrix_actor(),
            expected_delivery={
                "platform": "matrix",
                "chat_id": "!room:s",
                "message_id": msg,
            },
            now=T0,
        )
        self.assertFalse(conflict["ok"])
        self.assertEqual(conflict["outcome"], "conflict")
        rows = _rows_matching(self._db_path(profile_home=other), "approval_requests", rid)
        self.assertEqual(len(rows), 1)
        self.assertIn(final_status, rows[0].values())

    def test_dispatch_race_fencing_expiry_recovery_and_crash_fail_closed(self):
        self._open()
        broker = self._broker()
        rid_a, msg_a = self._make_pending(broker, "disp-a", now=T0)
        self._approve(broker, rid_a, msg_a, now=T0)

        # Concurrent dispatch claim: exactly one owner wins and gets a fencing token.
        barrier = threading.Barrier(2)
        claims = []

        def claim(owner):
            local = self._broker()
            barrier.wait(10)
            claims.append(local.claim_dispatch(rid_a, owner, now=T0))

        threads = [
            threading.Thread(target=claim, args=("gw-1",)),
            threading.Thread(target=claim, args=("gw-2",)),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(15)
        winners = [item for item in claims if item is not None]
        self.assertEqual(len(winners), 1, claims)
        winner = winners[0]
        self.assertIsNone(
            broker.claim_dispatch(rid_a, "late-owner", now=T0)
        )
        row_a = _rows_matching(self._db_path(), "approval_requests", rid_a)[0]
        self.assertEqual(row_a["status"], "dispatching")
        self.assertIn(row_a["dispatch_owner"], ("gw-1", "gw-2"))
        fence_a = row_a.get("dispatch_fencing_token")
        self.assertIsInstance(fence_a, int)
        self.assertGreater(fence_a, 0)
        self.assertIsInstance(winner.get("dispatch_fencing_token"), int)

        # Monotonic dispatch fencing token and terminal completion.
        rid_b, msg_b = self._make_pending(broker, "disp-b", now=T0)
        self._approve(broker, rid_b, msg_b, now=T0)
        claim_b = broker.claim_dispatch(rid_b, "gw-b", now=T0)
        self.assertIsNotNone(claim_b)
        row_b = _rows_matching(self._db_path(), "approval_requests", rid_b)[0]
        fence_b = row_b.get("dispatch_fencing_token")
        self.assertIsInstance(fence_b, int)
        self.assertGreater(fence_b, fence_a)
        # Completion requires the exact claim owner/fencing token/version.
        missing = broker.complete_dispatch(rid_b, "dispatched", now=T0)
        self.assertFalse(missing["updated"])
        self.assertEqual(missing["reason"], "missing_fencing")
        wrong_owner = broker.complete_dispatch(
            rid_b,
            "dispatched",
            now=T0,
            owner="someone-else",
            fencing_token=claim_b.get("dispatch_fencing_token"),
            version=claim_b.get("version"),
        )
        self.assertFalse(wrong_owner["updated"])
        wrong_token = broker.complete_dispatch(
            rid_b,
            "dispatched",
            now=T0,
            owner=claim_b.get("dispatch_owner"),
            fencing_token=fence_b + 1,
            version=claim_b.get("version"),
        )
        self.assertFalse(wrong_token["updated"])
        wrong_version = broker.complete_dispatch(
            rid_b,
            "dispatched",
            now=T0,
            owner=claim_b.get("dispatch_owner"),
            fencing_token=claim_b.get("dispatch_fencing_token"),
            version=int(claim_b.get("version") or 0) + 1,
        )
        self.assertFalse(wrong_version["updated"])
        self.assertEqual(broker.get_request(rid_b)["status"], "dispatching")
        done = broker.complete_dispatch(
            rid_b,
            "dispatched",
            now=T0,
            owner=claim_b.get("dispatch_owner"),
            fencing_token=claim_b.get("dispatch_fencing_token"),
            version=claim_b.get("version"),
        )
        self.assertTrue(done["updated"])
        row_b_done = _rows_matching(self._db_path(), "approval_requests", rid_b)[0]
        self.assertEqual(row_b_done["status"], "dispatched")
        if "terminal_at" in row_b_done:
            self.assertIsNotNone(row_b_done["terminal_at"])
        late = broker.complete_dispatch(rid_b, "post_failed", now=T0 + 1)
        self.assertFalse(late["updated"])
        self.assertEqual(broker.get_request(rid_b)["status"], "dispatched")
        self.assertIsNone(broker.claim_dispatch(rid_b, "another", now=T0 + 1))

        # Dispatch lease expires: reaped terminal and cannot be completed later.
        expired_ids = broker.expire_due(now=T0 + 301)
        self.assertIn(rid_a, expired_ids)
        self.assertEqual(broker.get_request(rid_a)["status"], "dispatch_failed")
        late_a = broker.complete_dispatch(rid_a, "dispatched", now=T0 + 302)
        self.assertFalse(late_a["updated"])
        self.assertEqual(broker.get_request(rid_a)["status"], "dispatch_failed")

        # Interrupted dispatching recovery on restart: terminal, no replay.
        rid_c, msg_c = self._make_pending(broker, "disp-c", now=T0)
        self._approve(broker, rid_c, msg_c, now=T0)
        self.assertIsNotNone(broker.claim_dispatch(rid_c, "old-gw", now=T0))
        recovered = broker.recover_startup("new-owner", now=T0)
        self.assertGreaterEqual(recovered["interrupted_dispatch"], 1)
        self.assertEqual(broker.get_request(rid_c)["status"], "dispatch_failed")
        row_c = _rows_matching(self._db_path(), "approval_requests", rid_c)[0]
        if "terminal_at" in row_c:
            self.assertIsNotNone(row_c["terminal_at"])
        self.assertFalse(
            broker.complete_dispatch(rid_c, "dispatched", now=T0)["updated"]
        )
        self.assertEqual(broker.get_request(rid_c)["status"], "dispatch_failed")
        self.assertIsNone(broker.claim_dispatch(rid_c, "new-owner", now=T0))

        # Interrupted delivery recovery and approved-before-dispatch TTL expiry.
        created = broker.create_request(
            "reply", "disp-d", event_uuid="evt-disp-d", author_username="s", now=T0
        )
        rid_d = created["request"]["request_id"]
        self.assertIsNotNone(broker.claim_delivery(rid_d, "old-deliverer", now=T0))
        rid_e, msg_e = self._make_pending(broker, "disp-e", now=T0)
        self._approve(broker, rid_e, msg_e, now=T0)
        recovered2 = broker.recover_startup("new-owner", now=T0)
        self.assertGreaterEqual(recovered2["interrupted_delivery"], 1)
        self.assertEqual(broker.get_request(rid_d)["status"], "pending_delivery")
        self.assertIn("interrupted", broker.get_request(rid_d)["error"])
        self.assertEqual(
            [r["request_id"] for r in broker.list_due_deliveries(now=T0)],
            [rid_d],
        )
        self.assertFalse(
            broker.decide(
                rid_d,
                "approve",
                self._matrix_actor(),
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$m-disp-d",
                },
                now=T0,
            )["ok"]
        )
        self.assertIsNone(broker.claim_dispatch(rid_e, "late", now=T0 + 301))
        self.assertEqual(broker.get_request(rid_e)["status"], "expired")


class CrashAndIsolationTest(StoreConcurrencyTestBase):
    def test_crash_after_claim_is_durable_and_never_resurrects(self):
        self._open()
        marker = os.path.join(self.td, "crash-marker")
        ctx = self._fork_ctx()
        proc = ctx.Process(target=_crash_claim_worker, args=(self.td, T0, marker))
        proc.start()
        proc.join(20)
        self.assertFalse(proc.is_alive())
        self.assertEqual(Path(marker).read_text(encoding="utf-8"), "ok")
        store = self._open()
        self.assertFalse(
            store.claim_mention(
                "777",
                author="alice",
                event_uuid="evt-other",
                max_day=5,
                max_user_day=5,
                now=T0,
            ).ok
        )
        self.assertFalse(
            store.claim_mention(
                "778",
                author="alice",
                event_uuid="evt778",
                max_day=1,
                max_user_day=5,
                now=T0,
            ).ok
        )
        self.assertFalse(
            store.claim_mention(
                "779",
                author="bob",
                event_uuid="evt777",
                max_day=5,
                max_user_day=5,
                now=T0,
            ).ok
        )

    def test_profile_isolation_and_copied_db_profile_key_rejection(self):
        first = self._other_profile()
        second = self._other_profile()
        store_a = self._open(profile_home=first)
        store_b = self._open(profile_home=second)
        self.assertTrue(
            store_a.claim_mention(
                "shared-id",
                author="alice",
                event_uuid="ev-a",
                max_day=5,
                max_user_day=5,
                now=T0,
            ).ok
        )
        self.assertTrue(
            store_b.claim_mention(
                "shared-id",
                author="alice",
                event_uuid="ev-b",
                max_day=5,
                max_user_day=5,
                now=T0,
            ).ok
        )
        # Independent counters: A has one claim, so max_day=1 is full only in A.
        self.assertFalse(
            store_a.claim_mention(
                "a-extra",
                author="bob",
                event_uuid="ev-a2",
                max_day=1,
                max_user_day=5,
                now=T0,
            ).ok
        )
        self.assertTrue(
            store_b.claim_mention(
                "b-extra",
                author="bob",
                event_uuid="ev-b2",
                max_day=2,
                max_user_day=5,
                now=T0,
            ).ok
        )
        # Independent leases with the same logical name/owner.
        lease_a = store_a.acquire_lease("stream", "owner", 30, now=T0)
        lease_b = store_b.acquire_lease("stream", "owner", 30, now=T0)
        self.assertIsNotNone(lease_a)
        self.assertIsNotNone(lease_b)
        self.assertTrue(
            store_a.release_lease("stream", "owner", lease_a.fencing_token, now=T0 + 1)
        )
        self.assertTrue(
            store_b.lease_valid("stream", "owner", lease_b.fencing_token, now=T0 + 1)
        )
        # Independent approvals, reactions and run usage.
        broker_a = self._broker(profile_home=first)
        created = broker_a.create_request(
            "reply", "only-a", event_uuid="only-a-evt", author_username="s", now=T0
        )
        rid = created["request"]["request_id"]
        broker_b = self._broker(profile_home=second)
        self.assertIsNone(broker_b.get_request(rid))
        ledger_a = self._ledger(profile_home=first)
        ledger_b = self._ledger(profile_home=second)
        self.assertTrue(self._claim_like(ledger_a, "only-a-like", now=T0)["claimed"])
        self.assertIsNone(ledger_b.get_claim("only-a-like"))
        # Copying A's database into B's state dir fails closed on profile key.
        db_a = self._db_path(profile_home=first)
        db_b = self._db_path(profile_home=second)
        conn_a = sqlite3.connect(db_a)
        conn_b = sqlite3.connect(db_b)
        try:
            conn_a.execute("PRAGMA wal_checkpoint(FULL)")
            conn_a.backup(conn_b)
            conn_b.commit()
        finally:
            conn_b.close()
            conn_a.close()
        with self.assertRaises(xbot_store.StoreError):
            self._open(profile_home=second)
        # No legacy runtime files were created anywhere.
        for profile in (first, second):
            state_dir = os.path.join(profile, "xbot")
            self.assertFalse(os.path.exists(os.path.join(state_dir, "approvals.sqlite3")))
            self.assertFalse(os.path.exists(os.path.join(state_dir, "reactions.sqlite3")))
            self.assertFalse(os.path.exists(os.path.join(state_dir, "state.json")))

    def test_original_reservation_atomic_and_crash_after_reservation_fails_closed(self):
        self._open()
        cfg = {
            "dry_run": False,
            "allow_originals": True,
            "originals_daily": 20,
            "original_min_interval": 3600,
        }
        with patch.object(xbot_xapi, "get_user_tweets", return_value={"data": []}), patch.object(
            xbot_xapi, "post_tweet", side_effect=SystemExit(1)
        ):
            with self.assertRaises(SystemExit):
                xbot_original.post_original(
                    "A quiet morning in the garden.",
                    cfg=cfg,
                    profile_home=self.td,
                    now=T0,
                )
        # Reservation committed before the post call remains fail-closed after the crash.
        with patch.object(xbot_xapi, "get_user_tweets", return_value={"data": []}), patch.object(
            xbot_xapi, "post_tweet", return_value={"data": {"id": "77"}}
        ) as post:
            second = xbot_original.post_original(
                "A quiet morning in the garden.",
                cfg=cfg,
                profile_home=self.td,
                now=T0 + 1,
            )
        self.assertFalse(second.get("posted"), second)
        self.assertTrue(second.get("error"))
        post.assert_not_called()
        self.assertTrue(_table_rows(self._db_path(), "original_state"))

    def test_threads_original_interval_reservation_has_one_winner(self):
        other = self._other_profile()
        self._open(profile_home=other)
        cfg = {
            "dry_run": False,
            "allow_originals": True,
            "originals_daily": 20,
            "original_min_interval": 3600,
        }
        barrier = threading.Barrier(2)
        results = []

        def post():
            barrier.wait(10)
            res = xbot_original.post_original(
                "A quiet morning in the garden.",
                cfg=cfg,
                profile_home=other,
                now=T0,
            )
            results.append(res)

        with patch.object(
            xbot_xapi, "get_user_tweets", return_value={"data": []}
        ), patch.object(
            xbot_xapi, "post_tweet", return_value={"data": {"id": "88"}}
        ) as post_mock:
            threads = [threading.Thread(target=post) for _ in range(2)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(15)
            self.assertEqual(post_mock.call_count, 1, results)
        posted = [item for item in results if item.get("posted")]
        self.assertEqual(len(posted), 1, results)
        self.assertEqual(
            len(_table_rows(self._db_path(profile_home=other), "original_recent")), 1
        )

    def test_threads_original_duplicate_validation_has_one_winner(self):
        other = self._other_profile()
        self._open(profile_home=other)
        store = xbot_store.open_store(profile_home=other, now=lambda: T0)
        text = "A quiet morning in the garden."
        barrier = threading.Barrier(4)
        results = []

        def reserve():
            barrier.wait(10)
            results.append(store.reserve_original(text, T0, 20, 0))

        threads = [threading.Thread(target=reserve) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(15)
        winners = [item for item in results if item.get("ok")]
        self.assertEqual(len(winners), 1, results)
        for item in results:
            if not item.get("ok"):
                self.assertTrue(item.get("error"))
        self.assertEqual(
            len(_table_rows(self._db_path(profile_home=other), "original_recent")),
            1,
        )
        state_rows = _table_rows(
            self._db_path(profile_home=other), "original_state"
        )
        self.assertEqual(len(state_rows), 1)
        self.assertEqual(int(state_rows[0]["day_count"]), 1)


class LeaseConcurrencyTest(StoreConcurrencyTestBase):
    def test_threads_and_processes_lease_exclusion_and_monotonic_fencing(self):
        self._open()
        barrier = threading.Barrier(8)
        results = []

        def acquire(index):
            store = xbot_store.open_store(profile_home=self.td, now=lambda: T0)
            barrier.wait(10)
            results.append(store.acquire_lease("stream", f"owner-{index}", 30, now=T0))

        threads = [threading.Thread(target=acquire, args=(i,)) for i in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(15)
        winners = [item for item in results if item is not None]
        self.assertEqual(len(winners), 1, results)
        first_token = winners[0].fencing_token

        ctx = self._fork_ctx()
        proc_barrier = ctx.Barrier(4)
        proc_results = self._run_forked(
            _lease_proc,
            [
                (self.td, "stream", f"proc-owner-{i}", 30, T0 + 31, proc_barrier)
                for i in range(4)
            ],
        )
        proc_winners = [item for item in proc_results if item and "error" not in item]
        self.assertEqual(len(proc_winners), 1, proc_results)
        self.assertGreater(proc_winners[0]["fencing_token"], first_token)
        self.assertEqual(proc_winners[0]["owner"].split("-")[0], "proc")


if __name__ == "__main__":
    unittest.main()
